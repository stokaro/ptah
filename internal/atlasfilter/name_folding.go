package atlasfilter

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlname"
)

// foldPatterns makes each pattern meet a name the way a target that folds
// database and table names reads it, as folding says
// ([catalog.ServerInfo.NameFolding]).
//
// A MySQL or MariaDB server started with lower_case_table_names 1 or 2 reads
// M_SALES and m_sales as one database, and T and t as one table, and the read
// that --schemas selects follows it. Held to its spelling, a selector meets
// neither: beside `--schemas M_SALES`, `--exclude M_SALES.t` matches nothing,
// and the plan drops the table it names. The pattern and the name are both
// lowered by the server's own case table ([mysqlname.Lowered]), so a pattern
// meets the names the server reads as its own and no other: ẞ and ß stay
// apart, as s and ſ do. Lowered by Go's table, `--include ß` meets the table
// ẞ too, and the plan drops it as a table the file does not declare.
//
// The fold covers every part of a pattern. Such a server compares column,
// index, check, routine and event names without regard to case at any
// setting. MariaDB keeps the triggers trg and TRG apart, and only an
// exclusion names a trigger, where meeting one more spelling leaves one more
// object alone.
func foldPatterns(patterns []resourcePattern, folding catalog.NameFolding) {
	if folding != catalog.NameFoldingFolds {
		return
	}
	for i := range patterns {
		patterns[i].glob = mysqlname.Lowered(patterns[i].glob)
		patterns[i].folded = true
	}
}

// FoldedNamesakeError reports a selector that meets two names a state holds
// apart while the fold reads them as one name ([foldPatterns]).
//
// A server that folds names holds no two names that its fold reads as one:
// it creates a second only as the first. Two such names held at once prove
// the server lowers names by another table than the one Ptah models, so the
// selector may meet a name the server does not read as its own. Matched to
// both, an --include keeps a table the file does not declare in scope, and the
// plan drops it.
type FoldedNamesakeError struct {
	// Selector is the selector as written.
	Selector string
	// Names are the names it meets, as the state holds them, in order.
	Names []string
}

// Error names the selector and the names it meets.
func (e *FoldedNamesakeError) Error() string {
	quoted := make([]string, 0, len(e.Names))
	for _, name := range e.Names {
		quoted = append(quoted, strconv.Quote(name))
	}
	return fmt.Sprintf("selector %q meets %s, which the server holds as separate names although Ptah lowers them "+
		"to one; the server lowers names by another case table than Ptah models, so the selection is refused "+
		"rather than applied to each", e.Selector, strings.Join(quoted, " and "))
}

// heldName is a database or relation name a state holds: the kind a pattern
// types it by, the candidates the pattern meets it by, how the state spells
// it, and the name the fold reads it as.
type heldName struct {
	kind       string
	candidates []string
	spelling   string
	folded     string
}

// heldDatabaseNames are the database names and the table, view and sequence
// names db holds, which a server that folds names lowers. A blank schema is
// defaultSchema.
func heldDatabaseNames(db *catalog.Database, defaultSchema string) []heldName {
	var held []heldName
	schemas := make(map[string]bool)
	addSchema := func(schema string) {
		schema = cmp.Or(schema, defaultSchema)
		if schema == "" || schemas[schema] {
			return
		}
		schemas[schema] = true
		held = append(held, heldName{kind: "schema", candidates: []string{schema}, spelling: schema, folded: mysqlname.Lowered(schema)})
	}
	addRelation := func(kind, schema, name string) {
		addSchema(schema)
		held = append(held, heldRelation(kind, cmp.Or(schema, defaultSchema), name))
	}
	for _, schema := range db.Schemas {
		addSchema(schema.Name)
	}
	for _, table := range db.Tables {
		addRelation("table", table.Schema, table.Name)
	}
	for _, view := range db.Views {
		addRelation("view", view.Schema, view.Name)
	}
	for _, sequence := range db.Sequences {
		addRelation("sequence", sequence.Schema, sequence.Name)
	}
	return held
}

// heldResourceNames are the names resources hold, each a resource of its
// first type.
func heldResourceNames(resources []Resource, defaultSchema string) []heldName {
	held := make([]heldName, 0, len(resources))
	for _, resource := range resources {
		if len(resource.Types) == 0 {
			continue
		}
		held = append(held, heldRelation(resource.Types[0], cmp.Or(resource.Schema, defaultSchema), resource.Name))
	}
	return held
}

// heldRelation is the relation name of kind in schema.
func heldRelation(kind, schema, name string) heldName {
	qualified := catalog.QualifyTableName(schema, name)
	return heldName{
		kind:       kind,
		candidates: qualifiedNameCandidates(schema, name),
		spelling:   qualified,
		folded:     catalog.QualifyTableName(mysqlname.Lowered(schema), mysqlname.Lowered(name)),
	}
}

// refuseFoldedNamesakes refuses a folded pattern that meets two names held
// holds apart and the fold reads as one; see [FoldedNamesakeError]. A pattern
// that is not folded meets each name as written and is not asked.
func refuseFoldedNamesakes(patterns []resourcePattern, held []heldName) error {
	byFolded := make(map[string][]heldName)
	for _, name := range held {
		byFolded[name.folded] = append(byFolded[name.folded], name)
	}
	for _, folded := range slices.Sorted(maps.Keys(byFolded)) {
		group := byFolded[folded]
		for _, pattern := range patterns {
			if !pattern.folded {
				continue
			}
			met := make(map[string]struct{})
			for _, name := range group {
				if pattern.matchesNames(name.kind, name.candidates...) {
					met[name.spelling] = struct{}{}
				}
			}
			if len(met) > 1 {
				return &FoldedNamesakeError{Selector: pattern.raw, Names: slices.Sorted(maps.Keys(met))}
			}
		}
	}
	return nil
}
