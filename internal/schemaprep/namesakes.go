package schemaprep

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlname"
)

// FoldedNamesakeError refuses a selection that covers two names a server that
// folds database and table names holds apart, while it reads both as one name.
//
// A MySQL or MariaDB server started with lower_case_table_names 1 or 2 stores
// and looks up every database and table name lowered ([mysqlname.Lowered]), so
// it creates no second name the fold reads as the first. It holds two only
// when the setting was raised after both were created: MariaDB starts on such
// a data directory, and MySQL refuses to start with `Different
// lower_case_table_names settings for server ('1') and data dictionary ('0')`.
// The server then reaches the lowered name by either spelling. Measured on
// MariaDB 12.3.3 restarted with lower_case_table_names=1 over the databases
// NM2 and nm2: SHOW DATABASES lists both, `SELECT * FROM NM2.keep` reads
// nm2.keep, and a whole-server apply for a file that declares nm2 planned
// `DROP TABLE NM2.keep` and `DROP DATABASE NM2`, which drop nm2.keep and nm2.
//
// No selection can keep one of the two and change the other, since every
// statement reaches one of them only, so a selection that covers both is
// refused before anything is planned.
type FoldedNamesakeError struct {
	// Selector is the selector that meets both names, as written: a
	// --schemas name, or an --include or --exclude pattern. Empty is a run
	// whose selection names neither, so that the comparison holds both.
	Selector string
	// Names are the names, as the server holds them, in order. A table is
	// qualified with its database.
	Names []string
}

// Error names the selector, the names it covers, the name the server reaches
// by either spelling, and the way out.
func (e *FoldedNamesakeError) Error() string {
	quoted := make([]string, 0, len(e.Names))
	for _, name := range e.Names {
		quoted = append(quoted, strconv.Quote(name))
	}
	subject := "the comparison holds " + strings.Join(quoted, " and ")
	if e.Selector != "" {
		subject = fmt.Sprintf("selector %q meets %s", e.Selector, strings.Join(quoted, " and "))
	}
	var reached string
	if len(e.Names) > 0 {
		reached = strconv.Quote(mysqlname.Lowered(e.Names[0]))
	}
	return fmt.Sprintf("%s, which the server holds as separate names although it folds names and reads them all "+
		"as %s: a server started with lower_case_table_names 1 or 2 holds such names only when the setting was raised "+
		"after they were created, and a statement that names any of them reaches %s, so the run is refused; "+
		"drop or rename all but one of them under the setting they were created with, or select neither with "+
		"--schemas or --include", subject, reached, reached)
}

// HeldNamesakes is the first group of names in held, in byte order of the
// name the fold reads them as, that a server folding names holds apart and
// reads as one, sorted; nil where held holds no such group.
func HeldNamesakes(held []string) []string {
	byFolded := make(map[string]map[string]struct{})
	for _, name := range held {
		folded := mysqlname.Lowered(name)
		if byFolded[folded] == nil {
			byFolded[folded] = make(map[string]struct{})
		}
		byFolded[folded][name] = struct{}{}
	}
	for _, folded := range slices.Sorted(maps.Keys(byFolded)) {
		if group := byFolded[folded]; len(group) > 1 {
			return slices.Sorted(maps.Keys(group))
		}
	}
	return nil
}

// refuseHeldNamesakes refuses a read that holds two databases, or two
// relations of one database, that a server folding names reads as one; see
// [FoldedNamesakeError]. Only a rule that refuses them asks
// ([NameRule.namesakes]).
func refuseHeldNamesakes(rule NameRule, read ReadNames) error {
	if !rule.namesakes {
		return nil
	}
	if names := HeldNamesakes(distinctNames(append([]string{read.Session}, read.Databases...))); names != nil {
		return &FoldedNamesakeError{Names: names}
	}
	// The databases of a read are one name each by now, so the relations are
	// grouped by the name the fold reads their database as.
	byDatabase := make(map[string][]string)
	for _, relation := range read.Relations {
		database := strings.TrimSpace(relation.Database)
		if database == "" {
			database = read.Session
		}
		folded := mysqlname.Lowered(database)
		byDatabase[folded] = append(byDatabase[folded], catalog.QualifyTableName(database, relation.Name))
	}
	for _, database := range slices.Sorted(maps.Keys(byDatabase)) {
		if names := HeldNamesakes(byDatabase[database]); names != nil {
			return &FoldedNamesakeError{Names: names}
		}
	}
	return nil
}

// Namesakes are the spellings among held that rule reads as name, sorted,
// where they are more than one and rule refuses them: two names a server that
// folds names holds apart and reads as one ([FoldedNamesakeError]). It is nil
// under every other rule, and where name meets one spelling or none.
func (r NameRule) Namesakes(name string, held []string) []string {
	if !r.namesakes {
		return nil
	}
	var met []string
	for _, spelling := range distinctNames(held) {
		if r.same(name, spelling) {
			met = append(met, spelling)
		}
	}
	if len(met) < 2 {
		return nil
	}
	slices.Sort(met)
	return met
}
