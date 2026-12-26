package atlasfilter

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemaprep"
)

// HistoryTables leaves the tables a migrator records applied migrations in out
// of a comparison of schemas.
//
// A reader keeps the Atlas revision table, and one a setting names, in what it
// reports, because `schema inspect` lists every table and a reader does not
// know the settings. A comparison that takes such a table for one of the
// user's plans `DROP TABLE` for the record of every applied migration, or
// writes a CREATE TABLE for it into a migration. The rule is therefore the
// comparison's: a history table takes part in it only when the other side
// declares a table of that name in that schema.
//
// The tables leave as an exclude selector would take them, with their indexes,
// constraints, triggers, grants and owners, and after the selection the user
// wrote, so `--exclude atlas_schema_revisions` still names a table the run
// read.
type HistoryTables struct {
	selections selectext.Set
	info       catalog.ServerInfo
	named      func(table string) bool
}

// NewHistoryTables returns the rule for a read of the server info describes.
// The Atlas revision table is always a history table; configured names the
// others, as [revisiontable.Configured] lists them. The tables of
// [revisiontable.NativeNames] need no entry: no reader reports them.
//
// An unselected selections stands for a runtime that serves none. It selects
// no owner, and the rule needs only the types this package defines itself.
func NewHistoryTables(selections selectext.Set, info catalog.ServerInfo, configured []string) HistoryTables {
	if !selections.Selected() {
		selections = selectext.None()
	}
	names := append([]string{revisiontable.Atlas}, configured...)
	return HistoryTables{selections: selections, info: info, named: revisiontable.Matcher(names, info)}
}

// In returns the exclude selectors that name the history tables read holds and
// declared does not declare, for [HistoryTables.Observed] and
// [HistoryTables.Desired]. A nil declared declares nothing, which is the
// answer for two databases compared with each other: neither declares.
//
// A schema that holds nothing but such tables is named too, unless it is the
// connection's own schema or declared names it. The Atlas history of a whole
// PostgreSQL database or MySQL server lives in a schema of its own, and
// dropping that schema drops the history. A schema that holds another object is
// compared like any other: where a plan drops a whole MySQL database, the
// history of that database goes with it.
//
// Ask with the read as it came, before a selection: an object the selection
// leaves out still lives in the schema.
func (h HistoryTables) In(read *catalog.Database, declared *schemamodel.Database) ([]string, error) {
	if read == nil {
		return nil, nil
	}
	declares := h.declaredHistory(declared)
	var selectors, schemas []string
	for _, table := range read.Tables {
		schema := cmp.Or(table.Schema, h.info.Schema)
		if !h.named(table.Name) || declares[h.tableKey(schema, table.Name)] {
			continue
		}
		// A desired state read from another database is moved to the target's
		// schema before it is compared, so the table is named without a
		// schema wherever that is not ambiguous.
		name := table.Name
		if len(declares) > 0 {
			name = catalog.QualifyTableName(schema, table.Name)
		}
		selectors = append(selectors, exactSelector(name, "table"))
		schemas = append(schemas, schema)
	}
	if len(selectors) == 0 {
		return nil, nil
	}
	rest, err := h.Observed(read, selectors)
	if err != nil {
		return nil, err
	}
	kept := h.schemasInUse(rest, declared)
	for _, schema := range schemas {
		if schema != "" && !kept[h.info.IdentifierSemantics.TableIdentityKey(schema)] {
			selectors = append(selectors, exactSelector(schema, "schema"))
		}
	}
	slices.Sort(selectors)
	return slices.Compact(selectors), nil
}

// Observed returns read without the objects selectors name. An empty list
// returns read as it is; read itself is not changed.
func (h HistoryTables) Observed(read *catalog.Database, selectors []string) (*catalog.Database, error) {
	if read == nil || len(selectors) == 0 {
		return read, nil
	}
	filtered, _, err := ExcludeDatabaseScopeReport(read, h.scope(selectors))
	if err != nil {
		return nil, err
	}
	// An exclusion the user wrote keeps a database from being dropped while it
	// holds an excluded object. The history of a database the desired state
	// leaves out records what was done there, and goes with it.
	filtered.SchemaRemovalBlockers = maps.Clone(read.SchemaRemovalBlockers)
	return filtered, nil
}

// Desired returns desired, a state read from a database, without the objects
// selectors name. An empty list returns desired as it is; desired itself is
// not changed.
func (h HistoryTables) Desired(desired *schemamodel.Database, selectors []string) (*schemamodel.Database, error) {
	if desired == nil || len(selectors) == 0 {
		return desired, nil
	}
	filtered, _, err := ExcludeGeneratedScopeReport(desired, h.scope(selectors))
	return filtered, err
}

// scope counts the selectors from the realm, so one that names a schema and a
// table means the same on every URL.
func (h HistoryTables) scope(selectors []string) Scope {
	return Scope{
		Selections: h.selections, Exclude: selectors, DefaultSchema: h.info.Schema, RealmRelativePatterns: true,
		Dialect: h.info.Dialect, NameFolding: h.info.NameFolding,
	}
}

// declaredHistory is the history tables declared declares, by
// [HistoryTables.tableKey].
func (h HistoryTables) declaredHistory(declared *schemamodel.Database) map[string]bool {
	if declared == nil {
		return nil
	}
	fold := unquotedFold(h.info.Dialect)
	tables := make(map[string]bool)
	for _, table := range declared.Tables {
		schema, name := table.Schema, table.Name
		if fold != "" {
			schema, name = storedSpelling(schema, fold), storedSpelling(name, fold)
		}
		if h.named(name) {
			tables[h.tableKey(cmp.Or(schema, h.info.Schema), name)] = true
		}
	}
	return tables
}

func (h HistoryTables) tableKey(schema, table string) string {
	return h.info.IdentifierSemantics.QualifiedTableIdentityKey(catalog.QualifyTableName(schema, table))
}

// schemasInUse is the schemas that stay in a comparison whatever happens to a
// history table in them, by identity key: the connection's own schema, each
// one read holds an object in, and each one declared names.
func (h HistoryTables) schemasInUse(read *catalog.Database, declared *schemamodel.Database) map[string]bool {
	semantics := h.info.IdentifierSemantics
	inUse := map[string]bool{semantics.TableIdentityKey(h.info.Schema): true}
	for _, object := range schemaContents(read, h.info.Schema) {
		inUse[semantics.TableIdentityKey(object.Schema.Source)] = true
	}
	fold := unquotedFold(h.info.Dialect)
	for _, schema := range schemaprep.ServerDatabases(declared) {
		name := schema.Name
		if fold != "" {
			name = storedSpelling(name, fold)
		}
		inUse[semantics.TableIdentityKey(name)] = true
	}
	return inUse
}

// exactSelector is the exclude selector for the object of kind that the
// filter offers as name: a bare name as stored, or [catalog.QualifyTableName].
func exactSelector(name, kind string) string {
	return selectorEscaper.Replace(name) + "[type=" + kind + "]"
}

// selectorEscaper writes a name so that the characters a selector reads as its
// own stand for themselves. [path.Match] takes a backslash or a class of one
// character for most of them. A comma splits a list of selectors and a dot
// counts a part of the name wherever they stand, so each becomes a range of
// three characters around it: ".-/" and "+,-".
var selectorEscaper = strings.NewReplacer(
	`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `[[]`, ` `, `[ ]`, `.`, `[\--/]`, `,`, `[+-\-]`,
)
