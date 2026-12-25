package lintkit

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// nameReading is how a dialect reads a name, from its descriptor.
type nameReading struct {
	// foldsBare is "lower" or "upper" where the dialect keeps a quoted name as
	// written and folds a bare one, and empty elsewhere.
	foldsBare string
	// ignoresCase says that two names that differ in case are one.
	ignoresCase bool
	// routinesIgnoreCase says it of the name of a routine.
	routinesIgnoreCase bool
	// temporary says which names are the session's own.
	temporary temporaryNames
}

// temporaryNames are the names that make an object temporary, in upper case.
type temporaryNames struct {
	schemas      []string
	schemaPrefix string
	database     string
	tablePrefix  string
	// globalPersists says that a CREATE GLOBAL TEMPORARY TABLE makes a table
	// of the schema.
	globalPersists bool
}

// nameReadings states how each dialect compares names. SQL Server's names
// follow the collation of the database, whose default ignores case, and are
// read that way. MySQL's table names follow a setting that keeps case on Linux,
// and are read as written. Where no dialect is named, names that differ in case
// alone are one.
var nameReadings = descriptortable.New(func(described descriptor.Dialect) nameReading {
	names := described.Identifiers
	reading := nameReading{
		routinesIgnoreCase: described.Comparison.RoutineNamesFold,
		temporary: temporaryNames{
			schemaPrefix:   strings.ToUpper(described.TemporarySchemaPrefix),
			database:       strings.ToUpper(described.TemporaryDatabase),
			tablePrefix:    described.TemporaryTablePrefix,
			globalPersists: described.Grammar.Statements.PersistentGlobalTemporaryTables,
		},
	}
	if described.TemporarySchema != "" {
		reading.temporary.schemas = []string{strings.ToUpper(described.TemporarySchema)}
	}
	switch {
	case names.UnquotedFold != "":
		reading.foldsBare = names.UnquotedFold
	case described.Comparison.QuotedNamesKeepCase:
		reading.foldsBare = "lower"
	default:
		reading.ignoresCase = described.Name == "" ||
			slices.Contains([]string{"ascii_case_insensitive", "catalog_unknown"}, names.TableNames)
	}
	if described.Name == "" {
		reading.temporary.schemas, reading.temporary.tablePrefix = []string{"PG_TEMP", "TEMP"}, "#"
	}
	return reading
})

// fold is the name part spells, as the dialect compares it, without quotes.
func (r nameReading) fold(part string) string {
	quoted := len(part) >= 2 && strings.ContainsRune("\"`[", rune(part[0]))
	if quoted {
		closing := part[len(part)-1:]
		part = strings.ReplaceAll(part[1:len(part)-1], closing+closing, closing)
	}
	switch {
	case r.ignoresCase, r.foldsBare == "lower" && !quoted:
		return strings.ToLower(part)
	case r.foldsBare == "upper" && !quoted:
		return strings.ToUpper(part)
	default:
		return part
	}
}

// temporaryName reports whether the parts of a name, folded, place the object
// in a session of its own whatever statement created it: SQL Server's #t and
// tempdb..t, PostgreSQL's pg_temp.t and SQLite's temp.t.
func (r nameReading) temporaryName(parts []string) bool {
	last := len(parts) - 1
	if r.temporary.tablePrefix != "" && strings.HasPrefix(parts[last], r.temporary.tablePrefix) {
		return true
	}
	if last == 0 {
		return false
	}
	schema := strings.ToUpper(parts[last-1])
	return slices.Contains(r.temporary.schemas, schema) ||
		r.temporary.schemaPrefix != "" && strings.HasPrefix(schema, r.temporary.schemaPrefix) ||
		last > 1 && r.temporary.database != "" && strings.EqualFold(parts[last-2], r.temporary.database)
}

// sameName compares two folded names from their last part, as far as both go,
// so a name without a schema is any table or object of that name.
func sameName(a, b []string) bool {
	for i := 1; i <= min(len(a), len(b)); i++ {
		if x, y := a[len(a)-i], b[len(b)-i]; x != y && (i == 1 || x != "" && y != "") {
			return false
		}
	}
	return true
}

// TableName is the name of a table as its dialect compares names.
type TableName struct {
	parts     []string
	temporary bool
	variable  bool
}

// TableNameOf reads the name ref spells. Its zero value, which an empty
// reference gives, is the name of no table.
func TableNameOf(dialect string, ref TableReference) TableName {
	if ref.Normalized == "" {
		return TableName{}
	}
	reading := nameReadings.Get(dialect)
	written := splitName(ref.Name)
	parts := make([]string, 0, len(written))
	for _, part := range written {
		parts = append(parts, reading.fold(part))
	}
	return TableName{
		parts:     parts,
		temporary: reading.temporaryName(parts),
		variable:  strings.HasPrefix(parts[len(parts)-1], "@"),
	}
}

// CreatesTemporaryTable reports whether the CREATE TABLE w makes a table of
// the session, by its words or by the name it gives.
func CreatesTemporaryTable(dialect string, w []string, name TableName) bool {
	table := slices.Index(w, "TABLE")
	if name.temporary || table < 0 {
		return name.temporary
	}
	head := w[:table]
	persists := slices.Contains(head, "GLOBAL") && nameReadings.Get(dialect).temporary.globalPersists
	return !persists && (slices.Contains(head, "TEMP") || slices.Contains(head, "TEMPORARY"))
}

// IsZero reports the name of no table.
func (n TableName) IsZero() bool { return len(n.parts) == 0 }

// Last is the table's own name, without a schema.
func (n TableName) Last() string { return n.parts[len(n.parts)-1] }

// Qualified reports a name with a schema or a database.
func (n TableName) Qualified() bool { return len(n.parts) > 1 }

// Temporary reports a name that only a table of the session can have.
func (n TableName) Temporary() bool { return n.temporary }

// Variable reports SQL Server's table variable, which holds only the rows its
// batch put there.
func (n TableName) Variable() bool { return n.variable }

// Same reports whether the two names may be one table's: a part only one of
// them writes counts as equal.
func (n TableName) Same(other TableName) bool {
	return !n.IsZero() && !other.IsZero() && sameName(n.parts, other.parts)
}

// Renamed is this name with its last part replaced by to's, in to's schema
// where to names one.
func (n TableName) Renamed(to TableName) TableName {
	if to.Qualified() || !n.Qualified() {
		return to
	}
	to.parts = append(slices.Clone(n.parts[:len(n.parts)-1]), to.Last())
	return to
}

// InSchema is this name in the schema of the name schema.
func (n TableName) InSchema(schema TableName) TableName {
	if n.IsZero() || schema.IsZero() {
		return TableName{}
	}
	n.parts = []string{schema.Last(), n.Last()}
	return n
}

// splitName cuts a written name at the dots outside its quotes.
func splitName(name string) []string {
	var parts []string
	start := 0
	var closing byte
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case closing != 0:
			if c == closing {
				closing = 0
			}
		case c == '[':
			closing = ']'
		case c == '"' || c == '`':
			closing = c
		case c == '.':
			parts = append(parts, name[start:i])
			start = i + 1
		}
	}
	return append(parts, name[start:])
}
