package lintkit

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
)

// nameReading is how a dialect reads a name, from its descriptor.
type nameReading struct {
	// foldsBare is "lower" or "upper" where the dialect keeps a quoted name as
	// written and folds a bare one, and empty elsewhere.
	foldsBare string
	// ignoresCase says that two names that differ in case are one.
	ignoresCase bool
	// asciiFold keeps distinct non-ASCII names in case-insensitive dialects
	// such as SQLite, which folds only the ASCII letters.
	asciiFold bool
	// asciiColumns says that column names fold only ASCII case.
	asciiColumns bool
	// routinesIgnoreCase says it of the name of a routine.
	routinesIgnoreCase bool
	// temporary says which names are the session's own.
	temporary temporaryNames
	// home is the schema a bare name stands in, folded as a name is, and empty
	// where the text of a file does not say which one that is.
	home string
	// searchPath says that a bare name is looked up along the schemas of a path.
	searchPath bool
	// unnamed says that no dialect is named.
	unnamed bool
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
		asciiColumns:       names.UnquotedFold == "" && names.ColumnNames == string(identifier.ComparisonASCIIInsensitive),
		searchPath:         described.Schemas.Selection == descriptor.SchemaSelectionSearchPath || described.Name == "",
		unnamed:            described.Name == "",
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
		reading.asciiFold = names.TableNames == string(identifier.ComparisonASCIIInsensitive)
		reading.ignoresCase = described.Name == "" ||
			slices.Contains([]string{"ascii_case_insensitive", "catalog_unknown"}, names.TableNames)
	}
	if described.Name == "" {
		reading.temporary.schemas, reading.temporary.tablePrefix = []string{"PG_TEMP", "TEMP"}, "#"
	}
	reading.home = reading.fold(described.DefaultSchema)
	return reading
})

// fold is the name part spells, as the dialect compares it, without quotes.
func (r nameReading) fold(part string) string {
	part, quoted := unquoteName(part)
	if !quoted {
		return identifier.Fold(r.foldsBare).Apply(r.foldStored(part))
	}
	return r.foldStored(part)
}

func unquoteName(part string) (string, bool) {
	quoted := len(part) >= 2 && strings.ContainsRune("\"`[", rune(part[0]))
	if quoted {
		closing := part[len(part)-1:]
		part = strings.ReplaceAll(part[1:len(part)-1], closing+closing, closing)
	}
	return part, quoted
}

func (r nameReading) foldStored(part string) string {
	switch {
	case r.asciiFold:
		return identifier.FoldLower.Apply(part)
	case r.ignoresCase:
		return strings.ToLower(part)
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

// ownSchema says that a temporary object stands in a schema of its own, which a
// bare name is looked up in first, whatever schema the session is in.
func (n temporaryNames) ownSchema() bool { return len(n.schemas) > 0 || n.schemaPrefix != "" }

// placedName is a name with the place a bare one stands in.
type placedName struct {
	// parts are the parts of the name as written, each folded, the object's own
	// last.
	parts []string
	// home is the schema of a name that writes none: the one of the session, or
	// a key no schema has where the text does not say which it is.
	home string
	// database is the database of a name that writes none, and empty in the one
	// the file starts in ([Session]).
	database string
}

// is reports whether the two names are surely one object's. A name without a
// schema is that of a name with one only where the schema is the one a bare
// name stands in: `users` is `public.users` on PostgreSQL, and may be any
// `x.users` on MySQL. What an exemption passes over asks this, and not
// [sameName].
func (n placedName) is(other placedName) bool {
	return slices.Equal(n.whole(), other.whole())
}

// whole are the parts of the name with its schema, and with its database behind
// a statement that changed the one of the session.
func (n placedName) whole() []string {
	whole := slices.Clone(n.parts)
	last := len(whole) - 1
	switch {
	case last == 0:
		whole = []string{n.home, whole[0]}
	case whole[last-1] == "":
		// SQL Server's db..users.
		whole[last-1] = n.home
	}
	if len(whole) == 2 && n.database != "" {
		whole = append([]string{n.database}, whole...)
	}
	return whole
}

// sameName compares two folded names from their last part, as far as both go,
// so a name without a schema may be any table or object of that name.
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
	placedName

	reading   nameReading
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
		placedName: reading.place(parts, Session{}),
		reading:    reading,
		temporary:  reading.temporaryName(parts),
		variable:   strings.HasPrefix(parts[len(parts)-1], "@"),
	}
}

// In is this name in a statement that runs in session.
func (n TableName) In(session Session) TableName {
	if !n.IsZero() {
		n.placedName = n.reading.place(n.parts, session)
	}
	return n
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

// MayBe reports whether the two names may be one table's: a part only one of
// them writes counts as equal.
func (n TableName) MayBe(other TableName) bool {
	return !n.IsZero() && !other.IsZero() && sameName(n.parts, other.parts)
}

// Is reports whether the two names are surely one table's: a name without a
// schema is in the one a bare name stands in.
func (n TableName) Is(other TableName) bool {
	return !n.IsZero() && !other.IsZero() && n.is(other.placedName)
}

// IsTemporary is [TableName.Is] for table, the name a statement gave a
// temporary table. A bare name means that table before one of a schema, and a
// name with a schema means the table of the schema, unless the temporary one
// was given that name, as MySQL allows.
func (n TableName) IsTemporary(table TableName) bool {
	switch {
	case n.IsZero() || table.IsZero() || n.Last() != table.Last():
		return false
	case n.temporary || !n.Qualified() && n.reading.temporary.ownSchema():
		return true
	default:
		return n.Qualified() == table.Qualified() && n.Is(table)
	}
}

// Renamed is this name with its last part replaced by to's, in to's schema
// where to names one. It is the name of no table where an engine without a
// default schema renames app.users to a bare name: Oracle keeps the schema, and
// MySQL takes the database of the session.
func (n TableName) Renamed(to TableName) TableName {
	switch {
	case to.Qualified() || !n.Qualified():
		return to
	case n.reading.home == "":
		return TableName{}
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
