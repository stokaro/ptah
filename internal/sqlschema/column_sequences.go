package sqlschema

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

// applyAlterSequence applies `ALTER SEQUENCE ... OWNED BY` to the sequence an
// earlier statement declared: the column it names becomes the owner, and
// NONE takes the owner away.
//
// Measured on PostgreSQL 18.6, the owner is a column of a table in the
// sequence's own schema (`sequence must be in same schema as table it is
// linked to`), so the owner is recorded as `table.column`, the form a read of
// the database reports. A table or a column the schema does not declare is
// refused, as the server refuses a relation that does not exist.
func applyAlterSequence(database *schemamodel.Database, document *Document, node *ast.AlterSequenceNode, sourcePlatform string) error {
	written := schemaQualified(node.Schema, node.Name)
	if node.AsType != "" || node.Start != nil || node.Increment != nil || node.MinValue != nil ||
		node.MaxValue != nil || node.Cache != nil || node.Cycle != nil || node.OwnedBy == "" {
		return fmt.Errorf("%w: ALTER SEQUENCE %s: a schema file may set a sequence's owner this way; "+
			"declare its options in its CREATE SEQUENCE", ErrUnmodeledStatement, written)
	}
	databases := declaringDatabases(database, document.base)
	sequence := resolveSequence(databases, schemamodel.Sequence{
		Schema: normalizeSQLIdentifier(sourcePlatform, node.Schema),
		Name:   normalizeSQLIdentifier(sourcePlatform, node.Name),
	}, sourcePlatform)
	if sequence == nil {
		return undeclared(fmt.Errorf("%w: ALTER SEQUENCE %s names a sequence this schema does not declare",
			ErrUnmodeledStatement, written))
	}
	if node.OwnedBy == "NONE" {
		sequence.OwnedBy = "NONE"
		return nil
	}
	owner, err := readOwner(database, document, "ALTER SEQUENCE "+written, sequence.Schema, node.OwnedBy, sourcePlatform)
	if err != nil {
		return err
	}
	sequence.OwnedBy = owner
	return nil
}

// errOwnerWithoutTable and errOwnerInAnotherSchema refuse an OWNED BY clause
// the server refuses, measured on PostgreSQL 16.16, 17.11 and 18.6: a column
// named without its table (`invalid OWNED BY option`), and a column of a table
// in a schema other than the sequence's (`sequence must be in same schema as
// table it is linked to`). CockroachDB v25.4.20 accepts a table in another
// schema, and the read refuses it there too, which is stricter than that
// server.
//
// errOwnerInADatabase refuses a column a database name qualifies. PostgreSQL
// 18.6 takes `db.public.t.id` where db is the database it is connected to and
// refuses any other (`cross-database references are not implemented`), and a
// schema file does not say which database it is read for.
var (
	errOwnerWithoutTable    = errors.New("OWNED BY names a column of a table, or NONE")
	errOwnerInAnotherSchema = errors.New("a sequence is owned by a column of a table in its own schema")
	errOwnerInADatabase     = errors.New("OWNED BY names a column as table.column or schema.table.column")
)

// ownedByColumn splits the column an OWNED BY clause names, `table.column` or
// `schema.table.column`, into the table, qualified as written, and the column.
// Each part keeps its quotes.
func ownedByColumn(ownedBy string) (table, column string, err error) {
	parts := splitSQLIdentifier(ownedBy)
	switch {
	case len(parts) < 2:
		return "", "", errOwnerWithoutTable
	case len(parts) > 3:
		return "", "", errOwnerInADatabase
	}
	return strings.Join(parts[:len(parts)-1], "."), parts[len(parts)-1], nil
}

// readOwner reads the column an OWNED BY clause names as the owner of a
// sequence in sequenceSchema. statement is how a refusal names the statement,
// `CREATE SEQUENCE s`.
//
// CREATE SEQUENCE and ALTER SEQUENCE take the clause in one grammar, so both
// read it here. Read two ways, one owner is recorded two ways, and only one of
// them matches the column a read of the database reports: read as a table
// name, `public.t.id` is the column `id` of a table `public.t`, and a plan
// against the database that holds the sequence plans `ALTER SEQUENCE ...
// OWNED BY "public.t"."id"`, which the server refuses.
//
// The table and the column are found as an ALTER TABLE finds them, so a table
// or a column the schema does not declare is refused, as PostgreSQL 16.16,
// 17.11 and 18.6 refuse a relation or a column that does not exist, a table the
// file creates after the sequence included. A schema written or left out on
// either side is the dialect's default schema, as [schemaOf] reads it, and a
// table in another schema is refused, as the server refuses it.
func readOwner(database *schemamodel.Database, document *Document, statement, sequenceSchema, ownedBy, sourcePlatform string) (string, error) {
	tableName, columnName, err := ownedByColumn(ownedBy)
	if err != nil {
		return "", fmt.Errorf("%s OWNED BY %s: %w", statement, ownedBy, err)
	}
	target, found := findAlterTarget(database, document.base, tableName, sourcePlatform)
	if !found {
		return "", undeclared(fmt.Errorf("%w: %s OWNED BY %s names a table this schema does not declare",
			ErrUnmodeledStatement, statement, ownedBy))
	}
	field := target.field(columnName)
	if field == nil {
		return "", fmt.Errorf("%s OWNED BY %s names a column the table does not declare", statement, ownedBy)
	}
	if schemaOf(target.table.Schema, sourcePlatform) != schemaOf(sequenceSchema, sourcePlatform) {
		return "", fmt.Errorf("%s OWNED BY %s: %w", statement, ownedBy, errOwnerInAnotherSchema)
	}
	return ownerReference(target.table.Name, field.Name), nil
}

// ownerReference is how a sequence records column of table as its owner, as
// [tableref.Column] writes a column reference, so a name holding a dot is
// quoted, `"a.b".id` and `a."x.y"`, and so is one with white space at either
// end. The table is in the sequence's own schema. A read of the database writes
// the owner the same way, and the renderer reads the quotes back. Joined with a
// bare dot, the two owners are the one string `a.b.id`, which [ownerOf] cannot
// split and the renderer writes as `OWNED BY "a"."b"."id"`.
func ownerReference(table, column string) string {
	return tableref.Column("", table, column)
}

// schemaOf is the schema a name written in schema is in: schema itself, or
// the dialect's default schema for a name written without one.
func schemaOf(schema, sourcePlatform string) string {
	return cmp.Or(schema, factsOf(sourcePlatform).defaultSchema)
}

// resolveSequence returns the declared sequence that a statement naming
// written reaches, looking in each database in order, or nil. written is read
// already, as [toSequence] reads a declaration.
func resolveSequence(databases []*schemamodel.Database, written schemamodel.Sequence, sourcePlatform string) *schemamodel.Sequence {
	key := sequenceKey(written, sourcePlatform)
	for _, database := range databases {
		for i := range database.Sequences {
			if sequenceKey(database.Sequences[i], sourcePlatform) == key {
				return &database.Sequences[i]
			}
		}
	}
	return nil
}

// applyAddIdentity gives a column the identity `ALTER COLUMN ... ADD
// GENERATED ... AS IDENTITY` states, as the same clause written on the column
// gives it: the generation, the start, the increment and the options as
// written.
//
// Measured on PostgreSQL 18.6, the server refuses the statement on a column
// that is already an identity (`is already an identity column`), one with a
// default, which a serial column has (`already has a default value`), a
// nullable one (`must be declared NOT NULL before identity can be added`),
// and one of any type but smallint, integer and bigint, a domain over one
// included (`identity column type must be smallint, integer, or bigint`).
// The read refuses each of them too.
func applyAddIdentity(target alterTarget, field *schemamodel.Field, operation *ast.AlterColumnOperation) error {
	refuse := func(reason string) error {
		return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s ADD GENERATED: %s", target.written, operation.ColumnName, reason)
	}
	switch {
	case field.IdentityGeneration != "":
		return refuse("the column is an identity column already")
	case field.DefaultSet || field.Default != "" || field.DefaultExpr != "" || autoincrement.SerialType(field.Type):
		return refuse("the column has a default, and an identity column takes none")
	case field.Nullable && !target.isPrimaryKeyColumn(field):
		return refuse("the column has to be NOT NULL to take an identity")
	case integerTypeOf(field.Type) == "":
		return refuse("an identity column is smallint, integer or bigint")
	}
	field.IdentityGeneration = operation.IdentityGeneration
	field.IdentityStart = operation.IdentityStart
	field.IdentityIncrement = operation.IdentityIncrement
	field.IdentityOptions = operation.IdentityOptions
	field.AutoInc = true
	if factsOf(target.sourcePlatform).columns.IdentityNotNull {
		field.Nullable = false
	}
	return nil
}

// serialColumn is a column a serial type builds, by table and column.
type serialColumn struct{ table, column string }

// expandSerialColumn rewrites a serial column into what its serial type builds,
// so that an ALTER COLUMN action changes that, as the server does. A serial
// type is shorthand, and nothing of it is left once the column exists:
// PostgreSQL and YugabyteDB build an integer column NOT NULL with a nextval
// default over a sequence the column owns, and CockroachDB an INT8 column NOT
// NULL with the unique_rowid() default. Measured on PostgreSQL 16.16 and
// CockroachDB 26.4.3, ALTER COLUMN TYPE keeps the default, and on PostgreSQL
// the sequence keeps its own type; DROP DEFAULT leaves the sequence owned by
// the column. [Document.foldColumnSequences] folds the column back where the
// statements leave it as the serial type builds it.
//
// A read with no dialect does not say which of the two the column is, so it
// refuses the statement. Another dialect's serial type is left as it is.
func (t alterTarget) expandSerialColumn(field *schemamodel.Field, operation *ast.AlterColumnOperation) error {
	if !isSerialType(field.Type) {
		return nil
	}
	facts := factsOf(t.sourcePlatform)
	switch {
	case t.sourcePlatform == "":
		return fmt.Errorf("%w: ALTER TABLE %s ALTER COLUMN %s changes a %s column, and what the column keeps "+
			"depends on the database", ErrUnmodeledStatement, t.written, operation.ColumnName, field.Type)
	case facts.serialDefault != "":
		field.Type = "int8"
		field.DefaultExpr = facts.serialDefault
	case facts.ownedSequences:
		integer := pgtypename.Format(field.Type)
		name := t.serialSequenceName(field)
		t.databases[0].Sequences = append(t.databases[0].Sequences, schemamodel.Sequence{
			Schema:  t.table.Schema,
			Name:    name,
			AsType:  integer,
			OwnedBy: ownerReference(t.table.Name, field.Name),
		})
		field.Type = integer
		field.DefaultExpr = nextvalDefault(t.sourcePlatform, t.table.Schema, name)
	default:
		return nil
	}
	field.Nullable = false
	return nil
}

// serialSequenceName is the name of the sequence built for the serial column:
// the one it was declared with, numbered where a relation held the plain name,
// and kept when the column is renamed.
func (t alterTarget) serialSequenceName(field *schemamodel.Field) string {
	if name, ok := t.document.serialSequences[serialColumn{table: t.structName, column: field.Name}]; ok {
		return name
	}
	return pgname.Sequence(t.table.Name, field.Name)
}

// keepSerialSequence moves the sequence of a serial column to the name the
// column is renamed to, and leaves none under the old name.
func (t alterTarget) keepSerialSequence(field *schemamodel.Field, newName string) {
	old := serialColumn{table: t.structName, column: field.Name}
	name := ""
	if isSerialType(field.Type) || field.IdentityGeneration != "" {
		name = t.serialSequenceName(field)
	}
	delete(t.document.serialSequences, old)
	t.document.setSerialSequence(serialColumn{table: t.structName, column: newName}, name)
}

// declareSerialSequence records the sequence of the column a statement
// declares, which the pass over the file's names numbered as the server does.
func (d *Document) declareSerialSequence(table, column string, declaration *ast.ColumnNode) {
	key := serialColumn{table: table, column: column}
	delete(d.serialSequences, key)
	if d.names != nil {
		d.setSerialSequence(key, d.names.serials[declaration])
	}
}

// setSerialSequence records name as the sequence of the column, and nothing for
// an empty name.
func (d *Document) setSerialSequence(column serialColumn, name string) {
	if name == "" {
		return
	}
	if d.serialSequences == nil {
		d.serialSequences = make(map[serialColumn]string)
	}
	d.serialSequences[column] = name
}

// nextvalDefault is the default that draws from the sequence name in schema.
func nextvalDefault(sourcePlatform, schema, name string) string {
	reference := regclassPart(sourcePlatform, name)
	if schema != "" {
		reference = regclassPart(sourcePlatform, schema) + "." + reference
	}
	return "nextval('" + strings.ReplaceAll(reference, "'", "''") + "'::regclass)"
}

// regclassPart writes one part of a name inside a regclass constant: bare where
// the server reads it back unchanged, and double-quoted otherwise.
func regclassPart(sourcePlatform, name string) string {
	if name == strings.ToLower(name) && sqlident.BareOrQuoted(sourcePlatform, name) == name {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// applySetType changes a column's type. A serial type is a shorthand CREATE
// TABLE and ADD COLUMN read, not a type: PostgreSQL 16.16 answers `type
// "serial" does not exist` to it. CockroachDB 26.4.3 reads it in ALTER COLUMN
// as the integer type alone, with no default: serial and bigserial as INT8,
// serial4 as INT4 and smallserial as INT2.
func applySetType(target alterTarget, field *schemamodel.Field, operation *ast.AlterColumnOperation) error {
	columnType := operation.Type
	if isSerialType(columnType) {
		facts := factsOf(target.sourcePlatform)
		switch {
		case facts.serialDefault != "":
			columnType = cockroachSerialInteger(columnType)
		case facts.ownedSequences || target.sourcePlatform == "":
			return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s TYPE %s: a column cannot change to a serial type; "+
				"change it to the integer type, and declare the sequence and the default",
				target.written, operation.ColumnName, operation.Type)
		}
	}
	// The mark of an engine's own type name follows the name, as
	// [takeOwnTypeNames] sets it on a column definition: the JSON of ALTER
	// COLUMN j TYPE JSON is ClickHouse's own, and a String in its place is not.
	// A document read in the engine's own names marks every type, whatever its
	// name ([EngineTypeNames]), and that mark stays.
	switch {
	case schemaprep.NamesOwnType(target.sourcePlatform, columnType):
		field.TypeIsDeclaredText = true
	case schemaprep.NamesOwnType(target.sourcePlatform, field.Type):
		field.TypeIsDeclaredText = false
	}
	field.Type = columnType
	field.TypeIsDeclaredText = schemaprep.NamesOwnType(target.sourcePlatform, columnType)
	if target.sourcePlatform == "" || factsOf(target.sourcePlatform).columns.AlterTypeResetsCollation {
		// ALTER TYPE without COLLATE takes the new type's default collation.
		field.Collate = ""
	}
	return nil
}

// cockroachSerialInteger is the integer type CockroachDB gives a serial type
// named in ALTER COLUMN TYPE.
func cockroachSerialInteger(serial string) string {
	switch strings.ToLower(strings.TrimSpace(serial)) {
	case "serial4":
		return "int4"
	case "smallserial", "serial2":
		return "int2"
	default:
		return "int8"
	}
}

// integerTypeOf is the integer type a column type names, smallint, integer
// or bigint, or "" for any other type.
func integerTypeOf(columnType string) string {
	switch strings.ToLower(strings.TrimSpace(columnType)) {
	case "smallint", "int2":
		return "smallint"
	case "integer", "int", "int4":
		return "integer"
	case "bigint", "int8":
		return "bigint"
	default:
		return ""
	}
}

// serialTypes are the serial type that builds a column of each integer type,
// and the largest value that type holds, which is the MAXVALUE of the
// sequence the serial type builds.
var serialTypes = map[string]struct {
	serial   string
	maxValue int64
}{
	"smallint": {serial: "smallserial", maxValue: math.MaxInt16},
	"integer":  {serial: "serial", maxValue: math.MaxInt32},
	"bigint":   {serial: "bigserial", maxValue: math.MaxInt64},
}

// nextvalOf matches a column default that draws from one sequence the way the
// server ties the two: nextval of a regclass constant, written with or without
// the cast. Under a `::text` cast the name is looked up on each call, and the
// server records no dependency on the sequence, so the default is an ordinary
// default.
var nextvalOf = regexp.MustCompile(`(?i)^nextval\('((?:[^']|'')+)'(?:::regclass)?\)$`)

// foldColumnSequences folds each sequence the serial type builds for a column
// into the column, once a document's statements are read, on a dialect whose
// serial column draws from a sequence it owns, as the descriptor's
// Comparison.SerialOwnsSequence states.
//
// pg_dump writes a serial column as four statements: the column with a plain
// integer type, CREATE SEQUENCE, ALTER SEQUENCE ... OWNED BY the column, and
// SET DEFAULT nextval of the sequence. They build one column, the one `id
// serial` builds, and a read of the database reports it so: the column, and no
// sequence of its own ([catalog.Column.OwnedSequence]). So the column takes
// its serial type and the sequence leaves the declarations, and the file reads
// as the model `id serial` reads as. Kept as four, the file plans CREATE
// SEQUENCE for the sequence the database it was dumped from holds.
//
// A sequence is folded only where the serial type builds it as written: the
// column NOT NULL, of an integer type, drawing its default from the sequence
// that column owns; the sequence of the column's type, under the name the
// serial type gives it, with every option the server's default and no
// comment. Any other stays a sequence of its own, with its owner and its
// options, so nothing the file states is dropped.
func (d *Document) foldColumnSequences(database *schemamodel.Database, sourcePlatform string) {
	if !factsOf(sourcePlatform).serialOwnsSequence {
		return
	}
	databases := declaringDatabases(database, d.base)
	for _, holder := range databases {
		kept := slices.DeleteFunc(holder.Sequences, func(sequence schemamodel.Sequence) bool {
			field, serial := serialColumnOf(databases, sequence, sourcePlatform)
			if field == nil {
				return false
			}
			field.Type = serial
			field.DefaultExpr = ""
			return true
		})
		// A file that declares its serial columns in one statement each
		// declares no sequence, and so holds none rather than an empty list.
		if len(kept) == 0 {
			kept = nil
		}
		holder.Sequences = kept
	}
}

// serialColumnOf returns the column whose serial type builds sequence, and
// that type, or nil where [Document.foldColumnSequences] keeps the sequence.
func serialColumnOf(databases []*schemamodel.Database, sequence schemamodel.Sequence, sourcePlatform string) (*schemamodel.Field, string) {
	if sequence.Comment != "" || !sequence.Facets.IsZero() || len(sequence.Dialects) > 0 {
		return nil, ""
	}
	table, field := ownerOf(databases, sequence, sourcePlatform)
	if field == nil || (field.Nullable && !field.Primary && !slices.Contains(table.PrimaryKey, field.Name)) {
		return nil, ""
	}
	// A column of another type has no serial type, and no sequence holds the
	// options of one: a sequence's type is an integer type.
	integer := integerTypeOf(field.Type)
	serial := serialTypes[integer]
	if !drawsFrom(field.DefaultExpr, sequence, sourcePlatform) ||
		sequence.Name != pgname.Sequence(table.Name, field.Name) || !serialOptions(sequence, integer, serial.maxValue) {
		return nil, ""
	}
	return field, serial.serial
}

// ownerOf returns the table and the column that own sequence, or nil for
// each where the sequence has no owner the schema declares.
//
// The owner is held as [ownerReference] writes it, a table of the sequence's
// own schema and its column, with each name as the model holds it, so it is
// split by its quotes and matched against the model's names as they are rather
// than read again as SQL: read again, the unquoted `Order` of `Order.Id` would
// fold to `order`.
func ownerOf(databases []*schemamodel.Database, sequence schemamodel.Sequence, sourcePlatform string) (*schemamodel.Table, *schemamodel.Field) {
	owner, owned := tableref.ParseColumn(sequence.OwnedBy)
	if !owned || owner.Schema != "" {
		return nil, nil
	}
	tableName, columnName := owner.Table, owner.Column
	for _, database := range databases {
		for i := range database.Tables {
			table := &database.Tables[i]
			if table.Name != tableName || schemaOf(table.Schema, sourcePlatform) != schemaOf(sequence.Schema, sourcePlatform) {
				continue
			}
			fields, names := tableColumns(databases, table.StructName)
			if index := slices.Index(names, columnName); index >= 0 {
				return table, fields[index]
			}
			return table, nil
		}
	}
	return nil, nil
}

// drawsFrom reports whether a column default is nextval of sequence.
func drawsFrom(defaultExpr string, sequence schemamodel.Sequence, sourcePlatform string) bool {
	drawn := nextvalOf.FindStringSubmatch(strings.TrimSpace(defaultExpr))
	if drawn == nil {
		return false
	}
	schema, name := normalizeSQLTableIdentifier(sourcePlatform, strings.ReplaceAll(drawn[1], "''", "'"))
	return sequenceKey(schemamodel.Sequence{Schema: schema, Name: name}, sourcePlatform) == sequenceKey(sequence, sourcePlatform)
}

// serialOptions reports whether sequence holds the options a serial type
// gives the sequence of a column of the integer type: that type, which a
// sequence that states none takes only when it is bigint, start and minimum
// 1, increment and cache 1, the type's largest value as the maximum, and no
// cycle. An option the declaration leaves out is the server's default.
func serialOptions(sequence schemamodel.Sequence, integer string, maxValue int64) bool {
	canonical := sequence
	canonical.Canonicalize()
	if cmp.Or(canonical.AsType, "bigint") != integer || sequence.Cycle {
		return false
	}
	for _, option := range []struct {
		value *int64
		want  int64
	}{
		{sequence.Start, 1}, {sequence.Increment, 1}, {sequence.MinValue, 1}, {sequence.Cache, 1}, {sequence.MaxValue, maxValue},
	} {
		if option.value != nil && *option.value != option.want {
			return false
		}
	}
	return true
}
