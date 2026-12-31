package schemaprep

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/sqlident"
)

// InlineEnumDialect reports whether dialect builds an enum column inline,
// with no standalone enum type, as its descriptor states
// (descriptor.Preparation.Enums): MySQL and MariaDB as an ENUM column type,
// ClickHouse as an Enum8 or Enum16 column type, and SQLite, SQL Server and
// Oracle as a text column with a CHECK. An engine only a provider serves has
// no descriptor here and builds a standalone enum.
//
// YDB has no enum, inline or standalone, and the renderer and the planner
// refuse one; its descriptor classes it with the standalone dialects to agree
// with [EmitsStandaloneEnumDefinitions], which keeps the enum a declaration of
// its own for that refusal to meet.
func InlineEnumDialect(dialect string) bool {
	return inlineEnumStyle(dialect) != ""
}

// inlineEnumStyle is the inline enum style dialect's descriptor states, or ""
// for a standalone enum and for a style this package does not build.
func inlineEnumStyle(dialect string) descriptor.EnumStyle {
	switch style := describe(dialect).preparation.Enums; style {
	case descriptor.EnumColumnType, descriptor.EnumNumbered, descriptor.EnumCheck:
		return style
	default:
		return ""
	}
}

// EnumColumnValues returns the values of field as an enum column, and
// whether it names one of enums as its type. Values are nil when field is not
// an enum column.
//
// A column is an enum column two ways: typed ENUM with its values on the
// field, or typed with the name of one of enums. Both spellings have to be
// read: a lowering that reads only the values on the field compares a schema
// written with `//ptah:schema:enum` and `type="status_kind"` as the enum's own
// name, and on SQLite the plan rebuilds the table on every apply. Values
// beside any other type make no enum column, since [schemamodel.Field.Enum]
// holds the values of an ENUM type, and neither does a column
// [LowerInlineEnums] built: enum('a','b'), or a text column with its CHECK.
// Lowering a lowered column therefore changes nothing.
//
// An enum column that names no declared enum gives a target without inline
// enums no type to create, so the renderer refuses it there. The returned
// slice is field's or an enum's own and is not to be changed.
func EnumColumnValues(field schemamodel.Field, enums []schemamodel.Enum) (values []string, declared bool) {
	if enum := namedEnum(field, enums); enum != nil {
		return enum.Values, true
	}
	if strings.EqualFold(field.Type, "ENUM") && len(field.Enum) > 0 {
		return field.Enum, false
	}
	return nil, false
}

// namedEnum is the enum of enums field is typed with: the one whose name the
// type is, and otherwise the one the type names in quotes, as an Atlas HCL
// reference to an enum called "My Enum" does. An array of an enum is no enum
// column.
func namedEnum(field schemamodel.Field, enums []schemamodel.Enum) *schemamodel.Enum {
	for i := range enums {
		if enums[i].Name == field.Type {
			return &enums[i]
		}
	}
	if !strings.HasPrefix(field.Type, `"`) || strings.HasSuffix(field.Type, "]") {
		return nil
	}
	return declaredenum.Of(enums).Named(field)
}

// InlineEnumValues returns the values dialect builds field with as an inline
// enum column, and nil where dialect is not an [InlineEnumDialect] or field is
// not an enum column; see [EnumColumnValues].
//
// The renderer and comparison use the same test for an enum column.
func InlineEnumValues(field schemamodel.Field, enums []schemamodel.Enum, dialect string) []string {
	if !InlineEnumDialect(dialect) {
		return nil
	}
	values, _ := EnumColumnValues(field, enums)
	return values
}

// LowerInlineEnums returns a copy of fields with every enum column described
// as dialect builds it, and fields itself where dialect is not an
// [InlineEnumDialect].
//
// Two callers need this one answer. The comparison lowers the declared side so
// it compares with what a read of such a server reports, and goschematodb
// lowers a declared schema it describes as such a read. Lowered by the
// comparison alone, a schema file compared with itself planned a MODIFY to the
// same enum on MySQL, a varchar and a CHECK on SQL Server and Oracle, and a
// table rebuild on SQLite.
func LowerInlineEnums(fields []schemamodel.Field, enums []schemamodel.Enum, dialect string) []schemamodel.Field {
	return LowerEnumColumns(fields, enums, inlineEnumForm(dialect))
}

// LowerInlineEnumForDDL builds one column using the same form as
// [LowerInlineEnums]. MySQL and MariaDB print a compact type in the catalog.
// DDL keeps the uppercase keyword and spaces between values.
func LowerInlineEnumForDDL(field schemamodel.Field, enums []schemamodel.Enum, dialect string) schemamodel.Field {
	form := inlineEnumForm(dialect)
	if form.Style != "" {
		form.lowerColumn(&field, enums, enumDDL)
	}
	return field
}

func inlineEnumForm(dialect string) EnumForm {
	target := describe(dialect)
	form := EnumForm{Style: target.preparation.Enums, CheckType: target.preparation.EnumCheckType, BackslashEscapes: target.backslashEscapes}
	if target.preparation.EnumCheckQuotesColumn {
		// Oracle requires the CHECK to spell the column exactly as declared.
		form.CheckColumn = func(name string) string { return sqlident.Ident(target.name, name) }
	}
	return form
}

// EnumForm is how a target builds an enum column inline, with no enum type
// of its own: the column's type lists the values, or numbers them, or the
// column is of CheckType and holds the values under its CHECK.
type EnumForm struct {
	// Style is descriptor.EnumColumnType, descriptor.EnumNumbered or
	// descriptor.EnumCheck. Any other style builds no enum column.
	Style descriptor.EnumStyle
	// CheckType is the type of a descriptor.EnumCheck column, such as TEXT.
	CheckType string
	// CheckColumn spells the column inside a descriptor.EnumCheck column's
	// CHECK. Nil names the column bare.
	CheckColumn func(name string) string
	// BackslashEscapes is whether the target reads a backslash in a string
	// as an escape, so each one in a value is written doubled. Measured on
	// MySQL 26.10 and MariaDB 12.3, ENUM('e\\f') stores e\f and the catalog
	// reports enum('e\\f').
	BackslashEscapes bool
}

// LowerEnumColumns returns a copy of fields with every enum column, as
// [EnumColumnValues] finds it, built in form: typed enum('a','b') for
// descriptor.EnumColumnType, with the ClickHouse type of [ClickHouseEnumType]
// for descriptor.EnumNumbered, and typed form.CheckType with the CHECK
// `<column> IN ('a', 'b')`, joined to the column's own CHECK, for
// descriptor.EnumCheck. Each built column keeps its values in Enum. A form of
// another style returns fields itself.
//
// A built column is no enum column, so lowering a lowered column changes
// nothing. The enums themselves are the caller's to drop: a target that
// builds enum columns this way keeps no enum type.
func LowerEnumColumns(fields []schemamodel.Field, enums []schemamodel.Enum, form EnumForm) []schemamodel.Field {
	switch form.Style {
	case descriptor.EnumColumnType, descriptor.EnumNumbered, descriptor.EnumCheck:
	default:
		return fields
	}
	lowered := append([]schemamodel.Field(nil), fields...)
	for i := range lowered {
		form.lowerColumn(&lowered[i], enums, enumCatalog)
	}
	return lowered
}

type enumSpelling int

const (
	enumCatalog enumSpelling = iota
	enumDDL
)

func (form EnumForm) lowerColumn(field *schemamodel.Field, enums []schemamodel.Enum, spelling enumSpelling) {
	values, _ := EnumColumnValues(*field, enums)
	if len(values) == 0 {
		return
	}
	escapes := quotesDoubled
	if form.BackslashEscapes {
		escapes = backslashesAndQuotesDoubled
	}
	field.Enum = values
	switch form.Style {
	case descriptor.EnumColumnType:
		literals := quotedEnumValues(values, escapes)
		if spelling == enumDDL {
			field.Type = "ENUM(" + strings.Join(literals, ", ") + ")"
		} else {
			field.Type = "enum(" + strings.Join(literals, ",") + ")"
		}
	case descriptor.EnumNumbered:
		field.Type = ClickHouseEnumType(values)
	case descriptor.EnumCheck:
		column := field.Name
		if form.CheckColumn != nil {
			column = form.CheckColumn(field.Name)
		}
		field.Type = form.CheckType
		field.Check = inlineEnumCheck(*field, column, escapes)
	}
}

// inlineEnumCheck is the CHECK an inline enum column carries, over the
// column spelled as column, joined to the column's own CHECK where it has one.
func inlineEnumCheck(field schemamodel.Field, column string, escapes *strings.Replacer) string {
	enumCheck := column + " IN (" + strings.Join(quotedEnumValues(field.Enum, escapes), ", ") + ")"
	if field.Check != "" {
		return "(" + field.Check + ") AND " + enumCheck
	}
	return enumCheck
}

// ClickHouseEnumType is the ClickHouse column type an enum with values is
// built as: Enum8('draft' = 1, 'live' = 2), numbered from 1 in declaration
// order, and Enum16 when there are more values than an Enum8 holds. Both the
// renderer and [LowerInlineEnums] write it, so a render builds the type a
// comparison expects the server to report.
func ClickHouseEnumType(values []string) string {
	family := "Enum8"
	if len(values) > 127 {
		family = "Enum16"
	}
	elements := make([]string, len(values))
	for i, value := range values {
		literal := strings.ReplaceAll(strings.ReplaceAll(value, `\`, `\\`), "'", `\'`)
		elements[i] = "'" + literal + "' = " + strconv.Itoa(i+1)
	}
	return family + "(" + strings.Join(elements, ", ") + ")"
}

// The escapes a value takes inside a string literal: its quotes doubled, and
// its backslashes too on a target that reads a backslash as an escape.
var (
	quotesDoubled               = strings.NewReplacer("'", "''")
	backslashesAndQuotesDoubled = strings.NewReplacer(`\`, `\\`, "'", "''")
)

// quotedEnumValues writes each value as a string literal with escapes.
func quotedEnumValues(values []string, escapes *strings.Replacer) []string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, "'"+escapes.Replace(value)+"'")
	}
	return quoted
}

// ValidateColumnTypes checks declarations before enum lowering stores
// the label list alongside the target's concrete column type.
func ValidateColumnTypes(db *schemamodel.Database, dialect string) error {
	return ValidateColumnTypesForForm(db, dialect, EnumForm{})
}

// ValidateColumnTypesForForm also accepts the concrete columns a provider
// has already prepared. Render and reverse planning can receive the output
// of lowering, which retains the labels for the provider's planning request.
func ValidateColumnTypesForForm(db *schemamodel.Database, dialect string, form EnumForm) error {
	if db == nil {
		return nil
	}
	target := describe(dialect)
	for _, original := range db.Fields {
		field := withOverrides(original, dialect)
		if err := refuseEmptyInlineEnum(db, field, dialect, form); err != nil {
			return err
		}
		typeless := target.preparation.TypelessColumns || target.generatedColumnTypesDerived && strings.TrimSpace(field.GeneratedExpression) != ""
		if (typeless || strings.TrimSpace(field.Type) != "") && len(field.Enum) == 0 {
			continue
		}
		table := qualifiedTableOf(db.Tables, field)
		if !typeless && strings.TrimSpace(field.Type) == "" {
			return fmt.Errorf("%w: column %q of table %q needs a type for %s", ptaherr.ErrInvalidSchemaDiff, field.Name, table, dialect)
		}
		if enum := namedEnum(field, db.Enums); enum != nil {
			if !slices.Equal(enum.Values, field.Enum) {
				return fmt.Errorf("%w: column %q of table %q names enum %q but lists %q. Use the declared values %q in order", ptaherr.ErrInvalidSchemaDiff, field.Name, table, enum.Name, field.Enum, enum.Values)
			}
		} else if !strings.EqualFold(field.Type, "ENUM") && !form.matchesLoweredColumn(field) {
			return fmt.Errorf("%w: column %q of table %q has an enum list on //ptah:schema:field or its schema equivalent. It needs ENUM or a declared enum type, got %q", ptaherr.ErrInvalidSchemaDiff, field.Name, table, field.Type)
		}
	}
	return nil
}

// refuseEmptyInlineEnum refuses a column of a declared enum with no values on a
// target that builds the column from the values. PostgreSQL has a type to add
// values to later, and MySQL, MariaDB, ClickHouse, SQLite, SQL Server and Oracle
// have none: lowered with nothing to list, the column keeps the enum's name for a
// type, which SQLite takes for one of its own and the others refuse.
func refuseEmptyInlineEnum(db *schemamodel.Database, field schemamodel.Field, dialect string, form EnumForm) error {
	switch form.Style {
	case descriptor.EnumColumnType, descriptor.EnumNumbered, descriptor.EnumCheck:
	default:
		if !InlineEnumDialect(dialect) {
			return nil
		}
	}
	enum := namedEnum(field, db.Enums)
	if enum == nil || len(enum.Values) > 0 {
		return nil
	}
	return fmt.Errorf("%w: column %q of table %q has the type of enum %q, which declares no values, and %s has no enum type to add values to later: declare the values",
		ptaherr.ErrUnsupportedFeature, field.Name, qualifiedTableOf(db.Tables, field), enum.QualifiedName(), dialect)
}

// qualifiedTableOf is the table of field with its schema, for a message.
func qualifiedTableOf(tables []schemamodel.Table, field schemamodel.Field) string {
	at := slices.IndexFunc(tables, func(table schemamodel.Table) bool { return table.StructName == field.StructName })
	if at < 0 {
		return field.StructName
	}
	return tables[at].QualifiedName()
}

// Rebuild the provider's spelling from the labels. A type alone cannot
// distinguish a plain text column from an enum stored under a CHECK.
func (form EnumForm) matchesLoweredColumn(field schemamodel.Field) bool {
	if form.Style != descriptor.EnumCheck && form.Style != descriptor.EnumColumnType {
		return false
	}
	source := schemamodel.Field{Name: field.Name, Type: "ENUM", Enum: field.Enum}
	want := LowerEnumColumns([]schemamodel.Field{source}, nil, form)[0]
	if field.Type != want.Type {
		return false
	}
	return form.Style == descriptor.EnumColumnType || field.Check == want.Check ||
		strings.HasPrefix(field.Check, "(") && strings.HasSuffix(field.Check, ") AND "+want.Check)
}
