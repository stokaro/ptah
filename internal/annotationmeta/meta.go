// Package annotationmeta defines Ptah Go annotation directive metadata.
//
// The frontend's own directives are a source constant. A feature owner's
// directives come from the owner, through an [annotation.Set] the caller
// selects, and a [Catalog] joins the two. Every question about a directive is
// asked of a catalog, so a surface that lists or validates directives cannot
// forget the owners its caller selected.
package annotationmeta

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/matviewrefresh"
)

// Scope describes where a directive is valid in Go source.
type Scope = annotation.Scope

// The scopes a directive may name.
const (
	ScopeFile   = annotation.ScopeFile
	ScopeStruct = annotation.ScopeStruct
	ScopeField  = annotation.ScopeField
)

// Attribute describes a single directive attribute.
type Attribute = annotation.Attribute

// Directive describes one //ptah annotation directive.
type Directive = annotation.Directive

// Catalog is the directives one parse or one surface knows: the frontend's
// own, and those of the owners its caller selected. The zero value knows
// none. A Catalog is safe for concurrent use.
type Catalog struct {
	platforms  []string
	directives []Directive
}

// Common is the catalog of the frontend's own directives, without any owner.
func Common() Catalog {
	return Catalog{directives: directives}
}

// NewCatalog joins the frontend's own directives with those of the owners in
// set and in each of more, and adds to each of the frontend's directives the
// attributes owners add to it. more holds sets a surface knows beside the one
// its runtime selected, such as the directives official providers published
// for engines the runtime does not serve; their directives follow set's. It
// refuses an unselected set, an owner directive that takes the name of one of
// the frontend's own or of another owner's, an owner attribute the directive
// declares already, owner attributes or target scopes on a directive that is
// not the frontend's, and an attribute whose Value and Boolean disagree.
func NewCatalog(set annotation.Set, more ...annotation.Set) (Catalog, error) {
	sets := append([]annotation.Set{set}, more...)
	for _, each := range sets {
		if err := checkSet(each); err != nil {
			return Catalog{}, err
		}
	}
	joined := make([]Directive, 0, len(directives))
	for _, own := range directives {
		var added []Attribute
		for _, each := range sets {
			added = append(added, each.Attributes(own.Name)...)
		}
		if len(added) == 0 {
			joined = append(joined, own)
			continue
		}
		widened := own.Clone()
		for _, attribute := range added {
			if slices.ContainsFunc(widened.Attributes, func(existing Attribute) bool { return existing.Name == attribute.Name }) {
				return Catalog{}, fmt.Errorf("an owner adds attribute %q to %q, which declares it already", attribute.Name, own.Name)
			}
			widened.Attributes = append(widened.Attributes, attribute)
		}
		joined = append(joined, widened)
	}
	for _, each := range sets {
		for _, directive := range each.Directives() {
			owner, _ := each.Owner(directive.Name)
			if slices.ContainsFunc(directives, func(own Directive) bool { return own.Name == directive.Name }) {
				return Catalog{}, fmt.Errorf("directive %q of %s takes the name of one of the frontend's own", directive.Name, owner)
			}
			if slices.ContainsFunc(joined, func(declared Directive) bool { return declared.Name == directive.Name }) {
				return Catalog{}, fmt.Errorf("directive %q of %s takes the name of another owner's", directive.Name, owner)
			}
			joined = append(joined, directive)
		}
	}
	for _, directive := range joined {
		for _, attribute := range directive.Attributes {
			if err := checkBooleanDeclaration(directive.Name, attribute); err != nil {
				return Catalog{}, err
			}
		}
	}
	var platforms []string
	for _, each := range sets {
		platforms = append(platforms, each.Platforms()...)
	}
	return Catalog{directives: joined, platforms: platforms}, nil
}

// KnownPlatform includes the targets and aliases of the selected runtime.
func (c Catalog) KnownPlatform(name string) bool {
	return dialectscope.KnownPlatform(name, c.platforms)
}

// checkBooleanDeclaration refuses an attribute whose value is a boolean and
// that is not declared Boolean, and one declared Boolean whose value is not a
// boolean. The parser reads a bare word as true only for an attribute declared
// Boolean and refuses one for any other: a boolean declared without it would
// refuse the bare form every other boolean takes, and a value of another
// shape declared with it would read as "true".
func checkBooleanDeclaration(directive string, attribute Attribute) error {
	holdsBoolean := attribute.Value == valueBoolean
	if holdsBoolean && !attribute.Boolean {
		return fmt.Errorf("attribute %q of %q holds a boolean and is not declared Boolean; every boolean attribute may be written bare",
			attribute.Name, directive)
	}
	if attribute.Boolean && !holdsBoolean {
		return fmt.Errorf("attribute %q of %q is declared Boolean and holds a %q value; only a boolean attribute may be written bare",
			attribute.Name, directive, attribute.Value)
	}
	return nil
}

// checkSet refuses an unselected set, and one whose owners add attributes to,
// or read scoped declarations of, a directive that is not the frontend's.
func checkSet(set annotation.Set) error {
	if !set.Selected() {
		return annotation.ErrUnselected
	}
	for _, name := range set.AttributedDirectives() {
		if !slices.ContainsFunc(directives, func(own Directive) bool { return own.Name == name }) {
			return fmt.Errorf("an owner adds attributes to %q, which is not one of the frontend's own directives", name)
		}
	}
	for _, name := range set.TargetScopedDirectives() {
		if !slices.ContainsFunc(directives, func(own Directive) bool { return own.Name == name }) {
			return fmt.Errorf("an owner reads scoped declarations of %q, which is not one of the frontend's own directives", name)
		}
	}
	return nil
}

// Directives returns every directive of the catalog in stable order.
func (c Catalog) Directives() []Directive {
	out := make([]Directive, len(c.directives))
	copy(out, c.directives)
	return out
}

// Lookup returns metadata for name, without a leading // comment marker.
func (c Catalog) Lookup(name string) (Directive, bool) {
	name = strings.TrimPrefix(strings.TrimSpace(name), "//")
	i := slices.IndexFunc(c.directives, func(d Directive) bool {
		return d.Name == name
	})
	if i < 0 {
		return Directive{}, false
	}
	return c.directives[i], true
}

// AllowsScope reports whether directive can be attached at scope.
func AllowsScope(directive Directive, scope Scope) bool {
	return slices.Contains(directive.Scopes, scope)
}

// MatchCommentDirective returns the directive matching a comment line.
func (c Catalog) MatchCommentDirective(comment string) (Directive, bool) {
	body := commentBody(comment)
	for _, directive := range c.directivesByDescendingLength() {
		if !strings.HasPrefix(body, directive.Name) {
			continue
		}
		rest := body[len(directive.Name):]
		if rest == "" || rest[0] == ' ' || rest[0] == '\t' {
			return directive, true
		}
	}
	return Directive{}, false
}

// CommentDirectiveName returns the directive a comment line is written as,
// such as "ptah:schema:field", whether or not any catalog declares it: the
// first word of a line comment that starts with `ptah:` and a name. A comment
// that does not is documentation, and reports false.
//
// It reads the line as [Catalog.MatchCommentDirective] reads it, so the two
// agree on what a directive comment is: a line one of them matches the other
// names.
func CommentDirectiveName(comment string) (string, bool) {
	trimmed := strings.TrimSpace(comment)
	if !strings.HasPrefix(trimmed, "//") {
		return "", false
	}
	name, _, _ := strings.Cut(commentBody(trimmed), " ")
	name, _, _ = strings.Cut(name, "\t")
	rest, ok := strings.CutPrefix(name, "ptah:")
	if !ok || rest == "" {
		return "", false
	}
	return name, true
}

// commentBody is a comment line without its marker and surrounding space.
func commentBody(comment string) string {
	return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(comment), "//"))
}

// KnownAttributes returns a set containing every declared attribute name.
func (c Catalog) KnownAttributes(directive string) map[string]bool {
	spec, ok := c.Lookup(directive)
	if !ok {
		return nil
	}
	out := make(map[string]bool, len(spec.Attributes))
	for _, attr := range spec.Attributes {
		out[attr.Name] = true
	}
	return out
}

// MissingRequiredAttributes returns required attributes whose values are absent
// or empty without AllowEmpty. Parsing and export use the same predicate so a
// directive an owner writes has the same meaning when the frontend reads it.
func (c Catalog) MissingRequiredAttributes(directive string, values map[string]string) []string {
	spec, ok := c.Lookup(directive)
	if !ok {
		return nil
	}
	var out []string
	for _, attr := range spec.Attributes {
		value, present := values[attr.Name]
		if attr.Required && (!present || !attr.AllowEmpty && strings.TrimSpace(value) == "") {
			out = append(out, attr.Name)
		}
	}
	return out
}

// Attribute returns the declaration of attribute name on directive. It
// reports false for a name the directive does not declare, a
// platform.<dialect>.<key> override among them.
func (c Catalog) Attribute(directive, name string) (Attribute, bool) {
	spec, ok := c.Lookup(directive)
	if !ok {
		return Attribute{}, false
	}
	i := slices.IndexFunc(spec.Attributes, func(attr Attribute) bool { return attr.Name == name })
	if i < 0 {
		return Attribute{}, false
	}
	return spec.Attributes[i], true
}

// AllowsAttribute reports whether key is valid for directive.
func (c Catalog) AllowsAttribute(directive, key string) bool {
	spec, ok := c.Lookup(directive)
	if !ok {
		return false
	}
	if spec.AllowPlatform && IsPlatformAttribute(key) {
		return true
	}
	return slices.ContainsFunc(spec.Attributes, func(attr Attribute) bool {
		return attr.Name == key
	})
}

// PlatformAttributePattern is the JSON Schema pattern for dialect-specific
// override attributes accepted by the Go annotation parser.
const PlatformAttributePattern = `^platform\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*$`

// IsPlatformAttribute reports whether key has the platform.<dialect>.<name>
// shape consumed by parseutils.ParsePlatformSpecific.
func IsPlatformAttribute(key string) bool {
	parts := strings.Split(key, ".")
	if len(parts) < 3 || parts[0] != "platform" {
		return false
	}
	for _, part := range parts[1:] {
		if !isIdentifierPart(part) {
			return false
		}
	}
	return true
}

func isIdentifierPart(part string) bool {
	if part == "" {
		return false
	}
	for _, r := range part {
		if r == '_' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}

// AttributeNames returns sorted attribute names for directive.
func (c Catalog) AttributeNames(directive string) []string {
	spec, ok := c.Lookup(directive)
	if !ok {
		return nil
	}
	names := make([]string, 0, len(spec.Attributes))
	for _, attr := range spec.Attributes {
		names = append(names, attr.Name)
	}
	sort.Strings(names)
	return names
}

// SensitiveAttributes returns the attribute names of directive whose values are
// credentials, including alias spellings. Display surfaces use this to redact a
// value without re-deriving which attributes are secret.
func (c Catalog) SensitiveAttributes(directive string) map[string]bool {
	found, ok := c.Lookup(directive)
	if !ok {
		return nil
	}
	sensitive := make(map[string]bool)
	for _, attribute := range found.Attributes {
		if attribute.Sensitive {
			sensitive[attribute.Name] = true
		}
	}
	// An alias of a sensitive attribute is just as sensitive.
	for _, attribute := range found.Attributes {
		if attribute.AliasFor != "" && sensitive[attribute.AliasFor] {
			sensitive[attribute.Name] = true
		}
	}
	if len(sensitive) == 0 {
		return nil
	}
	return sensitive
}

// AllSensitiveAttributes returns every attribute name marked Sensitive on any
// directive of the catalog, including alias spellings.
//
// Redaction uses this rather than SensitiveAttributes because a redactor must be
// the widest matcher in the system, not the narrowest. It must still protect a
// sensitive attribute when the surrounding directive is malformed.
func (c Catalog) AllSensitiveAttributes() map[string]bool {
	sensitive := make(map[string]bool)
	for _, directive := range c.directives {
		for _, attribute := range directive.Attributes {
			if attribute.Sensitive {
				sensitive[strings.ToLower(attribute.Name)] = true
			}
		}
	}
	for _, directive := range c.directives {
		for _, attribute := range directive.Attributes {
			if attribute.AliasFor != "" && sensitive[strings.ToLower(attribute.AliasFor)] {
				sensitive[strings.ToLower(attribute.Name)] = true
			}
		}
	}
	return sensitive
}

// Markdown returns concise documentation for hover cards.
func Markdown(directive Directive) string {
	var b strings.Builder
	b.WriteString("`//")
	b.WriteString(directive.Name)
	b.WriteString("`\n\n")
	b.WriteString(directive.Description)
	if len(directive.Attributes) == 0 {
		return b.String()
	}
	b.WriteString("\n\nAttributes:\n")
	for _, attr := range directive.Attributes {
		b.WriteString("- `")
		b.WriteString(attr.Name)
		b.WriteString("`")
		if attr.Required {
			b.WriteString(" required")
		}
		if attr.AliasFor != "" {
			b.WriteString(" alias for `")
			b.WriteString(attr.AliasFor)
			b.WriteString("`")
		}
		if attr.Description != "" {
			b.WriteString(": ")
			b.WriteString(attr.Description)
		}
		b.WriteString("\n")
	}
	if directive.AllowPlatform {
		b.WriteString("- `platform.<dialect>.<key>`: dialect-specific override attributes.\n")
	}
	return strings.TrimSpace(b.String())
}

func (c Catalog) directivesByDescendingLength() []Directive {
	out := c.Directives()
	sort.SliceStable(out, func(i, j int) bool {
		return len(out[i].Name) > len(out[j].Name)
	})
	return out
}

const (
	valueString  = "string"
	valueBoolean = "boolean"
	valueList    = "comma-list"
	valueSQL     = "sql"
)

var directives = []Directive{
	{
		Name:          "ptah:schema:field",
		Description:   "Maps a Go struct field to a database column.",
		Scopes:        []Scope{ScopeField},
		AllowPlatform: true,
		Attributes: []Attribute{
			attr("name", "Column name.", valueString, false, false),
			attr("api_name", "Name this column carries in an exported API schema, when that differs from the column name.", valueString, false, false),
			attr("openapi_name", "Name this column carries in the OpenAPI export only, overriding api_name there.", valueString, false, false),
			attr("graphql_name", "Name this column carries in the GraphQL export only, overriding api_name there.", valueString, false, false),
			attr("proto_name", "Name this column carries in the Protobuf export only, overriding api_name there. It is the wire identity, so changing it retires a field number.", valueString, false, false),
			attr("api_type", "Type the API export projects this column as, named in Ptah's own type vocabulary.", valueString, false, false),
			attr("api_expose", "Whether this column reaches an exported API contract: none, read, write or read-write. It declares a contract shape and is not access control.", valueString, false, false),
			attr("type", "Database column type.", valueString, false, false),
			attr("not_null", "Marks the column NOT NULL.", valueBoolean, false, true),
			attr("primary", "Marks the column as part of the primary key.", valueBoolean, false, true),
			attr("auto_increment", "Marks the column as auto-incrementing.", valueBoolean, false, true),
			attr("identity_generation", "SQL identity generation mode.", valueString, false, false),
			attr("identity_start", "SQL identity start value.", valueString, false, false),
			attr("identity_increment", "SQL identity increment value.", valueString, false, false),
			attr("identity_options", "Raw SQL identity options.", valueSQL, false, false),
			attr("unique", "Adds a single-column unique constraint.", valueBoolean, false, true),
			attr("unique_expr", "Uniqueness over an expression. Not implemented: rendering refuses a column that declares it.", valueSQL, false, false),
			attr("generated", "Generated column expression.", valueSQL, false, false),
			attr("collate", "Column collation.", valueString, false, false),
			attr("generated_kind", "Generated column kind: STORED or VIRTUAL, on SQL Server also PERSISTED, and on ClickHouse MATERIALIZED, ALIAS or EPHEMERAL.", valueString, false, false),
			attr("stored", "Shortcut controlling generated column storage.", valueBoolean, false, true),
			attr("default", "Literal column default. Choose either default or default_expr.", valueString, false, false),
			attr("default_expr", "SQL default expression.", valueSQL, false, false),
			attr("foreign", "Foreign key reference in table(column) form.", valueString, false, false),
			attr("foreign_key_name", "Explicit constraint name for foreign.", valueString, false, false),
			attr("on_delete", "ON DELETE action for foreign.", valueString, false, false),
			attr("on_update", "ON UPDATE action for foreign.", valueString, false, false),
			attr("enum", "Comma-separated values for ENUM or the full list of a declared enum in declaration order.", valueList, false, false),
			attr("check", "Column CHECK expression.", valueSQL, false, false),
			attr("check_name", "Explicit name for check.", valueString, false, false),
			attr("comment", "Column comment.", valueString, false, false),
		},
	},
	{
		Name:          "ptah:embedded",
		Description:   "Controls how an embedded Go field contributes schema objects.",
		Scopes:        []Scope{ScopeField},
		AllowPlatform: true,
		Attributes: []Attribute{
			attr("mode", "Embedding mode. Accepts inline, json, relation, or skip. Defaults to inline.", valueString, false, false),
			attr("prefix", "Column prefix for inline embedded fields.", valueString, false, false),
			attr("name", "Column name for json embedding.", valueString, false, false),
			attr("type", "Column type for json embedding.", valueString, false, false),
			attr("nullable", "Marks generated embedded columns nullable.", valueBoolean, false, true),
			attr("field", "Generated relation field name.", valueString, false, false),
			attr("ref", "Relation target in table(column) form.", valueString, false, false),
			attr("on_delete", "Generated foreign key ON DELETE action.", valueString, false, false),
			attr("on_update", "Generated foreign key ON UPDATE action.", valueString, false, false),
			attr("comment", "Generated column comment.", valueString, false, false),
		},
	},
	{
		Name:          "ptah:schema:index",
		Description:   "Declares an index for a table.",
		Scopes:        []Scope{ScopeStruct, ScopeField},
		AllowPlatform: true,
		Attributes: []Attribute{
			attr("name", "Index name.", valueString, false, false),
			attr("fields", "Comma-separated Go field or column names.", valueList, false, false),
			alias("columns", "fields", "Legacy synonym for fields.", valueList, false),
			attr(
				"include",
				"Comma-separated INCLUDE columns for covering indexes (PostgreSQL: default/BTREE/GIST, plus SPGIST on 14+; "+
					"YugabyteDB: default/LSM, with BTREE as the default-LSM alias; Spanner PostgreSQL dialect: default only; "+
					"SQL Server: default/BTREE, rendered nonclustered; YDB: COVER on a global index).",
				valueList,
				false,
				false,
			),
			attr("unique", "Creates a unique index.", valueBoolean, false, true),
			attr("comment", "Index comment.", valueString, false, false),
			attr("type", "Index type or method.", valueString, false, false),
			attr("condition", "Partial index condition.", valueSQL, false, false),
			alias("where", "condition", "Atlas-style partial index condition alias.", valueSQL, false),
			attr("ops", "PostgreSQL operator class.", valueString, false, false),
			attr("table", "Explicit target table.", valueString, false, false),
			attr("nulls_distinct", "Controls NULLS DISTINCT behavior where supported.", valueBoolean, false, true),
			attr("invisible", "Hides the index from the optimizer: INVISIBLE on MySQL, IGNORED on MariaDB, NOT VISIBLE on CockroachDB.",
				valueBoolean, false, true),
		},
	},
	{
		Name:          "ptah:schema:table",
		Description:   "Maps a Go struct to a database table.",
		Scopes:        []Scope{ScopeStruct},
		AllowPlatform: true,
		Attributes: []Attribute{
			attr("name", "Table name.", valueString, true, false),
			attr("api_name", "Name this table carries in an exported API schema, when that differs from the table name.", valueString, false, false),
			attr("openapi_name", "Name this table carries in the OpenAPI export only, overriding api_name there.", valueString, false, false),
			attr("graphql_name", "Name this table carries in the GraphQL export only, overriding api_name there.", valueString, false, false),
			attr("proto_name", "Name this table carries in the Protobuf export only, overriding api_name there. It is the message identity, so changing it retires the old message.", valueString, false, false),
			attr("schema", "Database schema name.", valueString, false, false),
			attr("engine", "MySQL/MariaDB table engine shortcut.", valueString, false, false),
			attr("collate", "MySQL/MariaDB table default collation.", valueString, false, false),
			attr("comment", "Table comment.", valueString, false, false),
			attr("primary_key_comment", "MySQL-family index comment for a table-level primary_key.", valueString, false, false),
			attr("primary_key", "Comma-separated primary key columns.", valueList, false, false),
			attr("primary_key_without_overlaps", "Applies WITHOUT OVERLAPS to the last primary key column, a range or multirange (PostgreSQL 18+).", valueBoolean, false, true),
			attr("checks", "Comma-separated table-level check expressions. Commas in parentheses or quoted text stay in the expression.", valueList, false, false),
			attr("depends_on", "Comma-separated tables this table must be created after.", valueList, false, false),
			attr("custom", "Raw custom CREATE TABLE SQL.", valueSQL, false, false),
		},
	},
	{
		Name:        "ptah:schema:schema",
		Description: "Declares a database schema or namespace.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Schema name.", valueString, true, false),
			attr("comment", "Schema comment.", valueString, false, false),
		},
	},
	{
		Name:        "ptah:schema:constraint",
		Description: "Declares a table constraint.",
		Scopes:      []Scope{ScopeStruct, ScopeField},
		Attributes: []Attribute{
			attr("name", "Constraint name.", valueString, false, false),
			attr("type", "Constraint type: CHECK, UNIQUE, PRIMARY KEY, or FOREIGN KEY.", valueString, false, false),
			attr("table", "Explicit target table.", valueString, false, false),
			attr("using", "Primary-key index method.", valueString, false, false),
			attr("check", "Expression for a CHECK constraint.", valueSQL, false, false),
			attr("columns", "Comma-separated local columns.", valueList, false, false),
			attr("include", "Comma-separated PostgreSQL INCLUDE columns for covering UNIQUE constraints.", valueList, false, false),
			attr("nulls_distinct", "Controls NULLS DISTINCT behavior where supported.", valueBoolean, false, true),
			attr("without_overlaps", "Applies WITHOUT OVERLAPS to the last column of a PRIMARY KEY or UNIQUE constraint, a range or multirange (PostgreSQL 18+).", valueBoolean, false, true),
			attr("period", "Applies PERIOD to the last referencing and the last referenced column of a FOREIGN KEY constraint (PostgreSQL 18+).", valueBoolean, false, true),
			attr("foreign_table", "Referenced table for FOREIGN KEY constraints.", valueString, false, false),
			attr("foreign_column", "Single referenced column for FOREIGN KEY constraints.", valueString, false, false),
			attr("foreign_columns", "Comma-separated referenced columns for composite FOREIGN KEY constraints.", valueList, false, false),
			attr("on_delete", "Foreign key ON DELETE action.", valueString, false, false),
			attr("on_update", "Foreign key ON UPDATE action.", valueString, false, false),
			attr("comment", "Constraint comment.", valueString, false, false),
		},
	},
	{
		Name:        "ptah:schema:enum",
		Description: "Declares a reusable enum type.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Enum type name.", valueString, true, false),
			attr("values", "Comma-separated enum values.", valueList, true, false),
			attr("comment", "Enum type comment.", valueString, false, false),
		},
	},
	{
		Name:        "ptah:schema:extension",
		Description: "Declares a PostgreSQL extension.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Extension name.", valueString, false, false),
			attr("schema", "PostgreSQL installation schema.", valueString, false, false),
			attr("if_not_exists", "Adds IF NOT EXISTS where supported.", valueBoolean, false, true),
			attr("version", "Extension version.", valueString, false, false),
			attr("comment", "Extension comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name: "ptah:schema:notdescribed",
		Description: "Declares that this description does not describe an object family, " +
			"or one named object in it, so its absence is not a removal.",
		Scopes: []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("kind", "Object family, such as extension, schema, role or sequence.", valueString, true, false),
			attr("name", "One object of that family. Omitted, the whole family is declined.", valueString, false, false),
			attr("reason", "Why the object is undescribed, using a coverage reason token.", valueString, false, false),
			attr("provenance", "How the limit was learned. Omitted, the source declares it; an empty value preserves unknown provenance.", valueString, false, false),
		},
	},
	{
		Name:        "ptah:schema:function",
		Description: "Declares a database function.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Function name.", valueString, false, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("params", "Function parameter list.", valueString, false, false),
			attr("returns", "Return type.", valueString, false, false),
			attr("language", "Function language. Omitted means the target's own: plpgsql on PostgreSQL, SQL on MySQL, MariaDB and SQL Server, PL/SQL on Oracle.", valueString, false, false),
			attr("security", "Security mode: DEFINER or INVOKER. Omitted means the target's own: INVOKER on PostgreSQL and SQL Server, DEFINER on MySQL, MariaDB and Oracle.", valueString, false, false),
			attr("volatility", "Volatility class.", valueString, false, false),
			attr("data_access", "SQL data access on MySQL and MariaDB: NO SQL, CONTAINS SQL, READS SQL DATA or MODIFIES SQL DATA; on a function, only when IMMUTABLE. Omitted means the one the volatility implies.", valueString, false, false),
			attr("sql_mode", "The sql_mode the function runs with on MySQL and MariaDB, which create it under that mode. "+
				"Omitted leaves the mode the server holds; an empty value is the mode that names no mode.", valueString, false, false),
			attr("settings", "Routine configuration settings, `name=value`, separated by `;`; pin `search_path` on a DEFINER routine.", valueString, false, false),
			attr("body", "Function body SQL.", valueSQL, false, false),
			attr("comment", "Function comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:procedure",
		Description: "Declares a stored procedure: a routine that returns nothing and is invoked with CALL.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Procedure name.", valueString, false, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("params", "Procedure parameter list.", valueString, false, false),
			attr("language", "Procedure language. Omitted means the target's own: plpgsql on PostgreSQL, SQL on MySQL, MariaDB and SQL Server, PL/SQL on Oracle.", valueString, false, false),
			attr("security", "Security mode: DEFINER or INVOKER. Omitted means the target's own: INVOKER on PostgreSQL and SQL Server, DEFINER on MySQL, MariaDB and Oracle.", valueString, false, false),
			attr("volatility", "Volatility class.", valueString, false, false),
			attr("data_access", "SQL data access on MySQL and MariaDB: NO SQL, CONTAINS SQL, READS SQL DATA or MODIFIES SQL DATA. Omitted means the one the volatility implies.", valueString, false, false),
			attr("sql_mode", "The sql_mode the procedure runs with on MySQL and MariaDB, which create it under that mode. "+
				"Omitted leaves the mode the server holds; an empty value is the mode that names no mode.", valueString, false, false),
			attr("settings", "Routine configuration settings, `name=value`, separated by `;`; pin `search_path` on a DEFINER routine.", valueString, false, false),
			attr("body", "Procedure body SQL.", valueSQL, false, false),
			attr("comment", "Procedure comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:sequence",
		Description: "Declares a standalone PostgreSQL sequence.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Sequence name.", valueString, true, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("as", "Underlying integer type, such as bigint.", valueString, false, false),
			attr("start", "START WITH value.", valueString, false, false),
			attr("increment", "INCREMENT BY value; must be non-zero.", valueString, false, false),
			attr("minvalue", "MINVALUE bound.", valueString, false, false),
			attr("maxvalue", "MAXVALUE bound.", valueString, false, false),
			attr("cache", "CACHE size.", valueString, false, false),
			attr("cycle", "Enables CYCLE wrap-around.", valueBoolean, false, true),
			attr("owned_by", "Owning table.column association (OWNED BY).", valueString, false, false),
			attr("if_not_exists", "Adds IF NOT EXISTS where supported.", valueBoolean, false, true),
			attr("comment", "Sequence comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:domain",
		Description: "Declares a PostgreSQL domain type.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Domain name.", valueString, true, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("type", "Underlying base data type.", valueString, true, false),
			attr("collate", "Collation of the domain's values, as the catalog names it, such as C. A PostgreSQL-family domain only.", valueString, false, false),
			attr("not_null", "Marks the domain NOT NULL.", valueBoolean, false, true),
			attr("default", "Literal DEFAULT value.", valueString, false, false),
			attr("default_expr", "DEFAULT expression.", valueSQL, false, false),
			attr("check", "CHECK constraint expression (uses VALUE).", valueSQL, false, false),
			attr("check_name", "Name of the CHECK constraint. Needs `check`. Omitted, or `<domain>_check`, leaves the name to PostgreSQL. A PostgreSQL-family domain only.", valueString, false, false),
			attr("checks", "Comma-separated name:(expression) list, for a domain with several CHECK constraints. A PostgreSQL-family domain only.", valueSQL, false, false),
			attr("comment", "Domain comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:composite",
		Description: "Declares a PostgreSQL composite type.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Composite type name.", valueString, true, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("fields", "Comma-separated name:type field list. A type may end in COLLATE and a collation.", valueString, true, false),
			attr("comment", "Composite type comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:view",
		Description: "Declares a database view.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "View name.", valueString, true, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("body", "View SELECT body.", valueSQL, true, false),
			attr("with_check", "The view's check option: `true` or `cascaded` for WITH CHECK OPTION, `local` for WITH LOCAL CHECK OPTION, `false` for none.", valueString, false, false),
			attr("security", "MySQL and MariaDB view SQL SECURITY mode: `DEFINER` or `INVOKER`. Empty states the server default, `DEFINER`, and a plan that would change a view held as `INVOKER` that way is refused.", valueString, false, false),
			attr("options", "Comma-separated PostgreSQL view options, `name=value`, such as `security_invoker=true`; a bare name is true. PostgreSQL family.", valueList, false, false),
			attr("owner", ownerAttributeDescription("view"), valueString, false, false),
			attr("depends_on", "Comma-separated objects this view must be created after.", valueList, false, false),
			attr("comment", "View comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:matview",
		Description: "Declares a materialized view.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Materialized view name.", valueString, true, false),
			attr("schema", "Target schema/namespace.", valueString, false, false),
			attr("body", "Materialized view SELECT body.", valueSQL, true, false),
			attr("options", "Comma-separated PostgreSQL storage parameters, `name=value`, such as `fillfactor=70`. PostgreSQL family.", valueList, false, false),
			attr("owner", ownerAttributeDescription("materialized view"), valueString, false, false),
			attr("depends_on", "Comma-separated objects this view must be created after.", valueList, false, false),
			retiredAttr("refresh_strategy",
				"Retired: refused when the annotation is parsed, on every dialect.",
				matviewrefresh.Reason),
			attr("comment", "Materialized view comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:trigger",
		Description: "Declares a database trigger.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Trigger name.", valueString, true, false),
			attr("table", "Target relation.", valueString, true, false),
			attr("timing", "Trigger timing, such as BEFORE or AFTER.", valueString, true, false),
			attr("event", "Trigger event, such as INSERT or UPDATE.", valueString, true, false),
			attr("for", "Trigger granularity; defaults to ROW.", valueString, false, false),
			attr("when", "WHEN condition; the trigger fires only where it is true. PostgreSQL family and Oracle.", valueSQL, false, false),
			attr("old_table", "Transition table holding the rows before the change "+
				"(REFERENCING OLD TABLE). PostgreSQL family.", valueString, false, false),
			attr("new_table", "Transition table holding the rows after the change "+
				"(REFERENCING NEW TABLE). PostgreSQL family.", valueString, false, false),
			attr("old_alias", "Name the body and the WHEN condition give the old row "+
				"(REFERENCING OLD AS name). Oracle.", valueString, false, false),
			attr("new_alias", "Name the body and the WHEN condition give the new row "+
				"(REFERENCING NEW AS name). Oracle.", valueString, false, false),
			attr("disabled", "Creates the trigger disabled, so that it does not fire. Oracle.", valueBoolean, false, true),
			attr("sql_mode", "The sql_mode the trigger runs with on MySQL and MariaDB, which create it under that mode. "+
				"Omitted leaves the mode the server holds; an empty value is the mode that names no mode.", valueString, false, false),
			attr("body", "Trigger body SQL. Required when execute_function is absent.", valueSQL, false, false),
			attr("execute_function", "Name of the function the trigger runs. PostgreSQL family.", valueString, false, false),
			attr("function_reference", "Name of the function that holds an inline body. PostgreSQL family.", valueString, false, false),
			attr("function_arguments", "JSON array of text arguments passed to the function. PostgreSQL family.", valueString, false, false),
			attr("follows", "Trigger that runs immediately before this trigger. MySQL and MariaDB.", valueString, false, false),
			attr("comment", "Trigger comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:rls:policy",
		Description: "Declares a row-level security policy.",
		Scopes:      []Scope{ScopeFile, ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Policy name.", valueString, false, false),
			attr("table", "Target table.", valueString, false, false),
			attr("for", "Policy command, such as ALL or SELECT.", valueString, false, false),
			attr("to", "Comma-separated roles; omitted means PUBLIC on PostgreSQL.", valueList, false, false),
			attr("using", "USING expression.", valueSQL, false, false),
			attr("with_check", "WITH CHECK expression.", valueSQL, false, false),
			attr("as", "PERMISSIVE (the default) or RESTRICTIVE.", valueString, false, false),
			attr("comment", "Policy comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:rls:enable",
		Description: "Enables row-level security on a table.",
		Scopes:      []Scope{ScopeFile, ScopeStruct},
		Attributes: []Attribute{
			attr("table", "Target table.", valueString, false, false),
			attr("force", "Apply the table's policies to its owner too.", valueBoolean, false, true),
			attr("comment", "RLS enablement comment.", valueString, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:role",
		Description: "Declares a database role.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("name", "Role name.", valueString, false, false),
			attr("login", "Creates the role with LOGIN.", valueBoolean, false, true),
			sensitiveAttr("password", "Role password.", valueString, false, false),
			attr("superuser", "Creates the role as SUPERUSER.", valueBoolean, false, true),
			attr("createdb", "Allows database creation.", valueBoolean, false, true),
			alias("create_db", "createdb", "Alias for createdb.", valueBoolean, true),
			attr("createrole", "Allows role creation.", valueBoolean, false, true),
			alias("create_role", "createrole", "Alias for createrole.", valueBoolean, true),
			attr("inherit", "Controls role inheritance; defaults to true.", valueBoolean, false, true),
			attr("replication", "Allows replication.", valueBoolean, false, true),
			attr("comment", "Role comment.", valueString, false, false),
			attr("group", "Declares a group, which never logs in and has members. YDB only.",
				valueBoolean, false, true),
			attr("member_of", "Comma-separated groups the role is a member of. A group may carry membership options "+
				"in parentheses, such as readers(admin;inherit=false;set=true). A role that states the attribute, even "+
				"empty, loses a membership the server holds in another declared role and the list leaves out; a role "+
				"without it keeps every membership the server holds.", valueList, false, false),
			dialectsAttr(),
		},
	},
	{
		Name:        "ptah:schema:grant",
		Description: "Declares database grants.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: slices.Concat([]Attribute{
			attr("role", "Target role.", valueString, false, false),
			attr("privilege", "Privilege or comma-separated privileges.", valueList, false, false),
			alias("privileges", "privilege", "Alias for privilege.", valueList, false),
			attr("on_table", "Target table.", valueString, false, false),
			attr("on_schema", "Target schema.", valueString, false, false),
			attr("on_sequence", "Target sequence.", valueString, false, false),
			attr("on_database", "Targets the database itself: on MySQL and MariaDB the database the session "+
				"selects, as GRANT ... ON * names it. YDB, MySQL and MariaDB.", valueBoolean, false, true),
			attr("on_function", "Target function with its argument types, such as purge(uuid). PostgreSQL, MySQL and "+
				"MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in purge().",
				valueString, false, false),
			attr("on_procedure", "Target procedure with its argument types, such as archive(uuid). PostgreSQL, MySQL and "+
				"MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in archive().",
				valueString, false, false),
		}, objectTargetAttributes(), []Attribute{
			attr("columns", "Comma-separated columns of on_table the privileges are limited to, such as "+
				"state,decided_at. PostgreSQL, MySQL, MariaDB and SQL Server.", valueList, false, false),
			attr("with_option", "Adds WITH GRANT OPTION where supported.", valueBoolean, false, true),
			alias("grant_option", "with_option", "Alias for with_option.", valueBoolean, true),
			attr("comment", "Grant comment.", valueString, false, false),
			dialectsAttr(),
		}),
	},
	{
		Name: "ptah:schema:revoke",
		Description: "Declares privileges a role does not hold, including ones it holds without a grant: " +
			"PUBLIC's EXECUTE on a new function, or what ALTER DEFAULT PRIVILEGES gave a role on a new table.",
		Scopes: []Scope{ScopeStruct},
		Attributes: slices.Concat([]Attribute{
			attr("role", "Role the privileges are taken from; PUBLIC names every role.", valueString, true, false),
			attr("privilege", "Privilege or comma-separated privileges.", valueList, false, false),
			alias("privileges", "privilege", "Alias for privilege.", valueList, false),
			attr("on_table", "Target table.", valueString, false, false),
			attr("on_schema", "Target schema.", valueString, false, false),
			attr("on_sequence", "Target sequence.", valueString, false, false),
			attr("on_database", "Targets the database itself: on MySQL and MariaDB the database the session "+
				"selects, as GRANT ... ON * names it. YDB, MySQL and MariaDB.", valueBoolean, false, true),
			attr("on_function", "Target function with its argument types, such as purge(uuid). PostgreSQL, MySQL and "+
				"MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in purge().",
				valueString, false, false),
			attr("on_procedure", "Target procedure with its argument types, such as archive(uuid). PostgreSQL, MySQL and "+
				"MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in archive().",
				valueString, false, false),
		}, objectTargetAttributes(), []Attribute{
			attr("columns", "Comma-separated columns of on_table the privileges are limited to, such as "+
				"state,decided_at. PostgreSQL, MySQL, MariaDB and SQL Server.", valueList, false, false),
			attr("comment", "Comment.", valueString, false, false),
			dialectsAttr(),
		}),
	},
	{
		Name:        "ptah:schema:data",
		Description: "Declares external reference/seed row data for a table.",
		Scopes:      []Scope{ScopeStruct},
		Attributes: []Attribute{
			attr("table", "Target table the rows belong to.", valueString, true, false),
			attr("schema", "Database schema the table belongs to.", valueString, false, false),
			attr("key", "Comma-separated key column(s) forming each row's identity.", valueList, true, false),
			attr("file", "Path to the YAML row-data file, relative to the Go source file.", valueString, true, false),
		},
	},
}

// dialectsAttr is the `dialects=` scope every directive declaring a standalone
// schema object accepts.
//
// It is one constructor rather than thirteen literals because the spelling, the
// value kind and the description are the contract: a directive that described
// the same attribute differently would document a second, imaginary feature,
// and the JSON Schema generated from this table would disagree with itself.
//
// Directives that describe TABLE STRUCTURE -- table, field, index, constraint,
// embedded, enum, schema -- deliberately do not take it. Omitting a column or
// the table that holds it raises a question a scope cannot answer on its own:
// what happens to the objects that reference what left. Those are their own
// design decision, not a line in this table.
func dialectsAttr() Attribute {
	return attr(
		dialectscope.Attribute,
		"Comma-separated target dialects this object belongs to. Omitted means "+
			"every dialect; a target the scope excludes leaves the object out of "+
			"its desired state entirely, so nothing compares or plans it there.",
		valueList,
		false,
		false,
	)
}

// objectTargetAttributes are the attributes a grant and a revoke name a
// target by when no other attribute names its kind, one per kind
// [schemamodel.GrantObjectKinds] lists, so the parser and this table accept
// the same set. A resource pool belongs to the database and is named by its
// name alone; every other kind is named as a table is.
func objectTargetAttributes() []Attribute {
	kinds := schemamodel.GrantObjectKinds()
	attributes := make([]Attribute, 0, len(kinds))
	for _, kind := range kinds {
		description := fmt.Sprintf("Target %s, its name qualified by its directory as on_table names a table, "+
			"such as app.events. YDB only.", strings.ToLower(kind.Kind))
		if kind.Kind == schemamodel.GrantObjectResourcePool {
			description = "Target resource pool, named by its name alone, such as batch: a pool belongs to the " +
				"database, not to a directory. YDB only."
		}
		attributes = append(attributes, attr(kind.Attribute, description, valueString, false, false))
	}
	return attributes
}

func attr(name, description, value string, required, boolean bool) Attribute {
	return Attribute{
		Name:        name,
		Description: description,
		Value:       value,
		Required:    required,
		Boolean:     boolean,
	}
}

// retiredAttr is attr for an attribute Ptah recognizes and refuses.
//
// It keeps AllowsAttribute answering true, which is what routes a bareword
// spelling into the key/value map and therefore into the refusal, and it
// carries the reason so every surface can quote one wording.
func retiredAttr(name, description, reason string) Attribute {
	a := attr(name, description, valueString, false, false)
	a.Retired = reason
	return a
}

// RetiredAttribute reports the reason a recognized attribute is refused, and
// whether it is retired at all.
func (c Catalog) RetiredAttribute(directive, key string) (string, bool) {
	spec, ok := c.Lookup(directive)
	if !ok {
		return "", false
	}
	for _, attribute := range spec.Attributes {
		if attribute.Name == key && attribute.Retired != "" {
			return attribute.Retired, true
		}
	}
	return "", false
}

// sensitiveAttr is attr for an attribute carrying a credential.
func sensitiveAttr(name, description, value string, required, boolean bool) Attribute {
	a := attr(name, description, value, required, boolean)
	a.Sensitive = true
	return a
}

func alias(name, aliasFor, description, value string, boolean bool) Attribute {
	a := attr(name, description, value, false, boolean)
	a.AliasFor = aliasFor
	return a
}

// ownerAttributeDescription is the description of the owner attribute of a
// directive declaring an object of kind.
func ownerAttributeDescription(kind string) string {
	return "Role that owns the " + kind + ", as the server stores its name. A plan gives the " + kind +
		" to it; omitted, the owner is unmanaged and no plan changes it. Declaring it does not declare the role. PostgreSQL."
}
