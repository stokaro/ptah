// Package synonym owns synonyms: schema-qualified aliases that SQL Server and
// Oracle resolve to another object. It holds the desired and observed models
// with their codecs, the change and the operation, every stage's service and
// the render handlers, which engine/builtin registers on the two targets that
// have the object. No other target knows what a synonym is.
//
// Ptah manages the alias and never its target. The target may be in another
// schema, another database or behind a linked server, and neither engine
// requires it to exist when the alias is created.
package synonym

import (
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

// Owner is the provider identity the bundled runtime registers this owner
// under.
const Owner = "ptah.run/synonym"

// Kind identifies one synonym.
const Kind schemaext.Kind = "ptah.run/synonym/synonym"

// Synonym is one alias and the object it stands for.
type Synonym struct {
	// Schema is the schema the alias lives in; empty means the connection's
	// default schema.
	Schema string `json:"schema,omitempty"`
	// Name is the alias. On Oracle a name that no unquoted spelling reaches
	// is held in its double quotes, as the names of tables and views are.
	Name string `json:"name"`
	// Target is the object the alias stands for, as one to four dot-separated
	// parts: server, database, schema and object, with the leading parts
	// optional. A part may be quoted in brackets, double quotes or backticks,
	// and a middle part may be empty, as in `srv..dbo.orders`. On Oracle
	// double quotes are part of what a name means, as in Name: `"orders"` is
	// the object stored as orders, and orders is the one stored as ORDERS.
	Target string `json:"target"`
}

// DesiredSynonym is a synonym a declaration asks for.
type DesiredSynonym struct {
	Synonym
	// Comment documents the declaration; a script writes it above the
	// statement and the server keeps nothing of it.
	Comment string `json:"comment,omitempty"`
	// StructName is the Go struct that declared the synonym, empty for another
	// source.
	StructName string `json:"struct_name,omitempty"`
}

// ObservedSynonym is a synonym a read found. Its Target is in the spelling a
// declaration uses, see [DeclaredTarget].
type ObservedSynonym struct {
	Synonym
}

// Kind returns the owned identity.
func (*DesiredSynonym) Kind() schemaext.Kind { return Kind }

// Kind returns the owned identity.
func (*ObservedSynonym) Kind() schemaext.Kind { return Kind }

// HoldsSchemaName reports true: a synonym holds its name in the object
// namespace of its schema, beside the tables and views there
// ([schemaext.SchemaNameHolder]). Measured on SQL Server 2025, ADD
// CONSTRAINT of a CHECK named as a synonym of the schema fails with error
// 2714.
func (*DesiredSynonym) HoldsSchemaName() bool { return true }

// HoldsSchemaName reports true, as for [DesiredSynonym.HoldsSchemaName].
func (*ObservedSynonym) HoldsSchemaName() bool { return true }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredSynonym) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredSynonym)(nil)
	}
	clone := *v
	return &clone
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedSynonym) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedSynonym)(nil)
	}
	clone := *v
	return &clone
}

// Equal compares declarations field by field.
func (v *DesiredSynonym) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredSynonym)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal compares observations field by field.
func (v *ObservedSynonym) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedSynonym)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Desired captures an observation as a declaration of the same alias and
// target. A nil receiver remains nil.
func (v *ObservedSynonym) Desired() *DesiredSynonym {
	if v == nil {
		return nil
	}
	return &DesiredSynonym{Synonym: v.Synonym}
}

// Observed projects a declaration as the synonym its statement leaves.
func (v *DesiredSynonym) Observed() (*ObservedSynonym, error) {
	if err := ValidateDesired(v); err != nil {
		return nil, err
	}
	return &ObservedSynonym{Synonym: v.Synonym}, nil
}

// WithSchemaRenamed returns the identity and a copy of the declaration with the
// alias in the schema to where it is in from; see [schemaext.SchemaRenamer]. A
// target in from of the same database is in to as well, as the table a foreign
// key references is. A target that names a database or a server is an object of
// that one and stays.
func (v *DesiredSynonym) WithSchemaRenamed(subject objectidentity.ID, from, to string) (objectidentity.ID, schemaext.Value) {
	if v == nil {
		return subject, (*DesiredSynonym)(nil)
	}
	renamed := *v
	if renamed.Schema == from {
		renamed.Schema = to
	}
	if raw := splitQualified(v.Target); len(raw) == 2 && (unquote(strings.TrimSpace(raw[0])) == from || strings.TrimSpace(raw[0]) == from) {
		// The object stays as written: on Oracle its quotes say which object
		// it is.
		renamed.Target = DeclaredTarget([4]string{3: to}) + "." + strings.TrimSpace(raw[1])
	}
	return renamed.Ref(), &renamed
}

// QualifiedName is schema.name, or the name alone without a schema.
func (s Synonym) QualifiedName() string {
	if strings.TrimSpace(s.Schema) == "" {
		return s.Name
	}
	return s.Schema + "." + s.Name
}

// Ref is the identity of the alias as written: its schema and its name, every
// byte kept. A source and a read record a synonym under it, so two names a
// target may keep apart are two objects there: under a case-sensitive SQL
// Server collation [B].syn and [b].syn are two synonyms. Whether two such
// names are one alias is the target's question, which [Synonym.RefWith]
// answers under its identifier rules. The target is not part of the identity,
// so a changed target is a change of one synonym rather than a drop and an add
// of two.
func (s Synonym) Ref() objectidentity.ID {
	return objectidentity.ID{Kind: objectidentity.Kind(Kind), Schema: part(s.Schema), Name: part(s.Name)}
}

// RefWith is the identity of the alias under semantics, the identifier rules
// of a connection: the schema and the name compared as the target compares a
// table name, and an alias written without a schema in the connection's
// default schema. On SQL Server those rules are the database collation the
// connection resolved, so [B] and [b] are one schema under a case-insensitive
// collation and two under a case-sensitive one. SQL Server compares a name
// without its trailing spaces, so [b ] is [b] under every collation, and a
// leading space is part of the name, so [ b] is another schema. On Oracle a
// quoted name that is not in upper case keeps its case. A comparison and a
// plan key a synonym by it.
func (s Synonym) RefWith(semantics identifier.Semantics) objectidentity.ID {
	schema := significant(semantics, s.Schema)
	ref := objectidentity.NewBuilder(semantics).TablePartsVerbatim(schema, significant(semantics, s.Name))
	ref.Kind = objectidentity.Kind(Kind)
	if schema != "" {
		ref.Schema.Source = s.Schema
	}
	ref.Name.Source = s.Name
	return ref
}

// significant is value as semantics compares it: without the trailing spaces
// of a target that ignores them.
func significant(semantics identifier.Semantics, value string) string {
	if semantics.TrailingSpacesIgnored {
		return strings.TrimRight(value, " ")
	}
	return value
}

// IdentifierNames is the schema, the name and the parts of the target, which a
// comparison asks the server to compare under its collation. A name with
// trailing spaces is asked about without them too, since a target that ignores
// them keys the name without them.
func (s Synonym) IdentifierNames() []string {
	var names []string
	target := TargetParts(s.Target)
	for _, name := range append([]string{s.Schema, s.Name}, target[:]...) {
		if strings.TrimSpace(name) == "" {
			continue
		}
		names = append(names, name)
		if trimmed := strings.TrimRight(name, " "); trimmed != name {
			names = append(names, trimmed)
		}
	}
	return names
}

// IdentifierNames is [Synonym.IdentifierNames] of the declared synonym.
func (v *DesiredSynonym) IdentifierNames() []string { return v.Synonym.IdentifierNames() }

// IdentifierNames is [Synonym.IdentifierNames] of the observed synonym.
func (v *ObservedSynonym) IdentifierNames() []string { return v.Synonym.IdentifierNames() }

// SameTarget reports whether two targets name the same object under a
// connection's identifier rules: the same parts in the same positions,
// compared without their quoting and as the target compares a table name, with
// an absent schema part read as the default schema when the target names no
// database or server. Under a case-insensitive collation `dbo.Orders` and
// `dbo.orders` are one target, and under a case-sensitive one two. SQL
// Server records a target with its own bracket quoting, so a declared
// `dbo.orders` and a stored `[dbo].[orders]` are one target, and Oracle records
// the owner a declaration may leave out, so a declared `orders` and a stored
// `APP.ORDERS` are one target for a connection whose default schema is APP.
func SameTarget(semantics identifier.Semantics, a, b string) bool {
	return targetKey(semantics, a) == targetKey(semantics, b)
}

func targetKey(semantics identifier.Semantics, target string) [4]string {
	parts := TargetParts(target)
	if semantics.UnquotedFold != "" {
		parts = TargetPartsFor(platform.Oracle, target)
	}
	if parts[0] == "" && parts[1] == "" && parts[2] == "" {
		parts[2] = semantics.DefaultSchema
	}
	for i, part := range parts {
		parts[i] = semantics.TableIdentityKey(significant(semantics, part))
	}
	return parts
}

// TargetParts splits a target into its server, database, schema and object
// parts, counted from the right: the last part is always the object. A
// missing leading part is empty, and so is an empty middle part, which is how
// `srv..dbo.orders` names a linked server and no database. Each part loses one
// level of bracket, double-quote or backtick quoting.
func TargetParts(target string) [4]string {
	parts := splitQualified(target)
	var result [4]string
	for i := range 4 {
		index := len(parts) - 1 - i
		if index < 0 {
			break
		}
		result[3-i] = unquote(strings.TrimSpace(parts[index]))
	}
	return result
}

// TargetPartsFor is [TargetParts] for a synonym of dialect. On Oracle a
// double-quoted part names another object than the bare part does, so one that
// no unquoted spelling reaches keeps its quotes, as [Synonym.Name] does. Every
// other target compares a quoted and a bare part as one name.
func TargetPartsFor(dialect, target string) [4]string {
	parts := TargetParts(target)
	if platform.NormalizeDialect(dialect) != platform.Oracle {
		return parts
	}
	raw := splitQualified(target)
	for i := range min(len(raw), len(parts)) {
		if written := strings.TrimSpace(raw[len(raw)-1-i]); strings.HasPrefix(written, `"`) {
			parts[3-i] = sqlident.CatalogName(platform.Oracle, parts[3-i])
		}
	}
	return parts
}

// DeclaredTargetFor is [DeclaredTarget] for a synonym of dialect, so that
// [TargetPartsFor] gives the same parts back. On Oracle a part that keeps its
// quotes is written as it is, and one [needsQuotes] reports is written in
// double quotes, which are Oracle's own.
func DeclaredTargetFor(dialect string, parts [4]string) string {
	if platform.NormalizeDialect(dialect) != platform.Oracle {
		return DeclaredTarget(parts)
	}
	return declaredTarget(parts, func(value string) string {
		if value != sqlident.UnquoteDoubleQuoted(value) || !needsQuotes(value) {
			return value
		}
		return sqlident.Quote(platform.Oracle, value)
	})
}

// quotingCharacters are the characters a target part cannot hold unquoted: the
// dot between parts, and the characters that quote one.
const quotingCharacters = ".[]\"`"

// needsQuotes reports whether a target part reads back as another name when it
// is written bare: it holds one of [quotingCharacters], or a space at its start
// or its end, which [TargetParts] takes off a bare part. Oracle keeps `" ORDERS"`
// and `ORDERS` apart, and SQL Server `[ orders]` and `[orders]`.
func needsQuotes(value string) bool {
	return strings.ContainsAny(value, quotingCharacters) || strings.TrimSpace(value) != value
}

// DeclaredTarget writes target parts as a declaration spells them: the parts
// from the first one present to the object, joined by dots, with an empty
// middle part kept empty. A part holding a dot, a bracket, a quote, or a space
// at either end is bracket-quoted, so that splitting the result gives the same
// parts back.
func DeclaredTarget(parts [4]string) string {
	return declaredTarget(parts, func(value string) string {
		if needsQuotes(value) {
			return "[" + strings.ReplaceAll(value, "]", "]]") + "]"
		}
		return value
	})
}

func declaredTarget(parts [4]string, write func(string) string) string {
	first := 0
	for first < 3 && parts[first] == "" {
		first++
	}
	written := make([]string, 0, 4-first)
	for _, value := range parts[first:] {
		written = append(written, write(value))
	}
	return strings.Join(written, ".")
}

// splitQualified splits a name on the dots outside a bracket, double-quote or
// backtick quoted part. Each part is a slice of the input, quotes included.
func splitQualified(name string) []string {
	parts, _ := targetPartsAndLink(name)
	return parts
}
func targetPartsAndLink(name string) ([]string, bool) {
	link := false
	var parts []string
	start := 0
	var closing byte
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case closing != 0 && c == closing && i+1 < len(name) && name[i+1] == closing:
			i++
		case closing != 0 && c == closing:
			closing = 0
		case closing != 0:
		case c == '[':
			closing = ']'
		case c == '"' || c == '`':
			closing = c
		case c == '@':
			link = true
		case c == '.':
			parts = append(parts, name[start:i])
			start = i + 1
		}
	}
	return append(parts, name[start:]), link
}

// unquote removes one level of quoting from a part and undoubles the closing
// quote inside it. A part that is not quoted is returned as it is.
func unquote(part string) string {
	if len(part) < 2 {
		return part
	}
	for _, pair := range [][2]byte{{'[', ']'}, {'"', '"'}, {'`', '`'}} {
		if part[0] == pair[0] && part[len(part)-1] == pair[1] {
			closing := string(pair[1])
			return strings.ReplaceAll(part[1:len(part)-1], closing+closing, closing)
		}
	}
	return part
}

func part(value string) objectidentity.Part {
	if strings.TrimSpace(value) == "" {
		return objectidentity.Part{}
	}
	return objectidentity.Part{Source: value, Normalized: value}
}

// loose is a name without its case and its trailing spaces. Every target that
// has synonyms keeps two names apart that differ in more than that, so two
// synonyms whose loose names differ are never one. It orders synonyms and
// checks that the two operands of a change can be one alias; it keys nothing,
// since under a case-sensitive collation [B] and [b] are two schemas.
func loose(value string) string { return strings.ToLower(strings.TrimRight(value, " ")) }

// Targets returns the targets that have synonyms, in a new slice.
func Targets() []string { return []string{platform.SQLServer, platform.Oracle} }

// The same declaration can reach either engine. Only SQL Server accepts
// additional database and server qualifiers. An Oracle link is outside
// this model, while a quoted at sign is part of the name.
func validateTarget(dialect string, s Synonym) error {
	if platform.NormalizeDialect(dialect) != platform.Oracle {
		return nil
	}
	parts, link := targetPartsAndLink(s.Target)
	if len(parts) > 2 {
		return fmt.Errorf("%w: Oracle synonym %q needs a target of one or two parts, got %q", schemaext.ErrInvalidValue, s.QualifiedName(), s.Target)
	}
	if link {
		return fmt.Errorf("%w: Oracle synonym %q targets a database link in %q", schemaext.ErrInvalidValue, s.QualifiedName(), s.Target)
	}
	return nil
}

// supported reports whether target is one of [Targets].
func supported(target string) bool {
	switch platform.NormalizeDialect(target) {
	case platform.SQLServer, platform.Oracle:
		return true
	default:
		return false
	}
}

// DesiredObject records one declared synonym.
func DesiredObject(synonym DesiredSynonym) schemaext.Object {
	return schemaext.Object{Ref: synonym.Ref(), Value: synonym.Clone()}
}

// DeclaredObject records one synonym a source declares, bound to the targets
// that have synonyms, so a schema rendered or planned for another target
// leaves it out rather than refusing it.
func DeclaredObject(synonym DesiredSynonym) schemaext.Object {
	object := DesiredObject(synonym)
	object.Targets = Targets()
	return object
}

// ObservedObject records one synonym a read found.
func ObservedObject(synonym ObservedSynonym) schemaext.Object {
	return schemaext.Object{Ref: synonym.Ref(), Value: synonym.Clone()}
}

// ValidateDesired refuses a declaration no target can hold; see [Validate].
// Nil is invalid.
func ValidateDesired(v *DesiredSynonym) error {
	if v == nil {
		return invalid(schemaext.Desired, fmt.Errorf("%w: nil synonym declaration", schemaext.ErrInvalidValue))
	}
	if err := schemaext.ValidText("synonym comment", v.Comment); err != nil {
		return invalid(schemaext.Desired, err)
	}
	return invalid(schemaext.Desired, Validate(v.Synonym))
}

// ValidateObserved refuses an observation no target can report; see
// [Validate]. Nil is invalid.
func ValidateObserved(v *ObservedSynonym) error {
	if v == nil {
		return invalid(schemaext.Observed, fmt.Errorf("%w: nil synonym observation", schemaext.ErrInvalidValue))
	}
	return invalid(schemaext.Observed, Validate(v.Synonym))
}

// Validate refuses a synonym without a name or a target, a target of more
// than four parts or without its object part, and text that is not valid
// UTF-8 or holds a NUL. Errors wrap schemaext.ErrInvalidValue.
func Validate(s Synonym) error {
	for _, text := range []struct{ field, value string }{
		{"synonym schema", s.Schema}, {"synonym name", s.Name}, {"synonym target", s.Target},
	} {
		if err := schemaext.ValidText(text.field, text.value); err != nil {
			return err
		}
	}
	switch {
	case strings.TrimSpace(s.Name) == "":
		return fmt.Errorf("%w: a synonym needs a name", schemaext.ErrInvalidValue)
	case strings.TrimSpace(s.Target) == "":
		return fmt.Errorf("%w: synonym %q needs a target", schemaext.ErrInvalidValue, s.QualifiedName())
	case len(splitQualified(s.Target)) > 4:
		return fmt.Errorf("%w: synonym %q target %q has more than four parts", schemaext.ErrInvalidValue, s.QualifiedName(), s.Target)
	case TargetParts(s.Target)[3] == "":
		return fmt.Errorf("%w: synonym %q target %q names no object", schemaext.ErrInvalidValue, s.QualifiedName(), s.Target)
	}
	return nil
}

// ValidateRef requires the identity [Synonym.Ref] gives a synonym.
func ValidateRef(ref objectidentity.ID) error {
	if !ref.Database.Empty() || !ref.Namespace.IsZero() || ref.Kind != objectidentity.Kind(Kind) || ref.Name.Normalized == "" || !ref.Parent.Empty() || !ref.Signature.IsZero() {
		return fmt.Errorf("%w: invalid synonym identity %v", schemaext.ErrInvalidValue, ref)
	}
	return nil
}

func invalid(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: Kind, Representation: representation, Message: err.Error()}
}
