// Package objectidentity is the one identity and reference model schema
// comparison, dependency analysis, planning, diagnostics and rendering share.
//
// # Why it exists
//
// Every object family had grown its own key, and four defects came from the
// same root: a key that was not injective for the domain it modeled.
//
//   - stokaro/ptah#1283 keyed grants by a delimiter-joined string, so two
//     distinct grants collapsed into one;
//   - stokaro/ptah#1276 keyed row-level-security policies by the policy name
//     alone, so one policy name on two tables collapsed;
//   - stokaro/ptah#1311 replaced that with a dotted table-plus-policy string,
//     which collided whenever a valid identifier component contained a dot;
//   - stokaro/ptah#1302 compared domain columns without schema identity, and
//     the comparator planned a destructive drop for a domain that existed.
//
// The shape common to all four is a STRING standing in for a tuple. A joined
// string cannot be injective when its components may contain the joining
// character, and a tuple with a component missing cannot be injective at all.
// So an [ID] here is a struct with typed components, compared as a struct, and
// never rendered into a key (stokaro/ptah#1345).
//
// # Source spelling and comparison identity are different values
//
// [Part] carries both, deliberately. The spelling an author wrote is what a
// diagnostic must quote back and what a renderer must emit; the normalized form
// is what comparison uses, and it is lossy by design -- PostgreSQL folds an
// unquoted identifier to lower case, so `Users` and `users` are one object
// while `"Users"` and `users` are two. Keeping one value for both jobs is how a
// comparator ends up planning a rename that changes nothing, or a renderer ends
// up emitting a name the target cannot resolve.
//
// # Fail closed
//
// Where a source cannot supply a component that safe resolution needs, the
// answer is a refusal naming what is missing, never resolution to a nearby
// object. [Resolve] reports ambiguity, dangling targets and normalized
// collisions as distinct errors, because the three ask the author for different
// things.
//
// # The invariants
//
// docs/object_identity.md is the canonical statement of the eight invariants
// this package enforces, of which consumer keys through it and which still
// hold private ones, and of the deletion criterion for every adapter here.
// Read it before adding a family or changing how one folds.
package objectidentity

import (
	"slices"
	"strconv"
	"strings"
	"unique"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/lexer"
	"ptah.run/internal/tableref"
)

// Kind names the object family an identity belongs to.
//
// It is part of the identity rather than context around it: a table and a view
// may share a name in some catalogs and not others, and a reference that does
// not carry the kind cannot tell "this name is free" from "this name belongs to
// something else".
type Kind string

// The object families of the common model. An object that a feature owner
// defines has a kind of its owner instead.
const (
	KindSchema     Kind = "schema"
	KindTable      Kind = "table"
	KindView       Kind = "view"
	KindColumn     Kind = "column"
	KindIndex      Kind = "index"
	KindConstraint Kind = "constraint" // A named constraint other than the primary key.
	KindDomain     Kind = "domain"
	KindEnum       Kind = "enum"
	KindSequence   Kind = "sequence"
	KindFunction   Kind = "function"
	// KindProcedure separates a procedure from a function of the same name.
	// Both engines that model procedures allow one schema to hold both, and a
	// comparison that folded them together would report the procedure as a
	// changed function (stokaro/ptah#1722).
	KindProcedure Kind = "procedure"
	KindTrigger   Kind = "trigger"
	KindPolicy    Kind = "policy" // A row-level security policy.
	KindRole      Kind = "role"
	KindGrant     Kind = "grant" // A privilege granted on an object.
	KindExtension Kind = "extension"
	KindComposite Kind = "composite type"
	KindRange     Kind = "range type"
	KindMatView   Kind = "materialized view"
	// KindPrimaryKey is the primary key of a table, which has at most one.
	// See [PrimaryKeyOf] for why its identity is its table's rather than a
	// name.
	KindPrimaryKey Kind = "primary key"
)

// Part is one component of a qualified name: what the author wrote, and what
// comparison uses.
//
// Source keeps the spelling including any quoting, because that is what a
// diagnostic quotes and what a renderer emits. Normalized is the folded form
// the target's identifier semantics produce, and two parts are the same
// component exactly when their Normalized values match.
type Part struct {
	// Source is the component as written, quoting included.
	Source string `json:"source,omitzero"`
	// Normalized is the comparison form under the target's semantics.
	Normalized string `json:"normalized,omitzero"`
	// Quoted records whether the source spelling was quoted. It is a FACT about
	// the spelling rather than part of the key: the quotes are inside
	// Normalized already, which is what keeps `"Users"` and `Users` apart on a
	// folding target, and a renderer asks this instead of parsing the string.
	Quoted bool `json:"quoted,omitzero"`
	// Defaulted records that the source did not write this component and the
	// target's default filled it in. It is a fact about the spelling too, and
	// it is not part of the key: `users` and `public.users` are one table on
	// PostgreSQL, which is the whole reason the default is applied.
	//
	// A renderer needs it because the two spell differently. Writing the
	// defaulted schema back puts `"public"."users"` into DDL an author wrote as
	// `users`, which is the same class of mistake as emitting a folded type or
	// an ON DELETE clause nobody wrote (ADR 0001 invariant 2), and without this
	// flag Source alone cannot tell the two apart (stokaro/ptah#1662).
	Defaulted bool `json:"defaulted,omitzero"`
}

// Authored returns the spelling the source wrote: Source, or the empty string
// for a component the target's default filled in. A consumer that resolves an
// unqualified name itself -- a filter with its own default schema, a key built
// under the connection's default -- reads this rather than Source, which holds
// the default the identity was built with.
func (p Part) Authored() string {
	if p.Defaulted {
		return ""
	}
	return p.Source
}

// Empty reports whether the component was absent, which is different from
// present-and-empty: an absent schema means "the author did not qualify this",
// and a caller deciding what to do about that needs to know.
func (p Part) Empty() bool {
	return p.Source == "" && p.Normalized == ""
}

// ID is the identity of one database object.
//
// In JSON it is an object with snake_case keys, the convention of every
// document Ptah writes, and a component, a part's field or a signature that is
// empty is left out: the identity of the table `app.events` encodes as
// {"kind":"table","schema":{"source":"app","normalized":"app"},
// "name":{"source":"events","normalized":"events"}}.
//
// It is compared as a struct. Nothing here builds a string key, which is the
// defect class this package exists to remove: every component is its own field,
// so a component containing the character some previous key joined on cannot
// collide with a component boundary.
type ID struct {
	// Kind is the object family.
	Kind Kind `json:"kind,omitzero"`
	// Database, Catalog, and Schema retain distinct qualification levels.
	Database Part `json:"database,omitzero"`
	Catalog  Part `json:"catalog,omitzero"`
	Schema   Part `json:"schema,omitzero"`
	// Namespace retains ordered path components below the schema, separately
	// from the object name and any owning table.
	Namespace Parts `json:"namespace,omitzero"`
	// Parent owns the object for a family that has one: the table a column,
	// index, constraint or policy belongs to. Empty for a schema-level object.
	Parent Part `json:"parent,omitzero"`
	// Name is the object's own name.
	Name Part `json:"name,omitzero"`
	// Signature holds the ordered components that distinguish overloads of one
	// named object. Routine arguments, grant privileges, and extended-property
	// addresses retain their component boundaries and source spellings.
	Signature Parts `json:"signature,omitzero"`
}

// Key is the value equality is decided on, and the type a map keys on.
//
// It is a STRUCT, not a string. That is the whole point: a struct key cannot
// have a component boundary forged by a component's own content, which is how
// stokaro/ptah#1311's dotted policy key collided, and it cannot silently omit a
// component the way stokaro/ptah#1276 and #1302 did -- a missing one is the
// zero value of its own field rather than an absent substring.
//
// Its fields are unexported so nothing outside this package can build one
// without going through a [Builder], which is what keeps the folding rule in
// one place. It stays usable as a map key regardless: Go compares unexported
// fields like any other.
type Key struct {
	kind      Kind
	database  string
	namespace unique.Handle[normalizedPartNode]
	catalog   string
	schema    string
	parent    string
	name      string
	signature unique.Handle[normalizedPartNode]
}

// Kind returns the object family the key belongs to, which a diagnostic needs
// and which is the only component readable back out.
func (k Key) Kind() Kind {
	return k.kind
}

// Key returns the comparison identity: two IDs identify the same object exactly
// when their Keys are equal.
func (id ID) Key() Key {
	return Key{
		kind:      id.Kind,
		database:  id.Database.Normalized,
		namespace: id.Namespace.key,
		catalog:   id.Catalog.Normalized,
		schema:    id.Schema.Normalized,
		parent:    id.Parent.Normalized,
		name:      id.Name.Normalized,
		signature: id.Signature.key,
	}
}

// Equal reports whether two identities name the same object.
func (id ID) Equal(other ID) bool {
	return id.Key() == other.Key()
}

// SameNamespace reports whether the database, catalog, schema, and path match.
// Parent selection must compare this entire scope before comparing table names.
func (id ID) SameNamespace(other ID) bool {
	return id.Database.Normalized == other.Database.Normalized &&
		id.Catalog.Normalized == other.Catalog.Normalized &&
		id.Schema.Normalized == other.Schema.Normalized && id.Namespace.Equal(other.Namespace)
}

// String renders the identity for a diagnostic, in the spelling the author
// wrote: the kind, then the catalog, schema, parent and name that are present,
// joined by dots. A component holding a dot or a double quote is written in
// double quotes, with each double quote inside doubled, so two identities whose
// components differ never render as the same text: the name `pw` in the schema
// `ext` is `ext.pw`, and the name `ext.pw` with no schema is `"ext.pw"`
// (stokaro/ptah#4276). A database and a namespace path, each where present,
// have explicit labels before the qualified name, and one that is absent has
// none: an object a provider names by its path alone renders as
// `[namespace=["users"]] email_1`. String is for people; [ID.Key] is the
// comparison form.
func (id ID) String() string {
	return string(id.Kind) + " " + id.Path()
}

// Path renders the identity as [ID.String] does, without the kind, for a
// reader who names the kind in words of their own: `ext.pw`, or `"ext.pw"`
// for a name holding a dot, then the signature where there is one.
func (id ID) Path() string {
	parts := make([]string, 0, 4)
	for _, part := range []Part{id.Catalog, id.Schema, id.Parent} {
		if !part.Empty() {
			parts = append(parts, displayComponent(part.Source))
		}
	}
	parts = append(parts, displayComponent(id.Name.Source))
	rendered := strings.Join(parts, ".")
	labels := make([]string, 0, 2)
	if !id.Database.Empty() {
		labels = append(labels, "database="+strconv.Quote(id.Database.Source))
	}
	if !id.Namespace.IsZero() {
		path := make([]string, 0)
		for _, component := range id.Namespace.Values() {
			path = append(path, strconv.Quote(component.Source))
		}
		labels = append(labels, "namespace=["+strings.Join(path, ", ")+"]")
	}
	if len(labels) > 0 {
		rendered = "[" + strings.Join(labels, "; ") + "] " + rendered
	}
	if !id.Signature.IsZero() {
		rendered += "(" + id.SignatureText() + ")"
	}
	return rendered
}

// displayComponent writes one component of [ID.String]: as it is, or in
// double quotes when it holds the dot that separates components or the quote
// that would open one.
func displayComponent(source string) string {
	if !strings.ContainsAny(source, `."`) {
		return source
	}
	return `"` + strings.ReplaceAll(source, `"`, `""`) + `"`
}

// Builder turns source-spelled names into identities under one target's
// identifier semantics.
//
// It exists so the folding rule is applied in one place. Every previous key
// applied its own -- strings.ToLower here, a Semantics call there, nothing at
// all in a third -- and a comparison whose two sides folded differently is the
// #1302 shape: an object that exists reads as absent.
//
// A table's name and a named schema keep their bytes when the caller gives
// them as components ([Builder.TableParts], and the owner of a column, an
// index, a constraint, a policy or a grant given the same way), because a
// catalog holds " t" and t as two tables. A part split off one qualified string
// is trimmed, because a space around the dot is only its spelling. A role or
// grantee also keeps every byte of its name, even white space alone. The name
// of every other object is trimmed, and a name of white space alone is none.
type Builder struct {
	semantics identifier.Semantics
}

// NewBuilder returns a Builder for one target's semantics.
func NewBuilder(semantics identifier.Semantics) Builder {
	return Builder{semantics: semantics}
}

// Semantics returns the identifier rules this builder folds with.
func (b Builder) Semantics() identifier.Semantics {
	return b.semantics
}

// namePart folds one component with the comparison rule that governs it.
//
// The component is folded AS WRITTEN, quotes included, which is what
// [identifier.Semantics] does and therefore what every key in the tree already
// compared. Unquoting first would produce a different normalized string for the
// same object and silently split this model from the keys it is replacing --
// the distinction between `"Users"` and `Users` survives either way, because
// folding `"Users"` yields `"users"` and folding `Users` yields `users`.
//
// Quoted is recorded beside it as the fact rather than as part of the key, so a
// renderer can ask whether the author quoted without parsing the string back.
//
// The component is folded as given, and each caller trims it or keeps its
// bytes as the [Builder] rule says; a component of white space alone is no
// name.
func (b Builder) namePart(value string, key func(string) string) Part {
	if strings.TrimSpace(value) == "" {
		return Part{}
	}
	_, quoted := unquote(value)
	return Part{Source: value, Normalized: key(value), Quoted: quoted}
}

// Table builds the identity of a table from a possibly-qualified name. The
// parts split off the string are trimmed, because a space around the dot is
// only the spelling of the qualified name: a name that begins or ends with a
// space is written quoted, as [tableref.Canonical] writes it. A caller that
// holds the two names separately uses [Builder.TableParts], which keeps them.
func (b Builder) Table(qualified string) ID {
	schema, name := splitQualified(qualified)
	return ID{
		Kind:   KindTable,
		Schema: b.schemaPart(strings.TrimSpace(schema)),
		Name:   b.namePart(strings.TrimSpace(name), b.semantics.TableIdentityKey),
	}
}

// TableParts builds a table identity from components the caller already has,
// defaulting an absent schema. Both names keep their bytes, because a schema
// or a table name may begin or end with a space: PostgreSQL holds " t" and t
// as two tables, and a key that trimmed one would pair it with the other. A
// name of white space alone names nothing.
//
// It exists beside [Builder.Table] because a caller holding the two components
// separately must not have them rejoined and re-split: a name containing a dot
// would come back as a different pair.
func (b Builder) TableParts(schema, name string) ID {
	return ID{
		Kind:   KindTable,
		Schema: b.schemaPart(schema),
		Name:   b.namePart(name, b.semantics.TableIdentityKey),
	}
}

// TablePartsVerbatim builds a table identity that keeps either component even
// when it is white space alone.
//
// SQLite is why: a quoted name of spaces is a SQLite table name, and a schema
// of white space is kept as written. Every other caller wants
// [Builder.TableParts], which reads a blank name or schema as none.
func (b Builder) TablePartsVerbatim(schema, name string) ID {
	return ID{
		Kind:   KindTable,
		Schema: b.schemaPartVerbatim(schema),
		Name:   Part{Source: name, Normalized: b.semantics.TableIdentityKey(name)},
	}
}

// schemaPartVerbatim defaults an absent schema without trimming a present one.
func (b Builder) schemaPartVerbatim(schema string) Part {
	defaulted := schema == ""
	if defaulted {
		schema = b.semantics.DefaultSchema
	}
	if schema == "" {
		return Part{}
	}
	return Part{Source: schema, Normalized: b.semantics.TableIdentityKey(schema), Defaulted: defaulted}
}

// Column builds the identity of a column owned by a table.
func (b Builder) Column(qualifiedTable, column string) ID {
	table := b.Table(qualifiedTable)
	return ID{
		Kind:   KindColumn,
		Schema: table.Schema,
		Parent: table.Name,
		Name:   b.namePart(strings.TrimSpace(column), b.semantics.ColumnIdentityKey),
	}
}

// ColumnParts builds a column identity from components the caller already has.
//
// It exists beside [Builder.Column] for the reason [Builder.TableParts] does: a
// caller holding the table's schema and name separately must not have them
// rejoined into one string and re-split, because a table whose own name
// contains a dot -- written `"tenant.data"` -- comes back as a different pair.
func (b Builder) ColumnParts(schema, table, column string) ID {
	owner := b.TableParts(schema, table)
	return ID{
		Kind:   KindColumn,
		Schema: owner.Schema,
		Parent: owner.Name,
		Name:   b.namePart(strings.TrimSpace(column), b.semantics.ColumnIdentityKey),
	}
}

// Domain builds the identity of a domain type.
//
// The schema is part of it because stokaro/ptah#1302 is what happens when it is
// not: a domain compared without schema identity read as absent, and the
// comparator planned a destructive drop for an object that existed.
//
// The schema split off a qualified name is trimmed, as [Builder.Table] trims
// it, so `public .email` is `public.email`.
func (b Builder) Domain(qualified string) ID {
	schema, name := splitQualified(qualified)
	return b.SchemaScopedParts(KindDomain, strings.TrimSpace(schema), strings.TrimSpace(name))
}

// SchemaScopedParts builds the identity of an object whose name is unique
// within a schema rather than within a table: a sequence, an enum, a view, a
// domain.
//
// The kind is a parameter rather than one method per family because these
// identities differ only in it, and a family that gets its own copy of this
// function is a family whose key can drift from the rest -- which is the drift
// stokaro/ptah#1345 exists to stop. It takes components rather than one
// qualified string for the reason [Builder.TableParts] does.
func (b Builder) SchemaScopedParts(kind Kind, schema, name string) ID {
	return ID{
		Kind:   kind,
		Schema: b.schemaPart(schema),
		Name:   b.namePart(strings.TrimSpace(name), b.semantics.TableIdentityKey),
	}
}

// SchemaScoped builds a schema-scoped identity from a declared name that may
// carry its schema, such as `analytics.daily` for a materialized view. A name
// that does not read as schema-qualified, including one whose own quoted text
// contains a dot, is the object's name in the default schema.
func (b Builder) SchemaScoped(kind Kind, qualified string) ID {
	if ref, valid := tableref.Parse(qualified); valid {
		return b.SchemaScopedParts(kind, ref.Schema, ref.Name)
	}
	return b.SchemaScopedParts(kind, "", qualified)
}

// Policy builds the identity of a row-level-security policy.
//
// The owning table is a component rather than a prefix. A PostgreSQL policy
// name is scoped to its table -- the same name succeeds once on each of two
// tables -- so a key without the table collapses them (stokaro/ptah#1276), and
// a key that JOINS the two with a dot collides whenever either contains one
// (stokaro/ptah#1311).
func (b Builder) Policy(qualifiedTable, policy string) ID {
	table := b.Table(qualifiedTable)
	return ID{
		Kind:   KindPolicy,
		Schema: table.Schema,
		Parent: table.Name,
		Name:   b.namePart(strings.TrimSpace(policy), b.semantics.TableIdentityKey),
	}
}

// Trigger builds the identity of a trigger. Like a policy's, a trigger's name
// is scoped to its table, so the table is a component of the identity.
func (b Builder) Trigger(qualifiedTable, trigger string) ID {
	table := b.Table(qualifiedTable)
	return ID{
		Kind:   KindTrigger,
		Schema: table.Schema,
		Parent: table.Name,
		Name:   b.namePart(strings.TrimSpace(trigger), b.semantics.TableIdentityKey),
	}
}

// PolicyParts builds a policy identity from components the caller already has.
//
// A catalog reports the three separately and reports each BARE -- a table named
// `orders.2024` arrives as those exact bytes, with no quoting to mark where the
// name begins. That is why this exists beside [Builder.Policy] and why the
// components are never joined: `orders.2024` with policy `p` and `orders` with
// policy `2024.p` render as one string under any separator, and one of two
// distinct policies is then dropped (stokaro/ptah#1311).
func (b Builder) PolicyParts(schema, table, policy string) ID {
	owner := b.TableParts(schema, table)
	return ID{
		Kind:   KindPolicy,
		Schema: owner.Schema,
		Parent: owner.Name,
		Name:   b.namePart(strings.TrimSpace(policy), b.semantics.TableIdentityKey),
	}
}

// GrantParts builds the identity of one privilege grant from components the
// caller already holds separately.
//
// A grant is a triple -- a role, a privilege, and the object they are about --
// and the triple is the identity. Keying it on a delimiter-joined rendering of
// the three collapsed two distinct grants (stokaro/ptah#1283), so each
// component gets its own slot here and none of them can forge a boundary in
// another.
//
// The object goes in the schema and parent slots, and a SCHEMA grant is the
// case that decides their meaning: its target IS a schema, so there is no
// owning schema to resolve, and it takes the schema slot with the parent left
// empty. That is also what keeps `GRANT ... ON SCHEMA app` from colliding with
// `GRANT ... ON TABLE app` -- the first has no parent and the second does.
// Tables and sequences share one namespace on every target Ptah supports, so a
// TABLE and a SEQUENCE grant cannot name the same object and be different
// grants.
func (b Builder) GrantParts(schema, object, role, privilege string) ID {
	owner := b.TableParts(schema, object)
	return ID{
		Kind:      KindGrant,
		Schema:    owner.Schema,
		Parent:    owner.Name,
		Name:      b.Role(role).Name,
		Signature: NewParts(Part{Source: strings.TrimSpace(privilege), Normalized: strings.ToUpper(strings.TrimSpace(privilege))}),
	}
}

// Index builds the identity of an index.
//
// Whether the name is scoped to the table or to the schema is the target's
// rule, not this package's: on a table-scoped target the owning table is part
// of the identity, and on a schema-scoped one it is not, because two tables in
// one schema cannot then carry the same index name.
func (b Builder) Index(qualifiedTable, index string) ID {
	table := b.Table(qualifiedTable)
	id := ID{
		Kind:   KindIndex,
		Schema: table.Schema,
		Name:   b.namePart(strings.TrimSpace(index), b.semantics.IndexIdentityKey),
	}
	if b.semantics.IndexNamespace != identifier.IndexNamespaceSchema {
		id.Parent = table.Name
	}
	return id
}

// Constraint builds a constraint identity from a qualified table and the
// constraint's own name.
//
// A constraint name is unique within its table and not across the schema, so
// the table is the parent rather than a prefix on the name. That is the whole
// reason this is not one string: `orders.2024` with constraint `c` and `orders`
// with constraint `2024.c` render identically under any separator, and one of
// two distinct constraints is then dropped.
func (b Builder) Constraint(qualifiedTable, constraint string) ID {
	table := b.Table(qualifiedTable)
	return ID{
		Kind:   KindConstraint,
		Schema: table.Schema,
		Parent: table.Name,
		Name:   b.namePart(strings.TrimSpace(constraint), b.semantics.IndexIdentityKey),
	}
}

// IndexParts builds an index identity from components a catalog reports
// separately, each one bare.
//
// It exists beside [Builder.Index] for the reason [Builder.PolicyParts] does: a
// catalog names the schema, the table and the index as three values with no
// quoting to mark where each begins, so joining them into the one string
// [Builder.Index] takes would let a name containing the separator spell a
// boundary it does not have.
//
// Whether the table is part of the identity is the target's rule, not this
// function's: an index name is unique within its table on MySQL and across the
// schema on PostgreSQL, and [identifier.Semantics.IndexNamespace] is what says
// which.
func (b Builder) IndexParts(schema, table, index string) ID {
	owner := b.TableParts(schema, table)
	id := ID{
		Kind:   KindIndex,
		Schema: owner.Schema,
		Name:   b.namePart(strings.TrimSpace(index), b.semantics.IndexIdentityKey),
	}
	if b.semantics.IndexNamespace != identifier.IndexNamespaceSchema {
		id.Parent = owner.Name
	}
	return id
}

// ConstraintParts builds a constraint identity from components the caller
// already has, folding each under the target's rule.
//
// It exists beside [Builder.Constraint] for the reason [Builder.TableParts]
// does: this is what a source ADAPTER wants, where the spellings arrive
// unfolded and the target's rule has not been applied yet. A consumer
// downstream of the comparator reads the identity the diff carries instead of
// building one (stokaro/ptah#1663).
func (b Builder) ConstraintParts(schema, table, constraint string) ID {
	owner := b.TableParts(schema, table)
	return ID{
		Kind:   KindConstraint,
		Schema: owner.Schema,
		Parent: owner.Name,
		Name:   b.namePart(strings.TrimSpace(constraint), b.semantics.IndexIdentityKey),
	}
}

// primaryKeyName is the name component of every primary key identity. It is
// not a name any key carries: the kind already sets the identity apart from
// every constraint, and the table is the rest of it.
const primaryKeyName = "PRIMARY KEY"

// PrimaryKeyOf returns the identity of the primary key of table, under the
// schema and name table's own identity holds, so the key pairs with its table
// on every target, SQLite's verbatim names included.
//
// The key is identified by its table, not by its name. A table has at most one
// primary key, and the name it carries differs by engine and by source: MySQL
// calls every one PRIMARY, PostgreSQL makes up `t_pkey`, and a declaration may
// name none. Keying the key by name would make a declaration and the catalog
// describing one key two objects, as a name would for a CHECK
// ([Builder.CheckConstraintParts]). The kind keeps it apart from every
// constraint, a constraint named PRIMARY KEY included.
func PrimaryKeyOf(table ID) ID {
	return ID{
		Kind:     KindPrimaryKey,
		Database: table.Database, Namespace: table.Namespace, Catalog: table.Catalog,
		Schema: table.Schema,
		Parent: table.Name,
		Name:   Part{Source: primaryKeyName, Normalized: primaryKeyName},
	}
}

// PrimaryKeyParts builds the identity of the primary key of a table from
// components the caller already has, as [PrimaryKeyOf] of
// [Builder.TableParts].
func (b Builder) PrimaryKeyParts(schema, table string) ID {
	return PrimaryKeyOf(b.TableParts(schema, table))
}

// CheckConstraintParts builds the identity of a CHECK, which is its condition
// rather than its name.
//
// A CHECK written on a column is named by the server when the author does not
// name it, and differently per engine: `widget_a_check` on PostgreSQL,
// `widget_chk_1` on MySQL. Keying such a constraint by name would make a
// description and the catalog describing one guarantee two objects, forever.
// The condition is what both sides have and what the guarantee IS, so it is the
// identity, and the name travels as an attribute a change can carry
// (stokaro/ptah#1663).
//
// The name is kept as the identity's Source so a diagnostic still says
// `b_positive` rather than an expression; only the comparison value is the
// folded condition.
func (b Builder) CheckConstraintParts(schema, table, constraint, expression string) ID {
	id := b.ConstraintParts(schema, table, constraint)
	folded := FoldCheckExpression(expression)
	if folded == "" {
		return id
	}
	id.Name = Part{Source: strings.TrimSpace(constraint), Normalized: folded}
	return id
}

// FoldCheckExpression returns a dialect-neutral identity for a CHECK
// condition. It preserves quoted tokens, folds unquoted words, collapses
// whitespace, and strips CHECK and enclosing parentheses. Backslashes are
// literal in standard strings and escape characters in E strings. Schema comparison
// uses the target's quoting, escape and cast rules instead.
func FoldCheckExpression(expression string) string {
	scan := lexer.NewLexerWithOptions(expression, lexer.Options{
		StandardStrings:         true,
		PostgreSQLEscapeStrings: true,
		BracketIdentifiers:      true,
	})
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace {
			tokens = append(tokens, token)
		}
	}
	if len(tokens) > 0 && tokens[0].MatchIdentifierValue("CHECK") {
		tokens = tokens[1:]
	}
	for len(tokens) >= 2 && tokens[0].Value == "(" && tokens[len(tokens)-1].Value == ")" && balancedParentheses(tokens[1:len(tokens)-1]) {
		tokens = tokens[1 : len(tokens)-1]
	}
	var folded strings.Builder
	for i, token := range tokens {
		if i > 0 && token.Start > tokens[i-1].End {
			folded.WriteByte(' ')
		}
		if token.Type == lexer.TokenIdentifier && !strings.HasPrefix(token.Value, "[") && !strings.HasPrefix(token.Value, "`") {
			folded.WriteString(strings.ToLower(token.Value))
		} else {
			folded.WriteString(token.Value)
		}
	}
	return folded.String()
}

// balancedParentheses reports whether every parenthesis in the value closes,
// so `(a > 0) and (b > 0)` is not mistaken for a wrapped expression.
func balancedParentheses(tokens []lexer.Token) bool {
	depth := 0
	for _, token := range tokens {
		switch token.Value {
		case "(":
			depth++
		case ")":
			depth--
			if depth < 0 {
				return false
			}
		}
	}
	return depth == 0
}

// Role builds the identity of a role, which no dialect Ptah targets qualifies
// by schema. It keeps the name's bytes, including white space.
func (b Builder) Role(role string) ID {
	_, quoted := unquote(role)
	name := role
	if b.semantics.TrailingSpacesIgnored {
		name = strings.TrimRight(name, " ")
	}
	return ID{Kind: KindRole, Name: Part{Source: role, Normalized: b.semantics.TableIdentityKey(name), Quoted: quoted}}
}

// Function builds the identity of a routine, including its overload signature.
//
// Two routines with one name and different argument types are two objects. A
// model without the signature cannot say that, and a comparator built on one
// plans a replacement of whichever it happened to see first.
func (b Builder) Function(qualified, signature string) ID {
	return b.routine(KindFunction, qualified, signature)
}

// Procedure builds the identity of a procedure as [Builder.Function] builds a
// function's. The kinds differ because one schema may hold a function and a
// procedure of one name on the MySQL family.
func (b Builder) Procedure(qualified, signature string) ID {
	return b.routine(KindProcedure, qualified, signature)
}

func (b Builder) routine(kind Kind, qualified, signature string) ID {
	schema, name := splitQualified(qualified)
	return ID{
		Kind:      kind,
		Schema:    b.schemaPart(strings.TrimSpace(schema)),
		Name:      b.namePart(strings.TrimSpace(name), b.semantics.TableIdentityKey),
		Signature: signatureParts(signature),
	}
}

// schemaPart folds a schema name, defaulting an unqualified one to the target's
// default schema so `users` and `public.users` are one table. A schema that is
// named keeps its bytes: a schema name may begin or end with a space, and
// ` a` is not the schema `a`. A caller splitting one qualified string trims
// the part it split off, where a space is only the spelling around it.
func (b Builder) schemaPart(schema string) Part {
	defaulted := strings.TrimSpace(schema) == ""
	if defaulted {
		// The default schema is the one the connection resolved, so it keeps
		// its bytes as a named one does: trimmed, a table the catalog reports
		// unqualified in the current schema " a" keyed as a.t, and the plan
		// created " a".t beside a DROP of the live one.
		schema = b.semantics.DefaultSchema
		if strings.TrimSpace(schema) == "" {
			return Part{}
		}
	}
	_, quoted := unquote(schema)
	return Part{Source: schema, Normalized: b.semantics.TableIdentityKey(schema), Quoted: quoted, Defaulted: defaulted}
}

// unquote removes one layer of double quotes and reports whether there was one.
func unquote(value string) (string, bool) {
	if len(value) >= 2 && strings.HasPrefix(value, `"`) && strings.HasSuffix(value, `"`) {
		return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`), true
	}
	return value, false
}

// splitQualified splits `schema.name` into its two components, honoring quotes
// so a dot INSIDE a quoted component is part of the name rather than a
// separator. That distinction is the whole of stokaro/ptah#1311.
func splitQualified(value string) (schema, name string) {
	trimmed := strings.TrimSpace(value)
	depth := 0
	for i := 0; i < len(trimmed); i++ {
		switch trimmed[i] {
		case '"':
			depth = 1 - depth
		case '.':
			if depth == 0 {
				return trimmed[:i], trimmed[i+1:]
			}
		}
	}
	return "", trimmed
}

// Set is an injective collection of identities, which is what every previous
// per-family key failed to be.
type Set struct {
	members map[Key]ID
}

// NewSet returns an empty Set.
func NewSet() *Set {
	return &Set{members: make(map[Key]ID)}
}

// Add records an identity and reports the one already present under the same
// key, if any. A caller that treats a second Add as a collision gets the
// duplicate detection every one of the four cited defects needed.
func (s *Set) Add(id ID) (existing ID, collided bool) {
	if previous, ok := s.members[id.Key()]; ok {
		return previous, true
	}
	s.members[id.Key()] = id
	return ID{}, false
}

// Contains reports whether an identity is present.
func (s *Set) Contains(id ID) bool {
	_, ok := s.members[id.Key()]
	return ok
}

// Get returns the recorded identity equal to id, which carries the SOURCE
// spelling the schema used rather than the caller's.
func (s *Set) Get(id ID) (ID, bool) {
	found, ok := s.members[id.Key()]
	return found, ok
}

// Len returns the number of distinct identities.
func (s *Set) Len() int {
	return len(s.members)
}

// All returns every identity, ordered by rendered name so a diagnostic reads
// the same on every run.
func (s *Set) All() []ID {
	ids := make([]ID, 0, len(s.members))
	for _, id := range s.members {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b ID) int { return strings.Compare(a.String(), b.String()) })
	return ids
}
