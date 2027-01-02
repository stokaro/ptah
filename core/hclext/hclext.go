// Package hclext is the contract between the HCL schema frontend and the
// feature owners whose models an HCL document can declare.
//
// The frontend, internal/atlashcl, reads the blocks every target shares. A
// block only one owner understands, such as a SQL Server synonym, is the
// owner's. Matching is data: an owner registers the shape of each block it
// reads -- its type, how its labels name the object it declares, and the
// attributes it takes and of which kind -- and the frontend checks a block
// against that shape with the refusals it gives every block, so a block's
// unknown names are refused, or dropped under the frontend's tolerance, the
// same way whoever owns it.
//
// An owner never sees HCL syntax. The frontend evaluates every attribute in
// its own evaluation context and hands the owner the result as data: the
// owner gets no hcl.Expression and no way to evaluate one, so variables,
// locals, functions and the confinement of file() to the project directory
// stay the frontend's. Once a document is read, the frontend hands each owner
// every block of its in one call, and adds the objects the owner returns.
//
// Writing is the mirror. An owner's [Encoder] returns its objects as
// [EncodedBlock] values, data the HCL writer, internal/atlashclrender,
// quotes, references and places, so the owner never writes HCL text.
//
// A [Set] freezes the owners one parse or render selects; neither the
// frontend nor the writer imports an owner.
package hclext

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/internal/targetscope"
)

// ErrUnselected is returned for a [Set] nobody built: the zero value. A
// caller that wants no owner passes [None] instead, so a forgotten selection
// is refused rather than read as a decision to leave the owners' blocks
// unread.
var ErrUnselected = errors.New("no HCL schema owners were selected")

// Site is the place in a document where an owner's block may stand.
type Site string

const (
	// TopLevel is a block at the top of a document, beside `table` and
	// `schema`. Its [Declaration] declares objects of the owner, or a
	// setting of the table its labels name.
	TopLevel Site = "top-level"
	// IndexAttributes is the frontend's own `index` block inside a table,
	// whose attributes an owner extends. The [Block] names the attributes,
	// its Type is "index" and its Naming is empty. Every index block of a
	// document is claimed, with the index in [Claim.Index], because an
	// index's type may select the owner's reading without any of the
	// owner's attributes. Its [Declaration] carries facets of the index.
	IndexAttributes Site = "index-attributes"
	// KeyAttributes adds owner attributes to primary_key, unique, and
	// constraint blocks inside a table. Declaration.Facets carries their
	// settings. Claim.Key gives the constraint type and column names.
	KeyAttributes Site = "key-attributes"
	// TableAttributes adds owner attributes to the frontend's table block.
	// The block's Type is "table" and Naming is empty. Every table is claimed;
	// Claim.Table retains its identity and Declaration.Facets carries its settings.
	TableAttributes Site = "table-attributes"
	// RoutineAttributes adds owner attributes to a function or procedure block.
	// The frontend reads the signature and attaches the returned facets to that
	// declaration, so overloaded functions keep separate settings.
	RoutineAttributes Site = "routine-attributes"
	// MaterializedViewAttributes adds owner attributes to a materialized block.
	// The frontend attaches Declaration.Facets to the exact view declaration.
	MaterializedViewAttributes Site = "materialized-view-attributes"
	// ColumnAttributes adds owner attributes to the frontend's `column` block
	// of a table. The block's Type is "column" and its Naming is empty. Every
	// column of a table is claimed, with the column's name as [Claim.Name] and
	// its table in [Claim.Table], whether or not it writes one of the owner's
	// attributes; Declaration.Facets attach to that column. An owner attribute
	// named as one of the frontend's own column attributes is refused.
	ColumnAttributes Site = "column-attributes"
	// InTable is a block inside a `table` block, beside its columns. The
	// [Block] has no naming, and the block takes no labels. Its claim carries
	// the table in [Claim.Table], and its [Declaration] carries facets of the
	// table. A block type the frontend reads itself inside a table is the
	// frontend's, whatever an owner registers.
	InTable Site = "in-table"
	// TablePlatform is the frontend's own `platform` block inside a table,
	// whose label is the [Block] Type or one of its [Block.Aliases]. Each
	// `override` of the block is an attribute of the shape, named by the
	// override's label, and every attribute is a [String]: the override's
	// `value`. The Block has no naming. The frontend claims a table that
	// writes such a block, with the table in [Claim.Table] and the Type as
	// [Claim.Block]; the blocks of one table under the Type and its aliases
	// are one claim. Its [Declaration] carries facets of the table. A table
	// that writes no such block is not claimed, and the frontend keeps every
	// other `platform` block among the table's overrides.
	TablePlatform Site = "table-platform"
)

// Naming is how a block's labels name the object it declares.
type Naming string

const (
	// Unlabeled declares a block whose attributes carry its identity. It takes
	// no labels and has no implicit schema attribute.
	Unlabeled Naming = "unlabeled"
	// SchemaAndName names the object by its labels: one label is the name,
	// and two are the schema and the name. An optional `schema` attribute, a
	// reference such as `schema.app` or a string, names the schema of a
	// one-label block, and must agree with the schema label of a two-label
	// one. A block whose shape lists `schema` itself, as a [Ref] to `schema`,
	// reads that attribute as such a reference, and its claim carries the
	// reference too; see [Ref].
	SchemaAndName Naming = "schema-and-name"
	// SchemaAndQualifiedName is [SchemaAndName], and a name written
	// `schema.name` where nothing else names a schema names the schema too:
	// `app.hourly` is hourly in app, not a relation whose name holds a dot.
	SchemaAndQualifiedName Naming = "schema-and-qualified-name"
	// JoinedName names the object by its labels alone: one label is the
	// name, and two are joined with a dot into one. The block takes no
	// `schema` attribute, because the object is named inside the object a
	// [Ref] attribute names, as a policy is named on its table.
	JoinedName Naming = "joined-name"
)

// Kind is the kind of value an attribute takes. The frontend reads the
// attribute as that kind and refuses one it cannot; an owner receives only
// the result.
type Kind string

const (
	// String is a string. Any other value is refused.
	String Kind = "string"
	// Text is the text of any value, as the frontend writes it: a string as
	// it is, the SQL of an sql() call, an evaluated variable or function, and
	// otherwise the attribute's source text. It is text the frontend
	// produced, never an expression for the owner to evaluate.
	Text Kind = "text"
	// TextList is an ordered list of strings or bare identifiers. A scalar
	// string or identifier is a one-element list. Variables, locals, and
	// functions must evaluate to a string or a list of strings. Null and
	// unknown values are refused. The writer quotes each element.
	TextList Kind = "text-list"
	// Bool is a bool. Null reads as if the attribute were absent, and any
	// other value is refused, positioned at the attribute.
	Bool Kind = "bool"
	// Ref is a reference to an object of the [Attribute.Refers] type,
	// read into a [Reference]: `table.users`, `table.app.users` or
	// `table["users"]`, or a name written as a string, an identifier or a
	// variable, where `app.users` names the schema too. A reference to a
	// `table` the document declares carries that table's schema; one that
	// several declared tables match is refused, naming their schemas, and
	// one that none matches is kept as written. A reference to a `function`
	// carries the schema of the one function the document declares under its
	// name, and is kept as written otherwise. The attribute is required: a
	// block that leaves it out, or writes a reference to another type, is
	// refused as `<type> "<name>" requires <attribute>`. An
	// [Attribute.Optional] reference a block leaves out has no entry.
	//
	// A reference to a `schema` names one schema: a string, a string
	// template, `schema.app` or `schema["app"]`. Anything else, a qualified
	// reference included, is refused as `<type> attribute "<attribute>" must
	// be a string template or exact schema reference`. A schema is no
	// relation of the document, so the reference is not resolved against its
	// tables.
	//
	// A reference to a `role` names a global role. Strings and evaluated
	// variables retain dots in their names; a schema-qualified role reference
	// is refused. The writer references declared roles and quotes other names.
	//
	// A reference to a `column` names a local column, with no schema. The
	// frontend reads parsed column references, including parentheses and
	// conditionals, or a literal column name. Qualified table references are
	// refused. The owner receives the name without resolving its existence.
	//
	// A reference to one of the owner's own top-level block types, such as
	// `partition_function.pf`, names that block's object with no schema. An
	// encoder may write such a reference, and the writer writes it as
	// `<type>.<name>`.
	Ref Kind = "reference"
	// Refs is a list of references to objects of the
	// [Attribute.Refers] type, or a single one, each read into a
	// [Reference]: `role.app`, `role["app"]`, or a name written as a string
	// or an identifier, which is the name as written. An element that refers
	// to another type of object is refused, positioned at the attribute.
	// Local column references follow the same rules as Ref.
	Refs Kind = "references"
	// Number is a number. The reader evaluates the attribute and reads an
	// HCL number into [Value.Text] as its exact decimal text without an
	// exponent, which JSON number syntax reads too, such as "1000" for 1e3 or
	// "-2.5", never a rounded double. A
	// null reads as if the attribute were absent, and any other value, an
	// infinity included, is refused, positioned at the attribute. The writer
	// writes the text bare, such as a table's `auto_increment`, and takes
	// decimal digits or a number in that syntax.
	Number Kind = "number"
	// SQL is a SQL expression, such as a column's `on_update`. The writer
	// always writes it as an sql() call, and writes the text without
	// evaluating it. The reader takes an sql() call or any other value: an
	// sql() call reads as its SQL with Kind SQL, and any other value reads as
	// [Text] reads it, with Kind Text. Kind then says which of the two the
	// document wrote, as a domain's `default` needs: `sql("now()")` is an
	// expression and `"now()"` a literal. The reader never evaluates the SQL
	// either.
	SQL Kind = "sql"
	// TypeName is a type, read as a column's `type` is read. A reference
	// `<block>.<label>` or `<block>.<schema>.<label>` whose `<block>` is a
	// block that declares types -- the reader's own `enum`, or an owner's
	// with [Block.DeclaresType] -- reads as the label, after its schema and
	// a dot where it has one. It does whether or not the document declares
	// that block, since a schema directory is read one file at a time, so
	// `domain.missing` reads "missing". Any other value, a quoted
	// "domain.pos2" included, reads as [Text] reads it. Only the reader
	// takes it: an owner writes a type as [SQL].
	TypeName Kind = "type-name"
)

// Attribute is one attribute a block takes.
type Attribute struct {
	// Name is the attribute's name.
	Name string
	// Kind is the kind of value it takes.
	Kind Kind
	// Refers is the block type a [Ref] or [Refs] attribute
	// refers to, such as "table" or "role". It is required for those kinds
	// and refused for the others.
	Refers string
	// Optional makes a [Ref] attribute one a block may leave out, as an
	// extension's installation `schema` is. It is refused on every other
	// kind, which a block may leave out already.
	Optional bool
}

// Block is the shape of one block an owner reads.
type Block struct {
	// Site is where the block stands.
	Site Site
	// Type is the block's type, such as "synonym".
	Type string
	// Naming is how its labels name the object it declares.
	Naming Naming
	// Attributes are the attributes it takes, in the order the frontend
	// reads them. Every other attribute, and every nested block whose type
	// is not one of Children, is an unknown name. The naming's own
	// attribute, such as `schema`, is not listed.
	Attributes []Attribute
	// Children are the blocks it takes nested in it, one level deep, such as
	// the fields of a composite type: a block nested in a child is an
	// unknown name. [TopLevel] and [InTable] blocks take children.
	Children []Child
	// DeclaresType reports that the block's labels name a type, which a
	// type elsewhere may then name as `<type>.<label>`; see [TypeName]. Only
	// a [TopLevel] block declares a type.
	DeclaresType bool
	// Dialects selects the targets whose declarations this shape reads.
	// Empty, with Unscoped false, reads the block for every target. Scoped
	// shapes for top-level blocks, table children and key attributes may share a type when
	// their dialects do not overlap. A scoped top-level block reserves the
	// dialect attribute for selection.
	Dialects []string
	// Unscoped also selects this shape when neither the caller nor the
	// block names a dialect. At most one shape of a block type sets it, and
	// its exported blocks carry no dialect attribute.
	Unscoped bool
	// Aliases are other labels of a [TablePlatform] block, such as an
	// engine's aliases. The frontend reads a block under any of them as the
	// Type's, and the writer writes the Type. Only a TablePlatform block
	// takes aliases.
	Aliases []string
	// GrantKind is the kind of object a `permission` or `revoke` block names
	// an object of this block as, through `for = <type>.<schema>.<name>`,
	// such as COORDINATION NODE, which the grant carries as
	// [ptah.run/core/schemamodel.Grant.ObjectKind]. Empty for a block no
	// grant names. Only a [TopLevel] block named by [SchemaAndName] takes
	// one, and no two selected blocks share one.
	GrantKind string
}

// Child is the shape of a block nested in an owner's block. It takes one
// name label unless Unlabeled or OptionalLabel is true. References in children name local
// columns; other reference kinds are refused. Every unlisted attribute and
// every block nested in a child is an unknown name.
type Child struct {
	// Unlabeled selects a block with no labels. Repeated unlabeled children
	// keep their document order; named children must have distinct names.
	Unlabeled bool
	// OptionalLabel takes one name label or none, as a routine's `arg` does for
	// an argument without a name. A child without a label has an empty name and
	// may repeat. It is false where Unlabeled is true.
	OptionalLabel bool
	// Type is the child's type, such as "field".
	Type string
	// Attributes are the attributes it takes, in the order the frontend
	// reads them.
	Attributes []Attribute
}

// Value is an attribute's value, as the frontend read it.
type Value struct {
	// Kind is the kind the attribute was read as.
	Kind Kind
	// Text is the value of a [String] or a [Text] attribute, and the exact
	// decimal text of a [Number].
	Text string
	// Bool is the value of a [Bool] attribute.
	Bool bool
	// Texts holds a [TextList] in document order.
	Texts []string
	// Reference is the value of a [Ref] attribute.
	Reference *Reference
	// References is the value of a [Refs] attribute, in the order the
	// document writes them.
	References []Reference
}

// Reference is an object a [Ref] or [Refs] attribute refers to,
// as the frontend resolved it.
type Reference struct {
	// Kind is the block type it refers to, the attribute's Refers.
	Kind string
	// Schema is the schema it names, or empty for none.
	Schema string
	// Name is the object's name.
	Name string
}

// Claim is one block of a document an owner's shape matched.
type Claim struct {
	// Site is the site of the shape that matched, which [Set.Decode] and
	// [Set.Coverage] fill from the shape.
	Site Site
	// Dialect is the normalized dialect used to select the shape, or empty
	// when the declaration names none. It selects the model's meaning and
	// does not narrow the declared object's target scope.
	Dialect string
	// Block is the block's type.
	Block string
	// Schema is the schema its labels name, or empty for none.
	Schema string
	// Name is the name its labels give the object.
	Name string
	// Attributes holds the value of each attribute the block writes. An
	// attribute the block leaves out has no entry.
	Attributes map[string]Value
	// Index is the index an [IndexAttributes] claim is about, whose name is
	// Name, and nil for a claim at another site.
	Index *Index
	// Key is the constraint a [KeyAttributes] claim describes.
	Key *KeyContext
	// Table identifies an [InTable], [TableAttributes], [TablePlatform] or
	// [ColumnAttributes] claim, and is nil for a claim at another site.
	Table *Table
	// Children are the blocks nested in the block whose type is one of the
	// shape's Children, in the order the document writes them.
	Children []ClaimChild
	// At is where the block stands, as `<file>:<line>`, for an owner that
	// names two blocks in one refusal.
	At string
	// Range is where the block stands, from its type to its closing brace,
	// for an owner that positions what it reads. The zero range means the
	// frontend did not record one.
	Range Range
}

// Range is where a block stands in its document.
type Range struct {
	// Filename names the document, as the frontend read it.
	Filename string
	// Start is the block's first byte, and End the byte after its last.
	Start, End Position
}

// Position is one place in a document: a byte offset from 0, and a line and a
// column from 1.
type Position struct {
	Byte, Line, Column int
}

// ClaimChild is one block nested in a claimed block, as the frontend read
// it. Named children of one type have distinct names. Unlabeled children
// have empty names and may repeat; their position identifies them.
type ClaimChild struct {
	// Type is the child's type.
	Type string
	// Name is its label.
	Name string
	// Attributes holds the value of each attribute the child writes. An
	// attribute it leaves out has no entry.
	Attributes map[string]Value
	// At is where the child stands, as `<file>:<line>`.
	At string
	// Range is where the child stands; see [Claim.Range].
	Range Range
}

// Table is the identity read by the frontend for a table claim.
type Table struct {
	// Schema is the table's schema, or empty for none.
	Schema string
	// Name is the table's name.
	Name string
	// Struct is the Go struct name the frontend gives the table.
	Struct string
}

// Index is what the frontend read of an index an [IndexAttributes] claim is
// about.
type Index struct {
	// Table is the table the index is on, qualified as the frontend names
	// it.
	Table string
	// Type is the index's `type`, as written.
	Type string
	// Operator is the operator class the index names, as written.
	Operator string
	// Owned is what the frontend read of the block of an index whose type
	// the owner reads in place of the frontend (see [Extension.ReadsIndex]),
	// which the frontend built no index of. It is nil for any other index.
	Owned *OwnedIndex
}

// OwnedIndex is what the frontend read of an index block an owner reads in
// place of the frontend, beside the index's table, type and operator class.
type OwnedIndex struct {
	// Columns are the key columns, in order, and Include the columns the
	// index covers.
	Columns, Include []string
	// Unique marks a unique index.
	Unique bool
	// Comment is the index's comment.
	Comment string
}

// Request is every block of one document an owner's shapes matched, in the
// order the document holds them.
type Request struct {
	Claims []Claim
}

// Declaration is the owner's reading of one claim.
type Declaration struct {
	// Objects are the objects the block declares, each of one of the
	// extension's Kinds. The frontend adds them to the document and refuses
	// an object the document declares twice.
	Objects []schemaext.Object
	// TableSetting is a setting the block declares on the table its labels
	// name, such as a TimescaleDB hypertable, of one of the extension's
	// Kinds. The frontend attaches it once every table of the load is known,
	// so the block and the table may sit in different files of one schema
	// directory, and refuses a table the load does not declare and a second
	// setting of one table. Nil declares none.
	TableSetting schemaext.Value
	// TableSettingDialect is the dialect whose identifier rules match
	// TableSetting's labels with the tables of the load, such as "postgres"
	// for a hypertable, whose labels name a table in public when they name no
	// schema. Empty matches them under the rules the frontend gives a dialect
	// it does not model: names as written, and no default schema.
	TableSettingDialect string
	// Facets are settings of the claim's index, for an [IndexAttributes]
	// claim, or of its table, for an [InTable], [TableAttributes] or
	// [TablePlatform] claim. Each
	// facet has one of the extension's Kinds. RoutineAttributes,
	// MaterializedViewAttributes, ColumnAttributes and KeyAttributes attach facets to their
	// declared object.
	Facets schemaext.Facets
}

// Result is an owner's reading of a [Request].
type Result struct {
	// Declarations holds one declaration for each claim, in the request's
	// order.
	Declarations []Declaration
}

// ClaimError is an owner's refusal of one claim. The frontend reports Err
// positioned at the claim's block, as it reports a refusal of its own.
type ClaimError struct {
	// Claim is the refused claim's index in the request.
	Claim int
	// Err says why.
	Err error
}

// Error says why the claim was refused.
func (e *ClaimError) Error() string {
	return fmt.Sprintf("claim %d: %v", e.Claim, e.Err)
}

// Unwrap returns the reason.
func (e *ClaimError) Unwrap() error {
	return e.Err
}

// Decoder reads the claims of one document. An owner refuses a block it
// cannot read with a [ClaimError], and refuses the first such block of the
// request, so a document is refused where it is first wrong. It checks every
// claim on its own before it refuses one claim against another, such as two
// blocks that declare one object: that refusal names no single block, so
// the frontend reports it once its own checks of the whole document pass.
type Decoder interface {
	DecodeHCL(ctx context.Context, request Request) (Result, error)
}

// Extension is what one feature owner contributes to the HCL frontend.
type Extension struct {
	// Owner names the owner, as its provider ID does.
	Owner string
	// Kinds are the models the blocks declare and the claim covers. The
	// provider that registers the extension owns their desired codecs.
	Kinds []schemaext.Kind
	// Blocks are the shapes of the blocks the owner reads.
	Blocks []Block
	// Decoder reads the blocks. It is required with Blocks.
	Decoder Decoder
	// Header lists the kinds a document's `ptah:not-described` header may
	// name that the owner reads as limits on its own claim, rather than as
	// the common coverage vocabulary, such as a YDB coordination node the
	// document leaves unmanaged.
	Header []coverage.Kind
	// CapturedCoverage reports that the owner reads a document's captured
	// `ptah:feature-coverage` header: the exact claim an export wrote. A
	// document carrying one is refused unless an owner of the set reads it.
	CapturedCoverage bool
	// Coverage is the knowledge every HCL document holds about Kinds, such
	// as that a document without a synonym block describes a database
	// without a synonym. A document can mix block dialects, so the claim
	// holds for every document. It is handed the document's header entries
	// of the Header kinds, its captured header where CapturedCoverage is
	// set, and the objects the document declares. It is optional; without
	// it the owner claims nothing.
	Coverage func(request CoverageRequest) (schemaext.Coverage, error)
	// Encoder writes the objects of Kinds a document holds as blocks, for
	// the HCL writer; see [Set.Encode]. It is optional; without it the
	// writer reports an object of Kinds as one HCL does not represent.
	Encoder Encoder
	// Unrecorded are models whose not-described records an HCL document
	// cannot carry, such as a YDB secret a read could not inspect: no header
	// entry and no captured claim spells one. The writer reports such a
	// record, of an object the document does not hold, as a loss. The
	// provider that registers the extension owns their desired codecs.
	Unrecorded []schemaext.Kind
	// Split carries the owner's account of a document into every file a
	// writer cuts the document into; see [HeaderSplitter]. It is optional:
	// without it, a file carries the owner's Header entries as the document
	// wrote them and nothing else of the owner's.
	Split HeaderSplitter
	// ReadsIndex reports whether the owner reads a table's `index` block of
	// the type it writes in place of the frontend, such as an index kind the
	// owner models outside the common index. The frontend builds no index for
	// such a block and claims it for the owner with what it read of the block
	// (see [Index] and [Set.IndexShape]); the facets the owner returns belong
	// to the index's table. Nil reads none. It needs a Decoder.
	ReadsIndex func(indexType string) bool
}

// HeaderSplitter is an owner's part in cutting one HCL document into several
// files, each read on its own later: every file keeps the account the document
// gave of the owner's objects, so a file applied back to the database it was
// read from does not read the owner's unmanaged objects as absent.
type HeaderSplitter interface {
	// Recognizes reports whether the owner reads a `ptah:not-described`
	// entry of kind, so that every file carries the entry as the document
	// wrote it.
	Recognizes(kind coverage.Kind) bool
	// Restate returns the header lines that carry the owner's claim from the
	// bodies of the document's captured `ptah:feature-coverage` header, read
	// with the not-described entries the owner recognized, and none when the
	// document captured no claim of the owner's.
	Restate(captured []string, limits []coverage.Object) ([]string, error)
}

// CoverageRequest is what a document says to one owner's claim.
type CoverageRequest struct {
	// Limits are the header's `ptah:not-described` entries of the owner's
	// Header kinds, in the header's order.
	Limits []coverage.Object
	// Captured are the bodies of the document's `ptah:feature-coverage`
	// header comments, marker included, in order: text, which
	// schemaext.Registry.DecodeCoverageHeaderBodies decodes. Only an owner
	// that sets CapturedCoverage receives them.
	Captured []string
	// Declared are the objects the document declares, the owners' and the
	// frontend's, such as the policies whose tables a claim leaves to a
	// default.
	Declared schemaext.Objects
	// Matches are the claims the frontend made in the document, in its
	// order, which [Set.Coverage] reads to fill Claims. An owner reads
	// Claims.
	Matches []Match
	// Claims are the owner's claims of the document, as [Set.Decode] handed
	// them to its decoder, for an owner whose account of the document
	// depends on what the blocks write.
	Claims []Claim
}

// Set is the frozen collection of extensions one parse selects. The zero
// value is unselected and refused by the frontend; [None] selects no owner.
// A Set is safe for concurrent use.
type Set struct {
	selected   bool
	extensions []Extension
	// blocks holds the dialect routes and immutable shapes for each site
	// and block type.
	blocks  map[blockKey]*blockRoutes
	dialect string
}

type blockKey struct {
	site  Site
	block string
}

type blockRoutes struct {
	shapes    map[int]Block
	scopes    *targetscope.Routes
	universal int
}

// None returns a selected set without owners. A parse with it reads the
// frontend's own blocks alone.
func None() Set {
	return Set{selected: true}
}

// NewSet validates and freezes extensions. It refuses an extension without an
// owner, a model two extensions claim, a block without a known site, a type, a
// known naming or a decoder, an attribute without a name or a known kind, an
// attribute named twice or
// named as the naming's own, children or type declarations at unsupported
// sites, a child without a type, declared twice or under the name of the
// naming's schema or dialect, a child's non-column reference, an encoder without a model to encode, and a
// grant kind on a block that cannot name an object or on two block types.
// Shapes at one site may share a block type only with disjoint Dialects and
// at most one Unscoped reader. Unscoped requires a concrete dialect, which
// names the targets whose documents the shape also reads.
func NewSet(extensions ...Extension) (Set, error) {
	set := Set{selected: true, blocks: make(map[blockKey]*blockRoutes)}
	kinds := make(map[schemaext.Kind]string)
	grantKinds := make(map[string]string)
	for index, extension := range extensions {
		if strings.TrimSpace(extension.Owner) == "" {
			return Set{}, fmt.Errorf("HCL extension %d names no owner", index)
		}
		for _, kind := range extension.Kinds {
			if owner, claimed := kinds[kind]; claimed {
				return Set{}, fmt.Errorf("%w: model %q is claimed by %s and %s", schemaext.ErrDuplicate, kind, owner, extension.Owner)
			}
			kinds[kind] = extension.Owner
		}
		if len(extension.Blocks) > 0 && extension.Decoder == nil {
			return Set{}, fmt.Errorf("HCL extension of %s declares blocks without a decoder", extension.Owner)
		}
		if extension.Encoder != nil && len(extension.Kinds) == 0 {
			return Set{}, fmt.Errorf("HCL extension of %s declares an encoder without a model to encode", extension.Owner)
		}
		if extension.ReadsIndex != nil && extension.Decoder == nil {
			return Set{}, fmt.Errorf("HCL extension of %s reads index blocks without a decoder", extension.Owner)
		}
		blocks, err := set.claimBlocks(index, extension, grantKinds)
		if err != nil {
			return Set{}, err
		}
		extension.Kinds = slices.Clone(extension.Kinds)
		extension.Header = slices.Clone(extension.Header)
		extension.Unrecorded = slices.Clone(extension.Unrecorded)
		extension.Blocks = blocks
		set.extensions = append(set.extensions, extension)
	}
	return set, nil
}

// claimBlocks validates the blocks of the extension at index, routes each
// under its type and its aliases, and returns them copied, so a caller that
// changes its shapes after NewSet does not change the set. grantKinds holds the
// block type each grant kind of the set names so far.
func (s *Set) claimBlocks(index int, extension Extension, grantKinds map[string]string) ([]Block, error) {
	blocks := make([]Block, 0, len(extension.Blocks))
	for _, block := range extension.Blocks {
		if err := validateBlock(extension.Owner, block); err != nil {
			return nil, err
		}
		if kind := strings.ToUpper(block.GrantKind); kind != "" {
			if other, taken := grantKinds[kind]; taken && other != block.Type {
				return nil, fmt.Errorf("%w: HCL blocks %q and %q both name grant kind %q", schemaext.ErrDuplicate, other, block.Type, block.GrantKind)
			}
			grantKinds[kind] = block.Type
		}
		block.Attributes = slices.Clone(block.Attributes)
		block.Children = cloneChildren(block.Children)
		block.Dialects = slices.Clone(block.Dialects)
		block.Aliases = slices.Clone(block.Aliases)
		for _, label := range append([]string{block.Type}, block.Aliases...) {
			if err := s.claimBlock(index, extension.Owner, block, label); err != nil {
				return nil, err
			}
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

// cloneChildren copies children and the attributes of each, so a caller
// that changes its shapes after NewSet does not change the set.
func cloneChildren(children []Child) []Child {
	if children == nil {
		return nil
	}
	cloned := make([]Child, len(children))
	for i, child := range children {
		cloned[i] = Child{Type: child.Type, Unlabeled: child.Unlabeled, OptionalLabel: child.OptionalLabel, Attributes: slices.Clone(child.Attributes)}
	}
	return cloned
}

func validateBlock(owner string, block Block) error {
	if strings.TrimSpace(block.Type) == "" {
		return fmt.Errorf("HCL extension of %s declares a block without a type", owner)
	}
	if err := validateBlockScope(owner, block); err != nil {
		return err
	}
	if err := validateNaming(owner, block); err != nil {
		return err
	}
	if err := validateAliases(owner, block); err != nil {
		return err
	}
	if block.GrantKind != "" && (block.Site != TopLevel || block.Naming != SchemaAndName) {
		return fmt.Errorf("HCL %s block %q of %s names grant kind %q, which only a top-level block named by %s takes",
			block.Site, block.Type, owner, block.GrantKind, SchemaAndName)
	}
	names := map[string]bool{"schema": readsOwnSchema(block.Naming), "dialect": scopedBlock(block)}
	for _, attribute := range block.Attributes {
		if strings.TrimSpace(attribute.Name) == "" {
			return fmt.Errorf("HCL block %q of %s declares an attribute without a name", block.Type, owner)
		}
		if attribute.Name == "schema" && names["schema"] && NamesSchema(attribute) {
			// The naming's own schema, listed to be read as a reference.
			names[attribute.Name] = false
		}
		if names[attribute.Name] {
			return fmt.Errorf("%w: HCL block %q of %s declares attribute %q twice or as its naming's own",
				schemaext.ErrDuplicate, block.Type, owner, attribute.Name)
		}
		names[attribute.Name] = true
		if err := validateKind(owner, block.Type, attribute); err != nil {
			return err
		}
	}
	return validateChildren(owner, block)
}

// validateChildren refuses children or type declarations at unsupported sites,
// a child without a type, one declared twice or under the name
// of one of the block's attributes, and a child's attribute without a name,
// named twice, or of a kind a child does not take.
func validateChildren(owner string, block Block) error {
	if (block.Site != TopLevel && block.DeclaresType) || (block.Site != TopLevel && block.Site != InTable && len(block.Children) > 0) {
		return fmt.Errorf("HCL %s block %q of %s declares a type outside top level or children outside top level and in-table sites",
			block.Site, block.Type, owner)
	}
	// HCL tells `check = "..."` from `check "name" { ... }` by its syntax, so a
	// child may have the name of an attribute the block lists.
	taken := map[string]bool{"schema": readsOwnSchema(block.Naming), "dialect": scopedBlock(block)}
	for _, child := range block.Children {
		if strings.TrimSpace(child.Type) == "" {
			return fmt.Errorf("HCL block %q of %s declares a child without a type", block.Type, owner)
		}
		if taken[child.Type] {
			return fmt.Errorf("%w: HCL block %q of %s declares child %q twice or under a name the block has",
				schemaext.ErrDuplicate, block.Type, owner, child.Type)
		}
		taken[child.Type] = true
		label := block.Type + " " + child.Type
		names := make(map[string]bool, len(child.Attributes))
		for _, attribute := range child.Attributes {
			if strings.TrimSpace(attribute.Name) == "" {
				return fmt.Errorf("HCL block %q of %s declares an attribute without a name", label, owner)
			}
			if names[attribute.Name] {
				return fmt.Errorf("%w: HCL block %q of %s declares attribute %q twice", schemaext.ErrDuplicate, label, owner, attribute.Name)
			}
			names[attribute.Name] = true
			if (attribute.Kind == Ref || attribute.Kind == Refs) && attribute.Refers != "column" {
				return fmt.Errorf("HCL attribute %q of %s block %q is a %s, which a child does not take", attribute.Name, owner, label, attribute.Kind)
			}
			if err := validateKind(owner, label, attribute); err != nil {
				return err
			}
		}
	}
	return nil
}

// readsOwnSchema reports whether a naming reads a `schema` attribute of its
// own.
func readsOwnSchema(naming Naming) bool {
	return naming == SchemaAndName || naming == SchemaAndQualifiedName
}

// validateNaming refuses a site the frontend does not know, and a naming the
// site does not take: a block that adds attributes to one of the frontend's
// blocks has none, and a top-level block one of the namings.
func validateNaming(owner string, block Block) error {
	if types, phrase, found := extendedBlockTypes(block.Site); found {
		if !slices.Contains(types, block.Type) || block.Naming != "" {
			return fmt.Errorf("HCL %s block of %s must be %s with no naming", block.Site, owner, phrase)
		}
		return nil
	}
	switch block.Site {
	case TopLevel:
		return validateTopLevelNaming(owner, block)
	case InTable:
		if block.Naming != "" {
			return fmt.Errorf("HCL %s block %q of %s takes no naming", block.Site, block.Type, owner)
		}
	case TablePlatform:
		if block.Naming != "" || slices.ContainsFunc(block.Attributes, func(attribute Attribute) bool { return attribute.Kind != String }) {
			return fmt.Errorf("HCL %s block %q of %s takes no naming, and its overrides are strings", block.Site, block.Type, owner)
		}
	default:
		return fmt.Errorf("HCL block %q of %s names unknown site %q", block.Type, owner, block.Site)
	}
	return nil
}

// extendedBlockTypes reports, for a site that adds attributes to one of the
// frontend's own blocks, the block types the site takes and the phrase a
// refusal names them with. found is false for every other site.
func extendedBlockTypes(site Site) (types []string, phrase string, found bool) {
	switch site {
	case IndexAttributes:
		return []string{"index"}, `of type "index"`, true
	case KeyAttributes:
		return []string{"primary_key", "unique", "constraint"}, "a primary_key, unique, or constraint", true
	case TableAttributes:
		return []string{"table"}, "a table", true
	case RoutineAttributes:
		return []string{"function", "procedure"}, "a function or procedure", true
	case MaterializedViewAttributes:
		return []string{"materialized"}, "materialized", true
	case ColumnAttributes:
		return []string{"column"}, "a column", true
	default:
		return nil, "", false
	}
}

// validateAliases refuses an alias outside a [TablePlatform] block, an empty
// one, one written twice and one that repeats the block's type.
func validateAliases(owner string, block Block) error {
	if len(block.Aliases) > 0 && block.Site != TablePlatform {
		return fmt.Errorf("HCL %s block %q of %s has aliases, which only a %s block takes", block.Site, block.Type, owner, TablePlatform)
	}
	for i, alias := range block.Aliases {
		if strings.TrimSpace(alias) == "" || alias == block.Type || slices.Contains(block.Aliases[:i], alias) {
			return fmt.Errorf("HCL %s block %q of %s has an alias that is empty, written twice or its own type", block.Site, block.Type, owner)
		}
	}
	return nil
}

func validateTopLevelNaming(owner string, block Block) error {
	if block.Naming == Unlabeled && block.DeclaresType {
		return fmt.Errorf("HCL block %q of %s cannot declare a type without labels", block.Type, owner)
	}
	if block.Naming != SchemaAndName && block.Naming != SchemaAndQualifiedName && block.Naming != JoinedName && block.Naming != Unlabeled {
		return fmt.Errorf("HCL block %q of %s names unknown naming %q", block.Type, owner, block.Naming)
	}
	return nil
}

// validateKind refuses an unknown kind, a reference without the type it
// refers to, and a type to refer to on another kind. block names the block in
// the refusal.
func validateKind(owner, block string, attribute Attribute) error {
	if attribute.Optional && attribute.Kind != Ref {
		return fmt.Errorf("HCL attribute %q of %s block %q is a %s, and only a reference is made optional", attribute.Name, owner, block, attribute.Kind)
	}
	switch attribute.Kind {
	case String, Text, TextList, Bool, Number, SQL, TypeName:
		if attribute.Refers != "" {
			return fmt.Errorf("HCL attribute %q of %s block %q is a %s and refers to nothing", attribute.Name, owner, block, attribute.Kind)
		}
	case Ref, Refs:
		if strings.TrimSpace(attribute.Refers) == "" {
			return fmt.Errorf("HCL attribute %q of %s block %q is a %s and names no type it refers to", attribute.Name, owner, block, attribute.Kind)
		}
	default:
		return fmt.Errorf("HCL attribute %q of %s block %q names unknown kind %q", attribute.Name, owner, block, attribute.Kind)
	}
	return nil
}

// NamesSchema reports whether attribute is a [Ref] to a `schema`, which a
// [SchemaAndName] block may list as its naming's own `schema`.
func NamesSchema(attribute Attribute) bool {
	return attribute.Kind == Ref && attribute.Refers == "schema"
}

// Selected reports whether the set was built by [NewSet] or [None].
func (s Set) Selected() bool {
	return s.selected
}

// GrantBlock returns the type of the top-level block that declares objects of
// kind, a kind a grant names, such as COORDINATION NODE, and false when no
// selected owner's block declares one; see [Block.GrantKind]. A `permission`
// or `revoke` block names such an object as `for = <type>.<schema>.<name>`.
// The kind is matched without regard to case.
func (s Set) GrantBlock(kind string) (string, bool) {
	var types []string
	for key, routes := range s.blocks {
		if key.site != TopLevel {
			continue
		}
		for _, shape := range routes.shapes {
			if shape.GrantKind != "" && strings.EqualFold(shape.GrantKind, strings.TrimSpace(kind)) {
				types = append(types, key.block)
				break
			}
		}
	}
	if len(types) == 0 {
		return "", false
	}
	return slices.Min(types), true
}

// Shape is the shape of a block an extension of the set reads.
type Shape struct {
	// Block is the block's shape.
	Block     Block
	extension int
	dialect   string
}

// Lookup returns the shape of the block of type an extension reads at site,
// and false when no extension reads it for the view's default dialect.
// ForDialect selects that default; a fresh set selects unscoped blocks.
func (s Set) Lookup(site Site, block string) (Shape, bool) {
	routes, ok := s.blocks[blockKey{site: site, block: block}]
	if !ok {
		return Shape{}, false
	}
	index, found := routes.owner(s.dialect)
	if !found {
		return Shape{}, false
	}
	return Shape{Block: routes.shapes[index], extension: index, dialect: s.dialect}, true
}

// IndexShape returns the shape the frontend claims a table's `index` block of
// indexType with, for the owner that reads such a block in place of the
// frontend (see [Extension.ReadsIndex]): the owner's [IndexAttributes] shape
// of the block, which names the attributes it adds to it, or one that adds
// none where the owner has no such shape. It returns false when no owner
// reads the type, and an error when two owners do.
func (s Set) IndexShape(indexType string) (Shape, bool, error) {
	found := -1
	for index, extension := range s.extensions {
		if extension.ReadsIndex == nil || !extension.ReadsIndex(indexType) {
			continue
		}
		if found >= 0 {
			return Shape{}, false, fmt.Errorf("%w: an index of type %q is read by %s and %s", schemaext.ErrDuplicate, indexType,
				s.extensions[found].Owner, extension.Owner)
		}
		found = index
	}
	if found < 0 {
		return Shape{}, false, nil
	}
	if routes, ok := s.blocks[blockKey{site: IndexAttributes, block: "index"}]; ok {
		if index, owned := routes.owner(s.dialect); owned && index == found {
			return Shape{Block: routes.shapes[index], extension: index, dialect: s.dialect}, true, nil
		}
	}
	return Shape{Block: Block{Site: IndexAttributes, Type: "index"}, extension: found, dialect: s.dialect}, true, nil
}

// Match is a claim the frontend made for a shape the set returned.
type Match struct {
	// Shape is the shape [Set.Lookup] returned.
	Shape Shape
	// Claim is what the frontend read from the block.
	Claim Claim
}

// Decode hands each extension the claims its shapes matched, in one call per
// extension and in the order of matches, and returns the declarations in the
// order of matches. A decoder that fails, or answers with another number of
// declarations than it was given claims, fails the decode. A [ClaimError] a
// decoder returns is returned with Claim rewritten to the claim's index in
// matches. Of the refusals of several decoders, the [ClaimError] of the
// earliest claim is returned, and a refusal that is no ClaimError only where
// no decoder refused a claim.
func (s Set) Decode(ctx context.Context, matches []Match) ([]Declaration, error) {
	declarations := make([]Declaration, len(matches))
	positions := make(map[int][]int)
	var order []int
	for position, match := range matches {
		if _, seen := positions[match.Shape.extension]; !seen {
			order = append(order, match.Shape.extension)
		}
		positions[match.Shape.extension] = append(positions[match.Shape.extension], position)
	}
	var earliest *ClaimError
	var unpositioned error
	for _, index := range order {
		extension := s.extensions[index]
		request := Request{Claims: make([]Claim, 0, len(positions[index]))}
		for _, position := range positions[index] {
			claim := matches[position].Claim
			claim.Dialect = matches[position].Shape.dialect
			claim.Site = matches[position].Shape.Block.Site
			request.Claims = append(request.Claims, claim)
		}
		result, err := extension.Decoder.DecodeHCL(ctx, request)
		if refused, ok := errors.AsType[*ClaimError](err); ok && refused.Claim >= 0 && refused.Claim < len(request.Claims) {
			// Another owner may refuse a claim the document holds earlier,
			// and the document is refused where it is first wrong.
			if claim := positions[index][refused.Claim]; earliest == nil || claim < earliest.Claim {
				earliest = &ClaimError{Claim: claim, Err: refused.Err}
			}
			continue
		}
		if err != nil {
			// A refusal that names no claim yields to one that does: the
			// document is refused where it is first wrong, and the first
			// refusal of a claim is earlier than one of the document as a
			// whole.
			if unpositioned == nil {
				unpositioned = err
			}
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(result.Declarations) != len(request.Claims) {
			return nil, fmt.Errorf("%w: HCL decoder of %s answered %d claims with %d declarations",
				schemaext.ErrInvalidValue, extension.Owner, len(request.Claims), len(result.Declarations))
		}
		for i, position := range positions[index] {
			if err := checkDeclaration(extension, result.Declarations[i]); err != nil {
				return nil, err
			}
			declarations[position] = result.Declarations[i]
		}
	}
	if earliest != nil {
		return nil, earliest
	}
	if unpositioned != nil {
		return nil, unpositioned
	}
	return declarations, nil
}

// checkDeclaration refuses a declaration of a model the extension does not
// claim.
func checkDeclaration(extension Extension, declaration Declaration) error {
	kinds := make([]schemaext.Kind, 0, len(declaration.Objects)+1)
	for _, object := range declaration.Objects {
		kinds = append(kinds, schemaext.Kind(object.Ref.Kind))
	}
	if declaration.TableSetting != nil {
		kinds = append(kinds, declaration.TableSetting.Kind())
	}
	kinds = append(kinds, declaration.Facets.Kinds()...)
	for _, kind := range kinds {
		if !slices.Contains(extension.Kinds, kind) {
			return fmt.Errorf("%w: HCL decoder of %s answered a model of kind %q, which its extension does not declare",
				schemaext.ErrInvalidValue, extension.Owner, kind)
		}
	}
	return nil
}

// Coverage combines the claims of every extension of the set. document is
// what the whole document says: every header entry an owner reads, the
// captured header and the declared objects. Each extension is handed the
// entries of the kinds it reads, the captured header where it reads one, and
// the declared objects. A set without a claim has none. An extension's error
// is returned as it is.
func (s Set) Coverage(document CoverageRequest) (schemaext.Coverage, error) {
	var combined schemaext.Coverage
	for index, extension := range s.extensions {
		if extension.Coverage == nil {
			continue
		}
		request := CoverageRequest{Declared: document.Declared}
		for _, entry := range document.Limits {
			if containsKind(extension.Header, entry.Kind) {
				request.Limits = append(request.Limits, entry)
			}
		}
		for _, match := range document.Matches {
			if match.Shape.extension == index && match.Shape.Block.Type != "" {
				claim := match.Claim
				claim.Dialect, claim.Site = match.Shape.dialect, match.Shape.Block.Site
				request.Claims = append(request.Claims, claim)
			}
		}
		if extension.CapturedCoverage {
			request.Captured = slices.Clone(document.Captured)
		}
		// An owner's refusal is the reader's refusal of the document, in the
		// owner's words, so it is not wrapped.
		claim, err := extension.Coverage(request)
		if err != nil {
			return schemaext.Coverage{}, err
		}
		if combined, err = combined.Combine(claim); err != nil {
			return schemaext.Coverage{}, err
		}
	}
	return combined, nil
}

// ReadsHeader reports whether an extension of the set reads a header entry of
// kind as a limit on its own claim; see [Extension.Header].
func (s Set) ReadsHeader(kind coverage.Kind) bool {
	return slices.ContainsFunc(s.extensions, func(extension Extension) bool { return containsKind(extension.Header, kind) })
}

// SplitRecognizes reports whether an extension of the set reads a
// `ptah:not-described` entry of kind when a writer cuts a document into files:
// as a limit on its own claim (see [Extension.Header]), or through its
// splitter (see [HeaderSplitter.Recognizes]).
func (s Set) SplitRecognizes(kind coverage.Kind) bool {
	return s.ReadsHeader(kind) || slices.ContainsFunc(s.extensions, func(extension Extension) bool {
		return extension.Split != nil && extension.Split.Recognizes(kind)
	})
}

// SplitRestate returns, in extension order, the header lines each extension's
// splitter restates from the bodies of a document's captured coverage header;
// see [HeaderSplitter.Restate]. Each splitter is handed the entries of limits
// it recognizes. An owner's refusal is returned in the owner's words.
func (s Set) SplitRestate(captured []string, limits []coverage.Object) ([]string, error) {
	var lines []string
	for _, extension := range s.extensions {
		if extension.Split == nil {
			continue
		}
		recognized := slices.DeleteFunc(slices.Clone(limits), func(object coverage.Object) bool { return !extension.Split.Recognizes(object.Kind) })
		restated, err := extension.Split.Restate(slices.Clone(captured), recognized)
		if err != nil {
			return nil, err
		}
		lines = append(lines, restated...)
	}
	return lines, nil
}

// Unrecorded reports whether an extension of the set says an HCL document
// cannot carry a not-described record of kind; see [Extension.Unrecorded].
func (s Set) Unrecorded(kind schemaext.Kind) bool {
	return slices.ContainsFunc(s.extensions, func(extension Extension) bool { return slices.Contains(extension.Unrecorded, kind) })
}

// ReadsCapturedCoverage reports whether an extension of the set reads a
// captured feature coverage header; see [Extension.CapturedCoverage].
func (s Set) ReadsCapturedCoverage() bool {
	return slices.ContainsFunc(s.extensions, func(extension Extension) bool { return extension.CapturedCoverage })
}

// containsKind compares kinds as a header spells them, ignoring case and
// surrounding space. It lowers both rather than folding them, as core/sqlext
// does: [strings.EqualFold] also matches U+017F to "s".
func containsKind(kinds []coverage.Kind, kind coverage.Kind) bool {
	want := strings.ToLower(strings.TrimSpace(string(kind)))
	return slices.ContainsFunc(kinds, func(candidate coverage.Kind) bool {
		return strings.ToLower(strings.TrimSpace(string(candidate))) == want
	})
}

// Runtime supplies the HCL extensions of one explicit provider selection, so
// a caller parses HCL with the owners it renders and compares with.
// *ptah.run/engine.Runtime implements it.
type Runtime interface {
	HCL() Set
}
