package hclext

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Encoder writes the objects of an extension's Kinds a document holds as
// blocks for the HCL writer. It returns data and never HCL text: the writer
// quotes every value, writes every reference and places every block, so a
// document keeps one syntax whichever owner a block of it is.
type Encoder interface {
	EncodeHCL(ctx context.Context, request EncodeRequest) (EncodeResult, error)
}

// EncodeRequest is what one document holds of an extension's Kinds.
type EncodeRequest struct {
	// Objects are the document's objects of the extension's Kinds, in the
	// order of their identities.
	Objects []schemaext.Object
	// Tables are the document's tables that hold a facet of the extension's
	// Kinds, each with those facets alone, in the document's order.
	Tables []TableFacets
	// Columns, Indexes and Keys are the column, index, and primary key and
	// constraint blocks the writer writes that hold a facet of the
	// extension's Kinds, each with those facets alone, in the order the
	// writer writes them.
	Columns []SlotFacets
	Indexes []SlotFacets
	Keys    []SlotFacets
	// Routines are function and procedure blocks carrying owner facets.
	Routines []SlotFacets
	// MaterializedViews are materialized blocks carrying owner facets.
	MaterializedViews []SlotFacets
	// Coverage is what the document knows of the extension's Kinds, such
	// as a limit the format may have no spelling for.
	Coverage schemaext.Coverage
	// NotDescribed is what the document's header records as not described,
	// the `ptah:not-described` entries a reader of the document reads back.
	// An owner whose model the description did not inspect as a whole may
	// leave the model's blocks out only where this record names its kind:
	// without it, a document that declares no such block claims there are
	// none.
	NotDescribed coverage.Set
	// Target is the one target the document is written for, such as
	// "oracle", or empty for a document written for none. A scoped block
	// whose dialect would be Target is written without one: a reader of the
	// document for that target selects the same shape, so the attribute
	// would only restate the target.
	Target string
}

// SlotKind is the kind of one of the writer's own blocks an owner adds to.
type SlotKind string

const (
	// SlotTable is a table block.
	SlotTable SlotKind = "table"
	// SlotColumn is a column block of a table.
	SlotColumn SlotKind = "column"
	// SlotIndex is an index block of a table.
	SlotIndex SlotKind = "index"
	// SlotKey is a table's primary key, or a constraint of it.
	SlotKey SlotKind = "key"
	// SlotFunction is a function block.
	SlotFunction SlotKind = "function"
	// SlotProcedure is a procedure block.
	SlotProcedure SlotKind = "procedure"
	// SlotMaterializedView is a materialized view block.
	SlotMaterializedView SlotKind = "materialized"
)

// Slot names one of the writer's own blocks: a table, or a column, an index,
// the primary key or a constraint of one, a routine, or a materialized view. It is comparable, and two blocks of
// one document do not share one.
type Slot struct {
	// Kind is the kind of block.
	Kind SlotKind
	// Table is the table the block is, or is in, as the writer names it.
	Table Table
	// Name is the name of a column, index, constraint, routine, or materialized view, and empty for a
	// table, a primary key and a constraint without a name.
	Name string
	// Parameters distinguishes overloaded routine blocks. Other kinds leave it empty.
	Parameters string
	// Primary marks a table's primary key, a [SlotKey] without a name.
	Primary bool
}

// KeyContext carries the common definition beside a key's owned settings.
// Type names the constraint kind and Columns are logical local column names.
// Each encoder receives independent columns. No context means unknown facts.
type KeyContext struct {
	Type    string
	Columns []string
}

// SlotFacets is one of the writer's own blocks and facets it holds.
type SlotFacets struct {
	// Key holds a common constraint definition for a SlotKey, or nil.
	Key *KeyContext
	// Slot is the block.
	Slot Slot
	// Facets are the facets.
	Facets schemaext.Facets
}

// SlotAttributes is what an owner adds to one of the writer's own blocks it
// was handed: attributes it writes there, and losses the block cannot say.
type SlotAttributes struct {
	// Slot is the block.
	Slot Slot
	// Attributes are written into the block. The writer places an attribute
	// whose name the Atlas layout fixes where that layout puts it, such as a
	// table's `engine` first and its `charset` after its names. A table's
	// `engine` takes the place of the engine the common model holds. An index
	// writes any other attribute after its `include`, in the owner's order,
	// and refuses one it writes itself, such as `columns`. Any other block
	// refuses an attribute it has no place for.
	Attributes []EncodedAttribute
	// Overrides are what the owner writes in a table's `platform` blocks, as
	// the frontend reads them at [TablePlatform]. Only a [SlotTable] takes
	// them. The writer writes them among the table's other `platform` blocks,
	// by label and key in the order it writes its own, and refuses one whose
	// label and key the table's own overrides hold.
	Overrides []PlatformOverride
	// Losses are what the document cannot say about the block's object. The
	// writer reports each where it writes the block, at the path it names the
	// block with in its own diagnostics, such as `indexes["t"]["i"]`: the
	// block is the writer's, and so is its name.
	Losses []string
}

// PlatformOverride is one `override` of a table's `platform` block an owner
// writes.
type PlatformOverride struct {
	// Platform is the block's label: the Type of one of the owner's
	// [TablePlatform] shapes.
	Platform string
	// Key is the override's label, one of the shape's attributes, and Value
	// its value.
	Key, Value string
}

// TableFacets is a table of a document and facets it holds.
type TableFacets struct {
	// Table is the table, as the writer names it.
	Table Table
	// Facets are the facets.
	Facets schemaext.Facets
}

// EncodeResult is an owner's writing of an [EncodeRequest].
type EncodeResult struct {
	// Blocks are the blocks the owner writes.
	Blocks []EncodedBlock
	// Header are lines the owner writes in the document's header comment,
	// after the document's `ptah:not-described` entries, each as one `// `
	// line, such as the captured `ptah:feature-coverage` claim the owner
	// reads back. A line holds no line break.
	Header []string
	// Attributes are what the owner adds to the writer's own blocks, one
	// entry for each block.
	Attributes []SlotAttributes
	// Indexes are the indexes the owner writes as a table's `index` block,
	// for an index type it reads in place of the frontend (see
	// [Extension.ReadsIndex]).
	Indexes []EncodedIndex
}

// EncodedIndex is an index an owner writes as the `index` block of a table,
// which the writer writes among the table's own indexes, by name, as it
// writes an index of the common model, with the owner's attributes where it
// writes an owner's attributes of an index.
type EncodedIndex struct {
	// Table is the table the index is on: one of the request's tables.
	Table Table
	// Name is the index's name, unique among the table's indexes.
	Name string
	// Type is the index's type, one the owner reads.
	Type string
	// Columns are the key columns, in order, and Include the columns the
	// index covers.
	Columns, Include []string
	// Unique marks a unique index.
	Unique bool
	// Comment and Ops are the index's comment and operator class, or empty.
	Comment, Ops string
	// Attributes are the attributes the owner adds to the block, in order:
	// those of its [IndexAttributes] shape of the block.
	Attributes []EncodedAttribute
}

// Placement is where among the writer's own blocks an encoded block stands.
// Within one placement the writer orders blocks by type, schema, scope and
// name, so the order of a document does not depend on the order owners were
// registered in.
type Placement string

const (
	// BeforeTypes places a block before the types and the tables, among the
	// blocks the rest of a document may depend on, such as an extension that
	// supplies a type.
	BeforeTypes Placement = "before-types"
	// UserTypes places a block among the types a document declares, after
	// the sequences and before the enums, such as a PostgreSQL domain. The
	// writer orders the type blocks it writes itself among the owners' by
	// the same rule: by type, schema and name.
	UserTypes Placement = "user-types"
	// AfterTables places a block after the tables: a block that stands for
	// a table or is attached to one comes after the structure it points at.
	AfterTables Placement = "after-tables"
	// AfterTriggers places a block after the triggers, where the writer's
	// own access-control blocks begin, such as a row-security policy.
	AfterTriggers Placement = "after-triggers"
	// WithinTable places a block inside the table [EncodedBlock.Table]
	// names, after the table's own attributes and before its columns, as a
	// block the frontend reads at the [InTable] site. Such a block takes no
	// label.
	WithinTable Placement = "within-table"
)

// EncodedBlock is one top-level block or table child an owner writes.
type EncodedBlock struct {
	// Dialect selects the block's reader independently of the caller's
	// target. Set.Encode fills it for scoped shapes, using their first
	// dialect when the encoder leaves it empty, except for a shape that also
	// reads unscoped declarations, whose blocks it leaves without one. It
	// also leaves it empty where it would be the request's
	// [EncodeRequest.Target]. The writer emits it as a dialect attribute. It
	// is not the object's target scope.
	Dialect string
	// Type is the block's type, such as "synonym".
	Type string
	// Placement is where the block stands.
	Placement Placement
	// Schema is the block's schema, written as its `schema` reference. What
	// it means, and so how the writer writes it, is SchemaRole.
	Schema string
	// SchemaRole says what Schema is: the namespace the block's object is in
	// by default.
	SchemaRole SchemaRole
	// Unlabeled writes a top-level block without a label. Name must be empty.
	// Its registered reader must use [Unlabeled] naming.
	Unlabeled bool
	// Name is the block's label. A block [WithinTable] or Unlabeled has none.
	Name string
	// Scope is the name of the object the block's object is named inside,
	// such as the table of a policy; the writer orders blocks by it before
	// the name, and writes nothing for it.
	Scope string
	// Table is the table a [WithinTable] block stands in. Placement matches
	// Schema and Name; Struct records source metadata and does not affect it.
	Table *Table
	// Attributes are the attributes the block writes, in order. An attribute
	// the owner leaves out is not written.
	Attributes []EncodedAttribute
	// Children are blocks nested in the block, one level deep, such as the
	// fields of a composite type. The writer writes them after the
	// attributes, in the owner's order, and never sorts them. Top-level
	// blocks and blocks WithinTable take children.
	Children []EncodedChild
	// Path names the block in a diagnostic: the writer reports Losses at it,
	// and the Atlas-compatible surface's decision to leave the block out. It
	// is the owner's display path, such as `rls_policies.users.tenant`, and
	// not an identity: nothing parses it.
	Path string
	// Losses are what the document cannot say about the block's object. The
	// writer reports each at Path, where the block stands, before the block.
	Losses []string
	// Unwritten leaves the block out, and only its Losses are reported: an
	// object the format cannot spell at all.
	Unwritten bool
	// Provides are names of objects the block's object supplies, such as an
	// extension's types and functions. The Atlas-compatible surface keeps a
	// block it would leave out when the document names one of them.
	Provides []string
	// References are SQL identifiers used by this block, including names in
	// string-valued attributes. Surviving table children retain the extension
	// that supplies one of these names. The writer does not emit this metadata.
	References []string
	// Object is the object the block writes, and Targets the targets reading
	// the block back binds that object to. An object whose declared target
	// scope is exactly Targets keeps its scope through the document; the
	// writer reports any other scope as one HCL does not represent.
	Object  objectidentity.ID
	Targets []string
}

// EncodedChild is a block nested in an [EncodedBlock]. It writes its
// attributes in order. Named children of one type have distinct names;
// unlabeled children may repeat and keep their order.
type EncodedChild struct {
	// Unlabeled writes no label and requires Name to be empty.
	Unlabeled bool
	// Type is the child's type, such as "field".
	Type string
	// Name is its label.
	Name string
	// Attributes are the attributes it writes, of the kinds a block's take.
	Attributes []EncodedAttribute
}

// SchemaRole is what an encoded block's schema means.
type SchemaRole string

const (
	// SchemaNamespace is the schema the object is in. The writer writes an empty
	// one, of a blank one, of an inspected document as the document's
	// default schema.
	SchemaNamespace SchemaRole = ""
	// SchemaAddress is a schema whose absence is an address of its own, such as a
	// SQL Server extended property of the database. The writer leaves a
	// blank one out.
	SchemaAddress SchemaRole = "address"
	// SchemaPlacement is where the object is installed rather than a namespace of
	// its name, such as an extension's schema. Only an empty one takes an
	// inspected document's default; a schema the target owns is written as
	// a string, so the document declares no schema block for it; and the
	// writer orders the block without it, since it is no part of the
	// object's identity.
	SchemaPlacement SchemaRole = "placement"
)

// EncodedAttribute is one attribute an encoded block writes.
type EncodedAttribute struct {
	// Name is the attribute's name.
	Name string
	// Value is its value. The writer quotes a [String], writes a [Bool] and
	// a [Number] bare, writes [SQL] text as `sql("<text>")`, writes a [Ref] to
	// a table as the reference the document resolves, and writes a [Refs]
	// list element by element: a role it declares as `role.<name>`, any other
	// role and an element of no Kind, such as a role keyword, as a string.
	Value Value
}

// Encodes reports whether an extension of the set writes objects of kind.
func (s Set) Encodes(kind schemaext.Kind) bool {
	return slices.ContainsFunc(s.extensions, func(extension Extension) bool {
		return extension.Encoder != nil && slices.Contains(extension.Kinds, kind)
	})
}

// Encode hands each extension that has an [Encoder] what document holds of
// its Kinds -- the objects, the facets of the writer's blocks and the
// coverage -- in one call per extension, also when the document holds none of
// them, since an owner may refuse a coverage record it cannot write. It
// returns every block and every attribute of the writer's blocks they write,
// extension by extension. The header lines are returned in the order of the
// extensions.
//
// It refuses a block without a type or a known placement, a top-level block
// without a name that is not [EncodedBlock.Unlabeled], and a block
// [WithinTable] with one. It refuses an attribute without a name, written
// twice or with a value the writer cannot write, on a block, on a child and
// on an index alike. It refuses a child without a type, one without a name that
// is not Unlabeled, and two children of one type and name. It refuses a block
// that writes an object of a kind its extension does not claim, a header line
// that is empty or holds a line break, attributes for a block of the writer's
// the extension was not handed or written for one block twice, and an attribute
// two extensions write to one block. It refuses an index at a table the
// extension was not handed, without a name or a column, written twice, or of a
// type or with an attribute the extension does not read. It refuses a platform
// override of a block that is no table, under a label and key no
// [TablePlatform] shape of the extension takes, or twice: a label has one
// owner, so no other extension writes the override.
//
// An encoder's own error is returned as it is: it refuses the document, as a
// value the owner cannot write would otherwise be written wrong.
func (s Set) Encode(ctx context.Context, document EncodeRequest) (EncodeResult, error) {
	var encoded EncodeResult
	writers := make(map[slotAttribute]string)
	for index, extension := range s.extensions {
		if extension.Encoder == nil {
			continue
		}
		request := extension.selectRequest(document)
		result, err := extension.Encoder.EncodeHCL(ctx, request)
		if err != nil {
			return EncodeResult{}, err
		}
		if err := ctx.Err(); err != nil {
			return EncodeResult{}, err
		}
		result.Blocks = slices.Clone(result.Blocks)
		if err := s.bindEncodedDialects(index, result.Blocks, document.Target); err != nil {
			return EncodeResult{}, err
		}
		handed := request.handed()
		if err := checkEncodeResult(extension, handed, result); err != nil {
			return EncodeResult{}, err
		}
		if err := claimSlotAttributes(writers, extension, result.Attributes); err != nil {
			return EncodeResult{}, err
		}
		if err := s.checkEncodedIndexes(index, handed, result.Indexes); err != nil {
			return EncodeResult{}, err
		}
		encoded.Indexes = append(encoded.Indexes, result.Indexes...)
		encoded.Blocks = append(encoded.Blocks, result.Blocks...)
		encoded.Header = append(encoded.Header, result.Header...)
		encoded.Attributes = append(encoded.Attributes, result.Attributes...)
	}
	return encoded, nil
}

// checkEncodedIndexes refuses an index the extension at index writes at a
// table the request does not hold, without a name or a column, twice at one
// table, of a type the extension does not read, or with an attribute its
// shape of the index block does not name or the writer cannot write.
func (s Set) checkEncodedIndexes(index int, handed handedSlots, indexes []EncodedIndex) error {
	extension := s.extensions[index]
	var names []string
	if routes, ok := s.blocks[blockKey{site: IndexAttributes, block: "index"}]; ok {
		if shape, owned := routes.shapes[index]; owned {
			for _, attribute := range shape.Attributes {
				names = append(names, attribute.Name)
			}
		}
	}
	written := make(map[[3]string]bool, len(indexes))
	for _, encoded := range indexes {
		key := [3]string{encoded.Table.Schema, encoded.Table.Name, encoded.Name}
		if !handed.tables[encoded.Table] || strings.TrimSpace(encoded.Name) == "" || len(encoded.Columns) == 0 || written[key] || extension.ReadsIndex == nil ||
			!extension.ReadsIndex(encoded.Type) {
			return fmt.Errorf("%w: HCL encoder of %s wrote index %q of type %q at a table it was not handed, without a column, twice or of a type it does not read",
				schemaext.ErrInvalidValue, extension.Owner, encoded.Name, encoded.Type)
		}
		written[key] = true
		for i, attribute := range encoded.Attributes {
			if !slices.Contains(names, attribute.Name) || slices.ContainsFunc(encoded.Attributes[:i], func(other EncodedAttribute) bool { return other.Name == attribute.Name }) {
				return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of index %q twice or as one its index shape does not name",
					schemaext.ErrInvalidValue, extension.Owner, attribute.Name, encoded.Name)
			}
			if !writable(attribute.Value) {
				return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of index %q as %q, which the writer cannot write",
					schemaext.ErrInvalidValue, extension.Owner, attribute.Name, encoded.Name, attribute.Value.Kind)
			}
		}
	}
	return nil
}

// slotAttribute is one attribute of one of the writer's blocks.
type slotAttribute struct {
	slot Slot
	name string
}

// claimSlotAttributes records which extension writes each attribute of the
// writer's blocks, and refuses one another extension already writes.
func claimSlotAttributes(writers map[slotAttribute]string, extension Extension, slots []SlotAttributes) error {
	for _, slot := range slots {
		for _, attribute := range slot.Attributes {
			key := slotAttribute{slot: slot.Slot, name: attribute.Name}
			if owner, found := writers[key]; found {
				return fmt.Errorf("%w: HCL encoders of %s and %s both write attribute %q of %s",
					schemaext.ErrDuplicate, owner, extension.Owner, attribute.Name, slot.Slot)
			}
			writers[key] = extension.Owner
		}
	}
	return nil
}

// String names the block for a diagnostic, such as `index "i" of table
// "public.t"`.
func (s Slot) String() string {
	table := s.Table.Name
	if s.Table.Schema != "" {
		table = s.Table.Schema + "." + s.Table.Name
	}
	switch {
	case s.Kind == SlotTable:
		return fmt.Sprintf("table %q", table)
	case s.Kind == SlotFunction || s.Kind == SlotProcedure:
		return fmt.Sprintf("%s %s(%s)", s.Kind, s.Name, s.Parameters)
	case s.Kind == SlotMaterializedView:
		return fmt.Sprintf("materialized view %q", s.Name)
	case s.Primary:
		return fmt.Sprintf("the primary key of table %q", table)
	default:
		return fmt.Sprintf("%s %q of table %q", s.Kind, s.Name, table)
	}
}

// selectRequest is what document holds of the extension's Kinds: its objects,
// its tables with those facets alone, and its coverage of them.
func (e Extension) selectRequest(document EncodeRequest) EncodeRequest {
	request := EncodeRequest{Coverage: document.Coverage.SelectKinds(e.Kinds), NotDescribed: document.NotDescribed, Target: document.Target}
	for _, object := range document.Objects {
		if slices.Contains(e.Kinds, schemaext.Kind(object.Ref.Kind)) {
			request.Objects = append(request.Objects, object)
		}
	}
	for _, table := range document.Tables {
		if facets := e.selectFacets(table.Facets); facets.Len() > 0 {
			request.Tables = append(request.Tables, TableFacets{Table: table.Table, Facets: facets})
		}
	}
	request.Columns = e.selectSlots(document.Columns)
	request.Indexes = e.selectSlots(document.Indexes)
	request.Keys = e.selectSlots(document.Keys)
	request.Routines = e.selectSlots(document.Routines)
	request.MaterializedViews = e.selectSlots(document.MaterializedViews)
	return request
}

// selectSlots are the slots that hold a facet of the extension's Kinds, each
// with those facets alone.
func (e Extension) selectSlots(slots []SlotFacets) []SlotFacets {
	var selected []SlotFacets
	for _, slot := range slots {
		if facets := e.selectFacets(slot.Facets); facets.Len() > 0 {
			selectedSlot := SlotFacets{Slot: slot.Slot, Facets: facets}
			if slot.Key != nil {
				selectedSlot.Key = &KeyContext{Type: slot.Key.Type, Columns: slices.Clone(slot.Key.Columns)}
			}
			selected = append(selected, selectedSlot)
		}
	}
	return selected
}

// selectFacets are the facets of the extension's Kinds.
func (e Extension) selectFacets(facets schemaext.Facets) schemaext.Facets {
	for _, kind := range facets.Kinds() {
		if !slices.Contains(e.Kinds, kind) {
			facets = facets.Without(kind)
		}
	}
	return facets
}

// checkEncodeResult refuses a result the writer cannot write: a block it
// cannot write, a header line that is empty or holds a line break, or
// attributes it cannot write to one of its blocks.
func checkEncodeResult(extension Extension, handed handedSlots, result EncodeResult) error {
	for _, block := range result.Blocks {
		if err := checkEncodedBlock(extension, block); err != nil {
			return err
		}
	}
	for _, line := range result.Header {
		if strings.TrimSpace(line) == "" || strings.ContainsAny(line, "\r\n") {
			return fmt.Errorf("%w: HCL encoder of %s wrote a header line that is empty or holds a line break: %q",
				schemaext.ErrInvalidValue, extension.Owner, line)
		}
	}
	written := make(map[Slot]bool, len(result.Attributes))
	for _, slot := range result.Attributes {
		if !handed.holds(slot.Slot) || written[slot.Slot] {
			return fmt.Errorf("%w: HCL encoder of %s wrote attributes for %s, which it was not handed or wrote twice",
				schemaext.ErrInvalidValue, extension.Owner, slot.Slot)
		}
		written[slot.Slot] = true
		if err := checkSlotAttributes(extension, slot); err != nil {
			return err
		}
	}
	return nil
}

// handedSlots are the writer's blocks one encoder was handed, by identity. An
// encoder may answer for every column of the document, so each is looked up
// rather than searched for.
type handedSlots struct {
	tables map[Table]bool
	slots  map[Slot]bool
}

func (r EncodeRequest) handed() handedSlots {
	handed := handedSlots{tables: make(map[Table]bool, len(r.Tables)), slots: make(map[Slot]bool, len(r.Columns))}
	for _, entry := range r.Tables {
		handed.tables[entry.Table] = true
	}
	for _, slots := range [][]SlotFacets{r.Columns, r.Indexes, r.Keys, r.Routines, r.MaterializedViews} {
		for _, entry := range slots {
			handed.slots[entry.Slot] = true
		}
	}
	return handed
}

// holds reports whether the encoder was handed the block slot.
func (h handedSlots) holds(slot Slot) bool {
	if slot.Kind == SlotTable {
		return slot.Name == "" && !slot.Primary && h.tables[slot.Table]
	}
	return h.slots[slot]
}

// checkSlotAttributes refuses an attribute without a name or written twice,
// and a value the writer cannot write.
func checkSlotAttributes(extension Extension, slot SlotAttributes) error {
	if err := checkSlotOverrides(extension, slot); err != nil {
		return err
	}
	names := make(map[string]bool, len(slot.Attributes))
	for _, attribute := range slot.Attributes {
		if strings.TrimSpace(attribute.Name) == "" || names[attribute.Name] {
			return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of %s unnamed or twice",
				schemaext.ErrInvalidValue, extension.Owner, attribute.Name, slot.Slot)
		}
		names[attribute.Name] = true
		if !writable(attribute.Value) {
			return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of %s as %q, which the writer cannot write",
				schemaext.ErrInvalidValue, extension.Owner, attribute.Name, slot.Slot, attribute.Value.Kind)
		}
	}
	return nil
}

// checkSlotOverrides refuses an override of a block that is no table, one
// under a label that is the Type of none of the extension's [TablePlatform]
// shapes or with a key that shape does not take, and one written twice.
func checkSlotOverrides(extension Extension, slot SlotAttributes) error {
	written := make(map[[2]string]bool, len(slot.Overrides))
	for _, override := range slot.Overrides {
		shape := slices.IndexFunc(extension.Blocks, func(block Block) bool {
			return block.Site == TablePlatform && block.Type == override.Platform && slices.ContainsFunc(block.Attributes, func(attribute Attribute) bool {
				return attribute.Name == override.Key
			})
		})
		key := [2]string{override.Platform, override.Key}
		if slot.Slot.Kind != SlotTable || shape < 0 || written[key] {
			return fmt.Errorf("%w: HCL encoder of %s wrote platform %q override %q of %s, which no platform block of its own takes there, or twice",
				schemaext.ErrInvalidValue, extension.Owner, override.Platform, override.Key, slot.Slot)
		}
		written[key] = true
	}
	return nil
}

// checkEncodedBlock refuses a block the writer cannot write.
func checkEncodedBlock(extension Extension, block EncodedBlock) error {
	if err := checkPlacement(extension, block); err != nil {
		return err
	}
	if block.Object.Kind != "" && !slices.Contains(extension.Kinds, schemaext.Kind(block.Object.Kind)) {
		return fmt.Errorf("%w: HCL encoder of %s wrote an object of kind %q, which its extension does not declare",
			schemaext.ErrInvalidValue, extension.Owner, block.Object.Kind)
	}
	names := map[string]bool{"dialect": block.Dialect != ""}
	for _, attribute := range block.Attributes {
		if strings.TrimSpace(attribute.Name) == "" || names[attribute.Name] || attribute.Name == "schema" {
			return fmt.Errorf("%w: HCL encoder of %s wrote block %q with attribute %q unnamed, twice or as its naming's own",
				schemaext.ErrInvalidValue, extension.Owner, block.Type, attribute.Name)
		}
		names[attribute.Name] = true
		if !writable(attribute.Value) && !ownBlockReference(extension, attribute.Value) && !declaredObjectReference(extension, block.Type, attribute) {
			return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of block %q as %q, which the writer cannot write",
				schemaext.ErrInvalidValue, extension.Owner, attribute.Name, block.Type, attribute.Value.Kind)
		}
	}
	return checkEncodedChildren(extension, block)
}

// ownBlockReference reports a [Ref] to an object of one of the extension's
// own top-level block types, by name and with no schema, such as a partition
// scheme's reference to its partition_function. The writer writes it as
// `<type>.<name>`, which the reader reads back as a reference of the
// attribute's Refers type.
// Only emit a reference to a routine or extension if the block's own
// decoder expects one at this attribute.
func declaredObjectReference(extension Extension, blockType string, attr EncodedAttribute) bool {
	ref := attr.Value.Reference
	if attr.Value.Kind != Ref || ref == nil || ref.Name == "" || (ref.Kind != "function" && ref.Kind != "extension") {
		return false
	}
	return slices.ContainsFunc(extension.Blocks, func(b Block) bool {
		return b.Site == TopLevel && b.Type == blockType && slices.ContainsFunc(b.Attributes, func(a Attribute) bool {
			return a.Kind == Ref && a.Name == attr.Name && a.Refers == ref.Kind
		})
	})
}

func ownBlockReference(extension Extension, value Value) bool {
	if value.Kind != Ref || value.Reference == nil || value.Reference.Name == "" || value.Reference.Schema != "" {
		return false
	}
	return slices.ContainsFunc(extension.Blocks, func(block Block) bool {
		return block.Site == TopLevel && block.Type == value.Reference.Kind
	})
}

// checkEncodedChildren refuses a child without a type or a required name, a
// duplicate named child, and a child's attribute the writer cannot write.
func checkEncodedChildren(extension Extension, block EncodedBlock) error {
	type key struct{ kind, name string }
	written := make(map[key]bool, len(block.Children))
	for _, child := range block.Children {
		if child.Unlabeled && child.Name != "" {
			return fmt.Errorf("%w: HCL encoder of %s wrote unlabeled child %q with name %q",
				schemaext.ErrInvalidValue, extension.Owner, child.Type, child.Name)
		}
		if strings.TrimSpace(child.Type) == "" || (!child.Unlabeled && strings.TrimSpace(child.Name) == "") {
			return fmt.Errorf("%w: HCL encoder of %s wrote block %q with child %q %q without a type or a name",
				schemaext.ErrInvalidValue, extension.Owner, block.Type, child.Type, child.Name)
		}
		if !child.Unlabeled && written[key{child.Type, child.Name}] {
			return fmt.Errorf("%w: HCL encoder of %s wrote %s %q of block %q twice",
				schemaext.ErrDuplicate, extension.Owner, child.Type, child.Name, block.Type)
		}
		written[key{child.Type, child.Name}] = true
		names := make(map[string]bool, len(child.Attributes))
		for _, attribute := range child.Attributes {
			if strings.TrimSpace(attribute.Name) == "" || names[attribute.Name] {
				return fmt.Errorf("%w: HCL encoder of %s wrote %s %q of block %q with attribute %q unnamed or twice",
					schemaext.ErrInvalidValue, extension.Owner, child.Type, child.Name, block.Type, attribute.Name)
			}
			names[attribute.Name] = true
			if !writable(attribute.Value) {
				return fmt.Errorf("%w: HCL encoder of %s wrote attribute %q of %s %q of block %q as %q, which the writer cannot write",
					schemaext.ErrInvalidValue, extension.Owner, attribute.Name, child.Type, child.Name, block.Type, attribute.Value.Kind)
			}
		}
	}
	return nil
}

// checkPlacement refuses a block without a type, at an unknown placement, a
// top-level block without a name or with a table, a block in a table without
// the table or with a name, and an unknown schema role.
func checkPlacement(extension Extension, block EncodedBlock) error {
	switch {
	case strings.TrimSpace(block.Type) == "":
		return fmt.Errorf("%w: HCL encoder of %s wrote a block without a type or a name", schemaext.ErrInvalidValue, extension.Owner)
	case block.Placement == WithinTable:
		if block.Table == nil || block.Name != "" || block.Unlabeled {
			return fmt.Errorf("%w: HCL encoder of %s wrote block %q in a table without the table or with a name",
				schemaext.ErrInvalidValue, extension.Owner, block.Type)
		}
	case block.Placement == BeforeTypes || block.Placement == UserTypes || block.Placement == AfterTables || block.Placement == AfterTriggers:
		if block.Name == "" && !block.Unlabeled {
			return fmt.Errorf("%w: HCL encoder of %s wrote a block without a type or a name", schemaext.ErrInvalidValue, extension.Owner)
		}
		if block.Table != nil {
			return fmt.Errorf("%w: HCL encoder of %s wrote top-level block %q with a table", schemaext.ErrInvalidValue, extension.Owner, block.Type)
		}
	default:
		return fmt.Errorf("%w: HCL encoder of %s placed block %q at unknown placement %q",
			schemaext.ErrInvalidValue, extension.Owner, block.Type, block.Placement)
	}
	if err := checkUnlabeled(extension, block); err != nil {
		return err
	}
	if block.SchemaRole != SchemaNamespace && block.SchemaRole != SchemaAddress && block.SchemaRole != SchemaPlacement {
		return fmt.Errorf("%w: HCL encoder of %s wrote block %q with schema role %q", schemaext.ErrInvalidValue, extension.Owner, block.Type, block.SchemaRole)
	}
	return nil
}

// checkUnlabeled requires the writer and its reader to agree on labels.
func checkUnlabeled(extension Extension, block EncodedBlock) error {
	if block.Table != nil {
		return nil
	}
	var unlabeled bool
	for _, shape := range extension.Blocks {
		if shape.Site == TopLevel && shape.Type == block.Type {
			unlabeled = shape.Naming == Unlabeled
		}
	}
	if block.Unlabeled != unlabeled || (block.Unlabeled && block.Name != "") {
		return fmt.Errorf("%w: HCL encoder of %s wrote block %q with labels that disagree with its reader", schemaext.ErrInvalidValue, extension.Owner, block.Type)
	}
	return nil
}

// writable reports whether the writer can write value: a string, a bool,
// decimal digits or a number in JSON number syntax, SQL text, a table or local
// column reference, or a list of
// local columns, roles, tables and names of no kind. A top-level block may
// also write a reference to its owner's own block type; see
// [ownBlockReference]. The writer quotes any SQL text inside its sql() call. A
// [Text] and a [TypeName] are what the reader reads, and an owner writes a
// type as SQL.
func writable(value Value) bool {
	switch value.Kind {
	case String, TextList, Bool, SQL:
		return true
	case Number:
		return value.Text != "" && (strings.TrimFunc(value.Text, func(r rune) bool { return r >= '0' && r <= '9' }) == "" || jsonNumber(value.Text))
	case Ref:
		return value.Reference != nil && value.Reference.Name != "" && (value.Reference.Kind == "table" || ((value.Reference.Kind == "column" || value.Reference.Kind == "role") && value.Reference.Schema == ""))
	case Refs:
		return !slices.ContainsFunc(value.References, func(element Reference) bool {
			return element.Name == "" || (element.Kind != "" && element.Kind != "role" && element.Kind != "column" && element.Kind != "table") ||
				(element.Kind == "column" && element.Schema != "")
		})
	default:
		return false
	}
}

// jsonNumber reports whether text is one number in JSON number syntax, which
// HCL reads as the same number: an optional minus, an integer part without a
// leading zero, and an optional fraction and exponent.
func jsonNumber(text string) bool {
	return text != "" && (text[0] == '-' || ('0' <= text[0] && text[0] <= '9')) && strings.TrimSpace(text) == text && json.Valid([]byte(text))
}
