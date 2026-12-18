package atlashclrender

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/hclext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgsystemschema"
)

// encodeOwnerBlocks hands the owners the document: its objects, the facets
// of its tables and of the blocks it writes in them, its coverage, and the
// not-described record its header carries. The writers take no context yet;
// the owners encode in process.
func (r *renderer) encodeOwnerBlocks(owners hclext.Set) (hclext.EncodeResult, error) {
	objects, err := r.db.FeatureObjects.All()
	if err != nil {
		return hclext.EncodeResult{}, err
	}
	request, err := r.slotRequest()
	if err != nil {
		return hclext.EncodeResult{}, err
	}
	request.Objects, request.Coverage, request.NotDescribed, request.Target = objects, r.db.FeatureCoverage, r.documented, r.target
	r.ownerRequirements = make(map[objectidentity.Key][]objectidentity.ID)
	for _, object := range objects {
		if value, ok := object.Value.(schemaext.Requirer); ok {
			required, err := value.Requires()
			if err != nil {
				return hclext.EncodeResult{}, err
			}
			r.ownerRequirements[object.Ref.Key()] = slices.Clone(required)
		}
	}
	return owners.Encode(context.Background(), request)
}

// ownerTablePresent uses the same component comparison as renderSlot so
// omitted children cannot keep their dependencies in the rendered document.
func (r *renderer) ownerTablePresent(block hclext.EncodedBlock) bool {
	if block.Table == nil {
		return false
	}
	for _, table := range r.layout.tables {
		if block.Table.Schema == table.Schema && block.Table.Name == table.Name {
			return true
		}
	}
	return false
}

// renderAfterTables writes the blocks that stand for a table or are attached
// to one -- a hypertable, a continuous aggregate, a synonym, a YDB
// coordination node, a SQL Server extended property -- after the tables, so a
// reader meets the structure before the things that point at it. None of
// them is an Atlas block, so no Atlas output fixes their order, and the order
// by type, schema and name is the stable one.
func (r *renderer) renderAfterTables() {
	r.renderOwnerBlocks(hclext.AfterTables, nil)
}

// renderOwnerBlocks writes the blocks the owners placed at placement, in a
// table when table is not nil; see [renderer.renderSlot].
func (r *renderer) renderOwnerBlocks(placement hclext.Placement, table *hclext.Table) {
	r.renderSlot(placement, table)
}

// slotEntry is one block of a placement waiting for its place, with what
// orders it and what writes it.
type slotEntry struct {
	blockType string
	schema    string
	scope     string
	name      string
	write     func()
}

// renderSlot writes the blocks of a placement, this package's own entries
// and the blocks the owners placed there, in a table when table is not nil,
// ordered by type, schema, scope and name so a document's order does not
// depend on which owner wrote a block or when its owner was registered. A
// schema that is only where an object is installed does not order it.
func (r *renderer) renderSlot(placement hclext.Placement, table *hclext.Table, entries ...slotEntry) {
	for _, block := range r.ownerBlocks {
		if block.Placement != placement || (table != nil && (block.Table.Schema != table.Schema || block.Table.Name != table.Name)) {
			continue
		}
		schema := r.ownerSchema(block)
		order := schema
		if block.SchemaRole == hclext.SchemaPlacement {
			order = ""
		}
		entries = append(entries, slotEntry{blockType: block.Type, schema: order, scope: block.Scope, name: block.Name,
			write: func() { r.writeOwnerBlock(block, schema) }})
	}
	slices.SortStableFunc(entries, func(a, b slotEntry) int {
		return cmp.Or(cmp.Compare(a.blockType, b.blockType), cmp.Compare(a.schema, b.schema),
			cmp.Compare(a.scope, b.scope), cmp.Compare(a.name, b.name))
	})
	for _, entry := range entries {
		entry.write()
	}
}

// ownerSchema is the schema an owner's block writes, by what the schema is: a
// namespace takes an inspected document's default schema when it is blank,
// an address is left out when it is blank, and a placement takes the default
// only when it is empty, since a blank name is still a schema.
func (r *renderer) ownerSchema(block hclext.EncodedBlock) string {
	switch block.SchemaRole {
	case hclext.SchemaAddress:
		if strings.TrimSpace(block.Schema) == "" {
			return ""
		}
		return block.Schema
	case hclext.SchemaPlacement:
		return cmp.Or(block.Schema, r.defaultSchema)
	default:
		return r.schemaFor(block.Schema)
	}
}

// writeOwnerBlock writes a block an owner encoded where it stands: first the
// losses the owner reports about it, then, unless the block is unwritten or
// the Atlas-compatible surface leaves it out, its label, its `schema`, its
// attributes and then its children, each in the owner's order. A block in a
// table is indented one level and takes no label.
func (r *renderer) writeOwnerBlock(block hclext.EncodedBlock, schema string) {
	for _, loss := range block.Losses {
		r.warn(block.Path, loss)
	}
	if block.Unwritten {
		return
	}
	if block.Table != nil {
		r.linef("  %s {", block.Type)
		for _, attribute := range block.Attributes {
			r.ownerAttr(2, attribute.Name, attribute.Value)
		}
		r.writeOwnerChildren(block.Children, 2)
		r.line("  }")
		return
	}
	if r.omitOwnerBlock(block) {
		return
	}
	if block.Unlabeled {
		r.linef("%s {", block.Type)
	} else {
		r.linef(`%s %s {`, block.Type, quote(block.Name))
	}
	r.writeOwnerSchema(block, schema)
	if block.Dialect != "" {
		r.stringAttr(1, "dialect", block.Dialect)
	}
	for _, attribute := range block.Attributes {
		r.ownerAttr(1, attribute.Name, attribute.Value)
	}
	r.writeOwnerChildren(block.Children, 1)
	r.line("}")
	r.line("")
}

// omitOwnerBlock decides an owner's block's fate on the Atlas-compatible
// surface, by its type, as this package decides its own blocks': an
// extension by what the document needs of it, any other type by whether the
// document names the block or something it supplies.
func (r *renderer) omitOwnerBlock(block hclext.EncodedBlock) bool {
	if block.Type == blockExtension {
		return r.omitRefusedExtension(block.Path, block.Name, block.Provides)
	}
	return r.omitRefusedBlock(block.Path, block.Type, append([]string{block.Name}, block.Provides...)...)
}

// writeOwnerSchema writes a block's schema as a reference to the schema
// block the document then declares, except a placement in a schema the
// target owns, which is written as a string so the document declares no
// schema block the server would refuse to create. The common PostgreSQL
// namespaces are recognized even when the dialect is empty, which keeps
// dialect-neutral documents from turning placement into a declaration.
func (r *renderer) writeOwnerSchema(block hclext.EncodedBlock, schema string) {
	switch {
	case schema == "":
	case block.SchemaRole == hclext.SchemaPlacement && pgsystemschema.IsPostgresFamilySystemSchema(r.dialect, schema):
		r.stringAttr(1, "schema", schema)
	default:
		r.rawAttr(1, "schema", r.schemaRef(schema))
	}
}

// ownerValue writes an encoded value: a string quoted, a bool and digits
// bare, SQL text as an sql() call it never evaluates, a reference to a table
// as the reference this document resolves, a reference to another block type
// as `<type>.<name>`, local column references, and a
// list of roles and tables element by element. A role the document declares
// is a reference, a table is a reference qualified by its schema, which a
// list element is read back by without resolving it against the document's
// tables, and any other element is written as a string. Set.Encode admits no
// other value.
func (r *renderer) ownerValue(value hclext.Value) string {
	switch value.Kind {
	case hclext.TextList:
		elements := make([]string, 0, len(value.Texts))
		for _, element := range value.Texts {
			elements = append(elements, quote(element))
		}
		return "[" + strings.Join(elements, ", ") + "]"
	case hclext.Bool:
		return strconv.FormatBool(value.Bool)
	case hclext.Number:
		return value.Text
	case hclext.SQL:
		return sqlCall(value.Text)
	case hclext.Ref:
		if value.Reference.Kind == "role" {
			return r.roleTarget(value.Reference.Name)
		}
		if value.Reference.Kind == "column" {
			return columnRef(value.Reference.Name)
		}
		if kind := value.Reference.Kind; kind != blockTable && kind != "" {
			// A reference to an owner's own block, such as a partition
			// scheme's partition_function, names that block's type.
			return objectRef(kind, schemamodel.QualifyTableName(value.Reference.Schema, value.Reference.Name))
		}
		return r.tableRef(schemamodel.QualifyTableName(value.Reference.Schema, value.Reference.Name))
	case hclext.Refs:
		elements := make([]string, 0, len(value.References))
		for _, element := range value.References {
			if element.Kind == "column" {
				elements = append(elements, columnRef(element.Name))
				continue
			}
			if element.Kind == blockTable {
				elements = append(elements, objectRef(blockTable, schemamodel.QualifyTableName(element.Schema, element.Name)))
				continue
			}
			if element.Kind == "" {
				elements = append(elements, quote(element.Name))
				continue
			}
			elements = append(elements, r.roleTarget(element.Name))
		}
		return "[" + strings.Join(elements, ", ") + "]"
	default:
		return quote(value.Text)
	}
}

// ownerAttr writes one encoded attribute at indent. Text that spans lines is
// written as a flush heredoc when one reads back to the same text, so a
// document a provider writes on several lines, such as a JSON validator, stays
// readable; a quoted string escapes every newline and quote of it. Any other
// value is written as [renderer.ownerValue] writes it.
func (r *renderer) ownerAttr(indent int, name string, value hclext.Value) {
	if value.Kind == hclext.String || value.Kind == hclext.Text {
		if heredoc, ok := heredocValue(indent, value.Text); ok {
			r.rawAttr(indent, name, heredoc)
			return
		}
	}
	r.rawAttr(indent, name, r.ownerValue(value))
}

// heredocValue spells text as a flush heredoc for an attribute at indent,
// with its lines one level deeper and template sequences escaped. It reports
// false for text that does not span lines, and for text the heredoc would not
// read back unchanged, such as text without a final newline or with lines the
// reader's indentation rule would shorten.
func heredocValue(indent int, text string) (string, bool) {
	body, multiline := strings.CutSuffix(text, "\n")
	if !multiline || !strings.Contains(body, "\n") {
		return "", false
	}
	body = strings.NewReplacer("${", "$${", "%{", "%%{").Replace(body)
	delimiter := heredocDelimiter(body)
	inner := strings.Repeat("  ", indent+1)
	var b strings.Builder
	b.WriteString("<<-" + delimiter + "\n")
	for line := range strings.SplitSeq(body, "\n") {
		if line != "" {
			b.WriteString(inner + line)
		}
		b.WriteString("\n")
	}
	b.WriteString(strings.Repeat("  ", indent) + delimiter)
	if !readsBackAs(b.String(), text) {
		return "", false
	}
	return b.String(), true
}

// heredocDelimiter is EOT, or EOT and a number when a line of body would
// close a heredoc that EOT opens.
func heredocDelimiter(body string) string {
	lines := strings.Split(body, "\n")
	for n := 0; ; n++ {
		delimiter := "EOT"
		if n > 0 {
			delimiter += strconv.Itoa(n)
		}
		if !slices.ContainsFunc(lines, func(line string) bool { return strings.TrimSpace(line) == delimiter }) {
			return delimiter
		}
	}
}

// readsBackAs reports whether value, written as an attribute's expression,
// evaluates to text.
func readsBackAs(value, text string) bool {
	file, diagnostics := hclsyntax.ParseConfig([]byte("v = "+value+"\n"), "heredoc.hcl", hcl.InitialPos)
	if diagnostics.HasErrors() {
		return false
	}
	attribute, ok := file.Body.(*hclsyntax.Body).Attributes["v"]
	if !ok {
		return false
	}
	got, diagnostics := attribute.Expr.Value(nil)
	return !diagnostics.HasErrors() && got.Type() == cty.String && got.IsKnown() && !got.IsNull() && got.AsString() == text
}

// writeOwnerChildren preserves child order at either supported nesting depth.
func (r *renderer) writeOwnerChildren(children []hclext.EncodedChild, depth int) {
	indent := strings.Repeat("  ", depth)
	for _, child := range children {
		label := ""
		if !child.Unlabeled {
			label = " " + quote(child.Name)
		}
		r.linef("%s%s%s {", indent, child.Type, label)
		for _, attribute := range child.Attributes {
			r.ownerAttr(depth+1, attribute.Name, attribute.Value)
		}
		r.line(indent + "}")
	}
}
