package atlashcl

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/tableref"
)

// A `schema` block's label is only the handle references use. Its `name`
// attribute, where written, is the name of the schema, which Atlas reads with
// variables and locals so that one file can serve several schemas:
//
//	variable "tenant" { type = string }
//	schema "tenant" { name = var.tenant }
//	table "users" { schema = schema.tenant }
//
// Every place a reference becomes a schema name goes through
// [parser.schemaName]. A schema a document writes as a string is a name
// already; see [parser.writtenSchemaName].

// schemaBlockType is the block type that declares a schema, and the root of a
// reference to one.
const schemaBlockType = "schema"

// schemaNameAttr is the attribute of a schema block that names the schema.
const schemaNameAttr = "name"

// SchemaNames is the names schema blocks give their labels: for each label,
// the distinct names its blocks take, in the order they were read. A block
// without a `name` attribute takes its label.
type SchemaNames map[string][]string

// Distinct lists every name the blocks give, each once, sorted.
func (n SchemaNames) Distinct() []string {
	var names []string
	for _, declared := range n {
		names = append(names, declared...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// Add records that a block labeled label names name.
func (n SchemaNames) Add(label, name string) {
	if !slices.Contains(n[label], name) {
		n[label] = append(n[label], name)
	}
}

// DeclaredSchemaNames reads the names the schema blocks of one document give
// their labels, for a caller that reads several documents as one schema: a
// reference in one of them may name a block another declares; see
// [Options.SchemaNames].
//
// It reports only what it can read. A document it cannot, such as one with a
// syntax error or a missing variable, contributes nothing, and parsing that
// document reports why.
func DeclaredSchemaNames(data []byte, filename string, opts Options) SchemaNames {
	file, diags := hclsyntax.ParseConfig(data, filename, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil
	}
	p := parser{src: data, filename: filename, owners: opts.HCL}
	ctx, err := newEvalContext(body, opts.Vars, opts.VarValues, p.printLine)
	if err != nil {
		return nil
	}
	p.ctx = ctx
	return p.collectSchemaNames(body)
}

// recordSchemaBlocks hands each top-level `schema` block to record, under the
// name it gives its schema.
func (p *parser) recordSchemaBlocks(blocks []SchemaBlock, record func(SchemaBlock)) {
	if record == nil {
		return
	}
	for _, block := range blocks {
		block.Name = p.schemaName(block.Name)
		record(block)
	}
}

// collectSchemaNames reads the names of the document's top-level `schema`
// blocks, those a `dynamic` block generates included, before the walk: a
// reference may name a block declared further down the file. A block whose
// name cannot be read is left out, and parseSchema refuses it during the walk.
func (p *parser) collectSchemaNames(body *hclsyntax.Body) SchemaNames {
	names := make(SchemaNames)
	record := func(block *hclsyntax.Block) error {
		if block.Type != schemaBlockType || len(block.Labels) != 1 {
			return nil
		}
		if name, err := p.schemaBlockName(block); err == nil {
			names.Add(block.Labels[0], name)
		}
		return nil
	}
	for _, block := range body.Blocks {
		if block.Type == dynamicBlockType && len(block.Labels) == 1 && block.Labels[0] == schemaBlockType {
			// The walk expands the block again and reports what it refuses.
			_ = p.expandDynamic(block, record)
			continue
		}
		_ = record(block)
	}
	return names
}

// schemaBlockName is the name a `schema` block gives its schema: its `name`
// attribute evaluated against the document's variables and locals, and its
// label where it writes none.
func (p *parser) schemaBlockName(block *hclsyntax.Block) (string, error) {
	attr := block.Body.Attributes[schemaNameAttr]
	if attr == nil {
		return block.Labels[0], nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() || !value.IsKnown() || value.IsNull() || value.Type() != cty.String ||
		strings.TrimSpace(value.AsString()) == "" {
		return "", p.attributeError(attr, "schema %q attribute %q must be a non-empty string", block.Labels[0], schemaNameAttr)
	}
	return value.AsString(), nil
}

// aliased is a schema name as the run reads it: the run's schema where the
// documents give it another name; see [Options.RunSchemaName].
func (p *parser) aliased(name string) string {
	if p.runSchemaName != "" && name == p.runSchemaName {
		return p.runSchema
	}
	return name
}

// unqualified is the schema an object of schema is named with: none for the
// run's one schema; see [Options.RunSchema].
func (p *parser) unqualified(schema string) string {
	if p.runSchema != "" && schema == p.runSchema {
		return ""
	}
	return schema
}

// schemaName is the name of the schema a reference to the block labeled label
// names, as the run reads it. The document's own block decides, and otherwise
// the blocks the other documents of the load declare. A label no block
// declares is the name itself.
func (p *parser) schemaName(label string) string {
	return p.aliased(p.documentSchemaName(label))
}

// documentSchemaName is [parser.schemaName] as the documents write it.
func (p *parser) documentSchemaName(label string) string {
	if names := p.ownSchemaNames[label]; len(names) > 0 {
		return names[0]
	}
	names := p.loadSchemaNames[label]
	if len(names) == 0 {
		return label
	}
	if len(names) > 1 && p.schemaRefErr == nil {
		p.schemaRefErr = fmt.Errorf("parse HCL schema %s: schema.%s is ambiguous: the schema files of this load name it %s",
			p.filename, label, quotedNames(names))
	}
	return names[0]
}

// quotedNames lists names for a refusal.
func quotedNames(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	return strings.Join(quoted, " and ")
}

// declaresSchemaName reports whether a `schema` block of this document or of
// the load names a schema name.
func (p *parser) declaresSchemaName(name string) bool {
	for _, names := range []SchemaNames{p.ownSchemaNames, p.loadSchemaNames} {
		for _, declared := range names {
			if slices.Contains(declared, name) {
				return true
			}
		}
	}
	return false
}

// writtenSchemaName reads a schema a document writes as a string, which is a
// name and not a reference. A string repeating the label of a `schema` block
// that names another schema would put the object in a schema the document does
// not declare, so it is refused.
func (p *parser) writtenSchemaName(block *hclsyntax.Block, written string) (string, error) {
	names := p.ownSchemaNames[written]
	if len(names) == 0 {
		names = p.loadSchemaNames[written]
	}
	if len(names) == 0 || p.declaresSchemaName(written) {
		return p.aliased(written), nil
	}
	return "", p.blockError(block,
		"schema %q is the label of a schema block named %q; write schema = schema.%s to refer to it",
		written, names[0], written)
}

// refSchema renames the schema of a reference to an object of kind, a
// canonical "name" or "schema.name" as [traversalObjectRefName] returns it. A
// reference of kind "schema" is the schema's label itself.
func (p *parser) refSchema(kind, ref string) string {
	parsed, ok := tableref.Parse(ref)
	if !ok {
		return ref
	}
	switch {
	case kind == schemaBlockType && !parsed.Qualified:
		if name := p.schemaName(parsed.Name); name != parsed.Name {
			return tableref.Canonical("", name)
		}
	case kind != schemaBlockType && parsed.Qualified:
		if schema := p.unqualified(p.schemaName(parsed.Schema)); schema != parsed.Schema {
			return tableref.Canonical(schema, parsed.Name)
		}
	}
	return ref
}

// labelSchema reads the schema of a two-label block. The first label is the
// label of a `schema` block, or else a schema name. attr is the block's own
// `schema` attribute, already read into a name, and reports false when the two
// disagree.
func (p *parser) labelSchema(label, attr string) (string, bool) {
	schema := p.schemaName(label)
	switch attr {
	case "", schema:
		return schema, true
	case label:
		return label, true
	default:
		return "", false
	}
}
