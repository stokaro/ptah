package atlashcl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
	"ptah.run/internal/hcldiag"
	"ptah.run/internal/pgtypename"
)

// SchemaNames holds the schema each label of a top-level `schema` block stands
// for. The zero value holds none.
//
// The label is what a document's references write, and the block's `name`
// attribute is the schema they mean:
//
//	schema "tenant" { name = var.tenant }
//	table "users" { schema = schema.tenant }
//
// declares the table users in the schema the variable names. A block without
// the attribute names the schema its label spells, and a reference to a label
// no block declares names the schema it spells too. Read without the
// attribute, the document would place every object in a schema called tenant,
// and an apply would drop the tables of the real one.
type SchemaNames struct {
	// Bindings stay inside one document. Borrow shares schema labels only.
	bindings map[string]cty.Value

	blocks map[string]SchemaBlock
	// borrowed are the blocks of other documents of the same run, by a label
	// that blocks does not hold. A label those documents give two names holds
	// one block of each name.
	borrowed map[string][]SchemaBlock
	// enums keeps schema references until all files of this document have
	// supplied their schema labels. A third file may name the schema.
	enums []enumSchemaRef
}

type enumSchemaRef struct {
	name      string
	label     string
	attribute string
}

// Merge adds the names of other to n. Two blocks that give one label two names
// are refused: a reference to the label could mean either schema.
func (n *SchemaNames) Merge(other SchemaNames) error {
	for label, block := range other.blocks {
		if err := n.add(label, block); err != nil {
			return err
		}
	}
	n.enums = append(n.enums, other.enums...)
	return nil
}

func (n *SchemaNames) add(label string, block SchemaBlock) error {
	declared, found := n.blocks[label]
	if found && declared.Name != block.Name {
		return docrefusal.At(ptaherr.ParseError{
			File: block.Filename, Line: block.Line,
			Err: fmt.Errorf("the schema blocks labeled %q declare two names: %q and %q", label, declared.Name, block.Name),
		}, fmt.Sprintf("schema blocks labeled %q declare two names: %q at %s:%d and %q at %s:%d",
			label, declared.Name, declared.Filename, declared.Line, block.Name, block.Filename, block.Line))
	}
	if found {
		return nil
	}
	if n.blocks == nil {
		n.blocks = make(map[string]SchemaBlock)
	}
	n.blocks[label] = block
	return nil
}

// Borrow adds the names other declares for the labels n does not declare. other
// is a document of its own, so it may give a label of n another name, and n
// keeps its own. A label that two borrowed documents give two names is refused
// where a reference uses it.
func (n *SchemaNames) Borrow(other SchemaNames) {
	for label, block := range other.blocks {
		if _, declared := n.blocks[label]; declared {
			continue
		}
		named := func(held SchemaBlock) bool { return held.Name == block.Name }
		if slices.ContainsFunc(n.borrowed[label], named) {
			continue
		}
		if n.borrowed == nil {
			n.borrowed = make(map[string][]SchemaBlock)
		}
		n.borrowed[label] = append(slices.Clone(n.borrowed[label]), block)
	}
}

// Clone returns a copy that n and the caller can change apart from each other.
func (n SchemaNames) Clone() SchemaNames {
	return SchemaNames{bindings: n.bindings, blocks: maps.Clone(n.blocks), borrowed: maps.Clone(n.borrowed), enums: slices.Clone(n.enums)}
}

// of returns the schema label stands for, and an error when the documents of
// the run do not agree on it.
func (n SchemaNames) of(label string) (string, error) {
	if block, declared := n.blocks[label]; declared {
		return block.Name, nil
	}
	switch borrowed := n.borrowed[label]; len(borrowed) {
	case 0:
		return label, nil
	case 1:
		return borrowed[0].Name, nil
	default:
		return label, fmt.Errorf(
			"schema.%s could mean two schemas: %q at %s:%d and %q at %s:%d; declare the schema block in this file",
			label, borrowed[0].Name, borrowed[0].Filename, borrowed[0].Line,
			borrowed[1].Name, borrowed[1].Filename, borrowed[1].Line)
	}
}

// schemaOf returns the schema label stands for in this document. A label with
// no one answer refuses the document, once the checks of its own blocks have
// passed.
func (p *parser) schemaOf(label string) string {
	name, err := p.schemaNames.of(label)
	if p.schemaNameErr == nil {
		p.schemaNameErr = err
	}
	return name
}

// ReadSchemaNames reads the [SchemaNames] of one document. A caller that reads
// one schema from several files reads the names of each first and passes them
// all as [Options.SchemaNames], because a reference may name a block of
// another file. Of opts it reads the variables.
func ReadSchemaNames(ctx context.Context, data []byte, filename string, opts Options) (SchemaNames, error) {
	if err := ctx.Err(); err != nil {
		return SchemaNames{}, err
	}
	body, err := parseDocumentBody(data, filename)
	if err != nil {
		return SchemaNames{}, err
	}
	p := parser{requestCtx: ctx, src: data, filename: filename, sourceDir: filepath.Dir(filename)}
	if p.ctx, err = newEvalContext(body, opts, p.printLine); err != nil {
		return SchemaNames{}, err
	}
	if err := p.readSchemaNames(body); err != nil {
		return SchemaNames{}, err
	}
	return p.schemaNames, nil
}

// readSchemaNames adds the names the body's `schema` blocks declare to those
// other files of the source declare. It runs before the walk: an object may
// name a schema whose block follows it.
func (p *parser) readSchemaNames(body *hclsyntax.Body) error {
	record := func(block *hclsyntax.Block) error {
		if block.Type == "enum" {
			p.recordEnumSchema(block)
			return nil
		}
		if len(block.Labels) != 1 {
			// parseSchema refuses the block.
			return nil
		}
		name, err := p.schemaBlockName(block)
		if err != nil {
			return err
		}
		return p.schemaNames.add(block.Labels[0], SchemaBlock{
			Name:     name,
			Filename: block.TypeRange.Filename,
			Line:     block.TypeRange.Start.Line,
		})
	}
	namesSchema := func(kind string) bool { return kind == droppedSchemaNamespace || kind == "enum" }
	for _, block := range body.Blocks {
		if namesSchema(block.Type) {
			if err := record(block); err != nil {
				return err
			}
		}
		if block.Type == dynamicBlockType && len(block.Labels) == 1 && namesSchema(block.Labels[0]) {
			if err := p.expandDynamic(block, record); err != nil {
				return err
			}
		}
	}
	return nil
}

// recordEnumSchema keeps the schema of an enum whose bare name PostgreSQL
// reads as a built-in type even in quotes. The enum and the column that
// names it can be in separate files.
func (p *parser) recordEnumSchema(block *hclsyntax.Block) {
	var ref enumSchemaRef
	switch len(block.Labels) {
	case 1:
		attr := block.Body.Attributes["schema"]
		if attr == nil {
			return
		}
		ref.name, ref.attribute = block.Labels[0], p.rawExpr(attr)
	case 2:
		ref.label, ref.name = block.Labels[0], block.Labels[1]
	default:
		return // parseEnum reports the number of labels.
	}
	if pgtypename.BuiltIn(pgtypename.Spell("", ref.name)) {
		p.schemaNames.enums = append(p.schemaNames.enums, ref)
	}
}

func (p *parser) enumSchema(name string) string {
	var schema string
	for _, ref := range p.schemaNames.enums {
		if ref.name != name {
			continue
		}
		var held string
		if ref.label != "" {
			held = p.schemaOf(ref.label)
		} else {
			held = p.schemaRefName(ref.attribute)
		}
		if schema != "" && schema != held && p.schemaNameErr == nil {
			p.schemaNameErr = fmt.Errorf("enum.%s names an enum in both %q and %q, specify the schema", name, schema, held)
		}
		schema = held
	}
	return schema
}

// schemaBlockName is the name of the schema block declares: its `name`
// attribute, and its label without one.
func (p *parser) schemaBlockName(block *hclsyntax.Block) (string, error) {
	if block.Body.Attributes["name"] == nil {
		return block.Labels[0], nil
	}
	name, err := p.stringAttr(block, "name", "schema")
	if err != nil {
		return "", err
	}
	if name == "" {
		return "", p.blockError(block, "schema %q has an empty name", block.Labels[0])
	}
	return name, nil
}

// parseDocumentBody parses the syntax of one document.
func parseDocumentBody(data []byte, filename string) (*hclsyntax.Body, error) {
	if err := hcldiag.CheckNesting(data, filename); err != nil {
		return nil, err
	}
	file, diags := hclsyntax.ParseConfig(data, filename, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil, diagnosed("parse HCL schema: ", "", diags)
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil, errors.New("parse HCL schema: unsupported body type")
	}
	keepDocumentText(body, data)
	lowerForEach(body, data)
	return body, nil
}

// ReadDocumentNames collects the shared declarations before resolving any
// schema names. Each body keeps its own source bytes and file positions, and a
// refusal is typed as one of [ParseWithOptions] is.
func ReadDocumentNames(ctx context.Context, files []string, opts Options) (SchemaNames, error) {
	type part struct {
		body *hclsyntax.Body
		file string
		src  []byte
	}
	var parts []part
	var combined hclsyntax.Body
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return SchemaNames{}, err
		}
		// The full read reports file and syntax errors in order.
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		body, err := parseDocumentBody(data, file)
		if err != nil {
			continue
		}
		parts = append(parts, part{body, file, data})
		combined.Blocks = append(combined.Blocks, body.Blocks...)
	}
	if len(parts) == 0 {
		return SchemaNames{}, nil
	}
	refused := func(err error) error {
		if at, placed := docrefusal.Position(err); placed {
			for _, item := range parts {
				if item.file == at.File {
					countCharacters(at, item.src)
				}
			}
		}
		return docrefusal.Of("", err)
	}
	eval, err := newEvalContext(&combined, opts, func(string) {})
	if err != nil {
		return SchemaNames{}, refused(err)
	}
	names := SchemaNames{bindings: eval.Variables}
	for _, item := range parts {
		p := parser{requestCtx: ctx, src: item.src, filename: item.file, sourceDir: filepath.Dir(item.file), ctx: eval}
		if err := p.readSchemaNames(item.body); err != nil {
			continue
		}
		if err := names.Merge(p.schemaNames); err != nil {
			return SchemaNames{}, refused(err)
		}
	}
	return names, nil
}
