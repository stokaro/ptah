package atlashcl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/internal/hcldiag"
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
	blocks map[string]SchemaBlock
}

// Merge adds the names of other to n. Two blocks that give one label two names
// are refused: a reference to the label could mean either schema.
func (n *SchemaNames) Merge(other SchemaNames) error {
	for label, block := range other.blocks {
		if err := n.add(label, block); err != nil {
			return err
		}
	}
	return nil
}

func (n *SchemaNames) add(label string, block SchemaBlock) error {
	declared, found := n.blocks[label]
	if found && declared.Name != block.Name {
		return fmt.Errorf("schema blocks labeled %q declare two names: %q at %s:%d and %q at %s:%d",
			label, declared.Name, declared.Filename, declared.Line, block.Name, block.Filename, block.Line)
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

// clone returns a copy n and it can change apart from each other.
func (n SchemaNames) clone() SchemaNames {
	return SchemaNames{blocks: maps.Clone(n.blocks)}
}

// of returns the schema label stands for.
func (n SchemaNames) of(label string) string {
	if block, declared := n.blocks[label]; declared {
		return block.Name
	}
	return label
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
	if p.ctx, err = newEvalContext(body, opts.Vars, opts.VarValues, p.printLine); err != nil {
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
	for _, block := range body.Blocks {
		if block.Type == droppedSchemaNamespace {
			if err := record(block); err != nil {
				return err
			}
		}
		if block.Type == dynamicBlockType && len(block.Labels) == 1 && block.Labels[0] == droppedSchemaNamespace {
			if err := p.expandDynamic(block, record); err != nil {
				return err
			}
		}
	}
	return nil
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
	file, diags := hclsyntax.ParseConfig(data, filename, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil, fmt.Errorf("parse HCL schema: %s", hcldiag.Stable(diags).Error())
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil, errors.New("parse HCL schema: unsupported body type")
	}
	keepDocumentText(body, data)
	return body, nil
}
