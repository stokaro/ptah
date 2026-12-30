package atlashcl

import (
	"slices"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqltypes"
)

func (p *parser) supportsDefinedTypes() bool { return mssqltypes.Enabled(p.dialect) }
func (p *parser) parseDefinedType(block *hclsyntax.Block) error {
	if !p.supportsDefinedTypes() {
		return p.blockError(block, "%s is available only on SQL Server", block.Type)
	}
	schema, name, err := p.objectSchemaAndName(block, block.Type)
	if err != nil {
		return err
	}
	d := schemaext.SQLServerType{Schema: schema, Name: name}
	if block.Type == "type_alias" {
		if err := p.definedTypeAttrs(block, "schema", "type", "null"); err != nil {
			return err
		}
		if len(block.Body.Blocks) != 0 {
			return p.blockError(block, "type_alias accepts attributes only")
		}
		d.Base = p.typeAttrString(block.Body.Attributes["type"])
		d.Nullable, err = p.optionalBool(block, "null", block.Type, false)
	} else {
		if err := p.definedTypeAttrs(block, "schema", "memory_optimized"); err != nil {
			return err
		}
		d.MemoryOptimized, err = p.optionalBool(block, "memory_optimized", block.Type, false)
		if err == nil {
			err = p.tableTypeColumns(block, &d)
		}
	}
	if err != nil {
		return err
	}
	if _, err := mssqltypes.Statement(d); err != nil {
		return p.blockError(block, "%v", err)
	}
	p.db.DefinedTypes = append(p.db.DefinedTypes, d)
	return nil
}
func (p *parser) definedTypeAttrs(block *hclsyntax.Block, allowed ...string) error {
	for _, attr := range sortedAttrNames(block.Body.Attributes) {
		if !slices.Contains(allowed, attr) {
			return p.blockError(block, "unsupported %s attribute %q", block.Type, attr)
		}
	}
	return nil
}
func (p *parser) tableTypeColumns(block *hclsyntax.Block, d *schemaext.SQLServerType) error {
	for _, child := range block.Body.Blocks {
		switch child.Type {
		case "column":
			if len(child.Labels) != 1 || len(child.Body.Blocks) > 0 {
				return p.blockError(child, "type_table column requires one name and attributes only")
			}
			if err := p.definedTypeAttrs(child, "type", "null"); err != nil {
				return err
			}
			nullable, err := p.optionalBool(child, "null", "type_table column", false)
			if err != nil {
				return err
			}
			d.Columns = append(d.Columns, schemaext.TypeColumn{Name: child.Labels[0], Type: p.typeAttrString(child.Body.Attributes["type"]), Nullable: nullable})
		case "primary_key":
			if len(child.Labels) > 0 || len(child.Body.Blocks) > 0 || len(d.PrimaryKey) > 0 {
				return p.blockError(child, "type_table accepts one unnamed primary_key with columns")
			}
			if err := p.definedTypeAttrs(child, "columns"); err != nil {
				return err
			}
			key, err := p.parseColumnsAttr(child, "columns")
			if err != nil {
				return err
			}
			if len(key) == 0 {
				return p.blockError(child, "type_table primary_key requires columns")
			}
			d.PrimaryKey = key
		default:
			return p.blockError(child, "unsupported type_table block %q", child.Type)
		}
	}
	if len(d.Columns) == 0 {
		return p.blockError(block, "type_table requires columns")
	}
	return nil
}
