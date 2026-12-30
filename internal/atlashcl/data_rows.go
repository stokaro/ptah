package atlashcl

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/rowpolicy"
)

func (p *parser) readDataValues(block *hclsyntax.Block, d *schemamodel.ManagedData) error {
	attrs := block.Body.Attributes
	rows := attrs["rows"]
	if rows == nil && d.File == "" {
		return p.blockError(block, "data requires file or rows")
	}
	if rows != nil {
		if attrs["file"] != nil {
			return p.blockError(block, "data takes either file or rows")
		}
		values, diags := rows.Expr.Value(p.ctx)
		if diags.HasErrors() {
			return p.evaluationFailed(diags)
		}
		if !values.IsWhollyKnown() || values.IsNull() || (!values.Type().IsTupleType() && !values.Type().IsListType()) {
			return p.blockError(block, "data rows must be a list of objects")
		}
		d.Mode = "INSERT"
		d.Rows = make([]schemamodel.ManagedRow, 0, values.LengthInt())
		for it := values.ElementIterator(); it.Next(); {
			_, value := it.Element()
			row, err := declaredDataRow(value)
			if err != nil {
				return p.blockError(block, "data row %d: %s", len(d.Rows)+1, err)
			}
			d.Rows = append(d.Rows, row)
		}
	}
	return p.readDataMode(block, d)
}

func (p *parser) dataMode(block *hclsyntax.Block, attr *hclsyntax.Attribute) (string, error) {
	if ref, ok := attr.Expr.(*hclsyntax.ScopeTraversalExpr); ok && len(ref.Traversal) == 1 {
		return ref.Traversal.RootName(), nil
	}
	mode, err := p.stringAttr(block, "mode", "data")
	if err != nil {
		return "", err
	}
	if mode == "" {
		return "", p.blockError(block, "empty data mode")
	}
	return mode, nil
}

func (p *parser) readDataMode(block *hclsyntax.Block, d *schemamodel.ManagedData) error {
	if attr := block.Body.Attributes["mode"]; attr != nil {
		mode, err := p.dataMode(block, attr)
		if err != nil {
			return err
		}
		d.Mode = mode
	}
	if attr := block.Body.Attributes["max_rows"]; attr != nil {
		v, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() {
			return p.evaluationFailed(diags)
		}
		if v.IsKnown() && !v.IsNull() && v.Type() == cty.Number {
			n, accuracy := v.AsBigFloat().Int64()
			if accuracy == 0 && int64(int(n)) == n {
				d.MaxRows = int(n)
			}
		}
		if d.MaxRows <= 0 {
			return p.blockError(block, "data max_rows must be a positive integer")
		}
	}
	if d.Mode != "" {
		if err := (rowpolicy.Policy{Mode: d.Mode, MaxRows: d.MaxRows}).Validate(); err != nil {
			return p.blockError(block, "%s", err)
		}
	}
	return nil
}

func declaredDataRow(value cty.Value) (schemamodel.ManagedRow, error) {
	if value.IsNull() || (!value.Type().IsObjectType() && !value.Type().IsMapType()) || value.LengthInt() == 0 {
		return nil, fmt.Errorf("expected a nonempty object")
	}
	row := make(schemamodel.ManagedRow)
	for it := value.ElementIterator(); it.Next(); {
		name, v := it.Element()
		var cell schemamodel.ManagedValue
		switch {
		case v.IsNull():
			cell.Tag, cell.Null = "null", true
		case v.Type() == cty.String:
			cell.Tag, cell.Text = "str", v.AsString()
		case v.Type() == cty.Bool:
			cell.Tag, cell.Text = "bool", strconv.FormatBool(v.True())
		case v.Type() == cty.Number:
			cell.Tag, cell.Text = "int", v.AsBigFloat().Text('f', -1)
			if strings.Contains(cell.Text, ".") {
				cell.Tag = "float"
			}
		default:
			return nil, fmt.Errorf("column %s needs a scalar value", name.AsString())
		}
		row[name.AsString()] = cell
	}
	return row, nil
}

// Resolve references after walking the document so data can precede its table.
func (p *parser) inferDataKeys() error {
	for i := range p.db.ManagedData {
		d := &p.db.ManagedData[i]
		if len(d.Keys) > 0 {
			continue
		}
		for _, table := range p.db.Tables {
			if table.Name != d.Table || table.Schema != d.Schema {
				continue
			}
			d.Keys = slices.Clone(table.PrimaryKey)
			if len(d.Keys) == 0 {
				for _, field := range p.db.Fields {
					if field.StructName == table.StructName && field.Primary {
						d.Keys = append(d.Keys, field.Name)
					}
				}
			}
			break
		}
		if len(d.Keys) == 0 {
			return fmt.Errorf("data requires keys or a primary key on table %s", schemamodel.QualifyTableName(d.Schema, d.Table))
		}
	}
	return nil
}
