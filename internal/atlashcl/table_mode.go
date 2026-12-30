package atlashcl

import (
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/tableref"
)

func (p *parser) readTableMode(table *schemamodel.Table, block *hclsyntax.Block) error {
	memory, err := p.optionalBool(block, "memory_optimized", "table", false)
	if err != nil {
		return err
	}
	m := schemaext.TableMode{Graph: strings.ToUpper(p.optionalString(block.Body.Attributes["graph"])), MemoryOptimized: memory}
	m.Period, err = p.readPeriod(block)
	if err != nil {
		return err
	}
	if m != (schemaext.TableMode{}) {
		if err := mssqlmode.Validate(&m); err != nil {
			return p.blockError(block, "%v", err)
		}
		table.Mode = &m
	}
	return nil
}
func (p *parser) readPeriod(block *hclsyntax.Block) (*schemaext.SystemPeriod, error) {
	var period schemaext.SystemPeriod
	var system, definition *hclsyntax.Block
	var err error
	for _, b := range block.Body.Blocks {
		switch b.Type {
		case "period":
			if definition != nil || len(b.Labels) > 1 || len(b.Body.Blocks) > 0 {
				return nil, p.blockError(b, "table accepts one period with attributes only")
			}
			definition = b
		case "system_versioned":
			if system != nil || block.Body.Attributes["system_versioned"] != nil {
				return nil, p.blockError(b, "duplicate system_versioned")
			}
			system = b
		case "column":
			if len(b.Labels) == 1 {
				if err := p.generatedAlways(b, &period); err != nil {
					return nil, err
				}
			}
		}
	}
	if system != nil {
		if err := p.readVersioned(system, &period); err != nil {
			return nil, err
		}
	} else {
		period.Versioned, err = p.optionalBool(block, "system_versioned", "table", false)
		if err != nil {
			return nil, err
		}
	}
	if definition != nil {
		return &period, p.checkPeriod(definition, period)
	}
	if period.Start != "" || period.End != "" || period.Versioned {
		return nil, p.blockError(block, "generated_always and system_versioned require a period")
	}
	return nil, nil
}

func (p *parser) generatedAlways(b *hclsyntax.Block, period *schemaext.SystemPeriod) error {
	for _, child := range b.Body.Blocks {
		if child.Type != "generated_always" {
			continue
		}

		if err := p.rowBoundary(child, b.Labels[0], period); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) checkPeriod(b *hclsyntax.Block, period schemaext.SystemPeriod) error {
	if err := p.definedTypeAttrs(b, "start", "end", "type"); err != nil {
		return err
	}
	if p.optionalString(b.Body.Attributes["type"]) != "SYSTEM_TIME" {
		return p.blockError(b, "period requires type = SYSTEM_TIME")
	}

	for _, part := range []struct{ name, column string }{{"start", period.Start}, {"end", period.End}} {
		attr := b.Body.Attributes[part.name]
		if attr == nil {
			return p.blockError(b, "period requires %s", part.name)
		}
		name, err := p.columnNameFromExpr(b, "period", attr)
		if err != nil {
			return err
		}
		if name != part.column {
			return p.blockError(b, "period %s column %q needs matching generated_always", part.name, name)
		}
	}
	return nil
}

func (p *parser) rowBoundary(b *hclsyntax.Block, column string, period *schemaext.SystemPeriod) error {
	if len(b.Labels)+len(b.Body.Blocks) > 0 {
		return p.blockError(b, "generated_always accepts attributes only")
	}
	if err := p.definedTypeAttrs(b, "as", "hidden"); err != nil {
		return err
	}
	hidden, err := p.optionalBool(b, "hidden", "generated_always", false)
	if err != nil {
		return err
	}
	kind := p.optionalString(b.Body.Attributes["as"])
	switch {
	case kind == "ROW_START" && period.Start == "":
		period.Start, period.HiddenStart = column, hidden
	case kind == "ROW_END" && period.End == "":
		period.End, period.HiddenEnd = column, hidden
	default:
		return p.blockError(b, "unsupported or duplicate generated_always as %q", kind)
	}
	return nil
}
func (p *parser) readVersioned(b *hclsyntax.Block, period *schemaext.SystemPeriod) error {
	if len(b.Labels)+len(b.Body.Blocks) > 0 {
		return p.blockError(b, "system_versioned accepts attributes only")
	}
	if err := p.definedTypeAttrs(b, "history_table", "retention", "retention_unit"); err != nil {
		return err
	}
	period.Versioned = true
	if history := p.optionalString(b.Body.Attributes["history_table"]); history != "" {
		ref, ok := tableref.Parse(history)
		if !ok {
			return p.blockError(b, "invalid history_table name")
		}
		period.HistorySchema, period.HistoryTable = ref.Schema, ref.Name
	}
	if attr := b.Body.Attributes["retention"]; attr != nil {
		n, err := strconv.Atoi(p.optionalString(attr))
		if err != nil || n <= 0 {
			return p.blockError(b, "retention requires a positive integer")
		}
		period.Retention = n
	}
	period.Unit = p.optionalString(b.Body.Attributes["retention_unit"])
	return nil
}

func (p *parser) transactSQL() bool { return mssqlmode.Enabled(p.dialect) }
