package atlashcl

import (
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/schemamodel"
)

func (p *parser) routineArgument(block *hclsyntax.Block, kind, typ string) (string, error) {
	arg := typ
	if len(block.Labels) > 0 {
		arg = block.Labels[0] + " " + typ
	}
	if attr := block.Body.Attributes["mode"]; attr != nil {
		mode := strings.ToUpper(rawIdentifierOrString(p.optionalRawExpr(attr)))
		switch mode {
		case "IN", "OUT", "INOUT":
			if kind != routineBlockProcedure {
				return "", p.attributeError(attr, "mode requires a procedure argument")
			}
			arg = mode + " " + arg
		default:
			return "", p.attributeError(attr, "invalid argument mode %q", mode)
		}
	}
	if attr := block.Body.Attributes["charset"]; attr != nil {
		charset := rawIdentifierOrString(p.optionalRawExpr(attr))
		if charset == "" || strings.Trim(charset, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != "" {
			return "", p.attributeError(attr, "invalid argument charset %q", charset)
		}
		arg += " CHARACTER SET " + charset
	}
	return arg, nil
}

func (p *parser) routineCharacteristics(block *hclsyntax.Block, fn *schemamodel.Function) error {
	if attr := block.Body.Attributes["data_access"]; attr != nil {
		access := strings.ToUpper(strings.ReplaceAll(rawIdentifierOrString(p.optionalRawExpr(attr)), "_", " "))
		switch access {
		case "NO SQL", "CONTAINS SQL", "READS SQL DATA", "MODIFIES SQL DATA":
			fn.DataAccess = access
		default:
			return p.attributeError(attr, "invalid data_access %q", access)
		}
	}
	if attr := block.Body.Attributes["deterministic"]; attr != nil {
		if block.Body.Attributes["volatility"] != nil {
			return p.attributeError(attr, "cannot combine deterministic and volatility")
		}
		deterministic, err := p.optionalBool(block, "deterministic", block.Type, false)
		if err != nil {
			return err
		}
		fn.Volatility = "VOLATILE"
		if deterministic {
			fn.Volatility = "IMMUTABLE"
		}
	}
	return nil
}

// Resolve both directions after reading every trigger so a forward
// reference and a backward reference describe the same firing order.
type triggerOrder struct {
	index int
	attr  *hclsyntax.Attribute
	other string
}

func (p *parser) readTriggerOrder(block *hclsyntax.Block) error {
	attr := block.Body.Attributes["follows"]
	if before := block.Body.Attributes["precedes"]; before != nil {
		if attr != nil {
			return p.attributeError(before, "cannot combine follows and precedes")
		}
		attr = before
	}
	if attr == nil {
		return nil
	}
	other := rawIdentifierOrString(p.optionalRawExpr(attr))
	if other == "" {
		return p.attributeError(attr, "%s requires a trigger name", attr.Name)
	}
	p.triggerOrder = append(p.triggerOrder, triggerOrder{index: len(p.db.Triggers), attr: attr, other: other})
	return nil
}

func (p *parser) applyTriggerOrder() error {
	for _, order := range p.triggerOrder {
		target := &p.db.Triggers[order.index]
		predecessor := order.other
		if order.attr.Name == "precedes" {
			succ := triggerNamed(p.db.Triggers, target.Table, order.other)
			if succ == nil {
				return p.attributeError(order.attr, "precedes references unknown trigger %q", order.other)
			}
			predecessor, target = target.Name, succ
		}
		if target.Name == predecessor || target.Follows != "" && target.Follows != predecessor {
			return p.attributeError(order.attr, "conflicting order for trigger %q", target.Name)
		}
		target.Follows = predecessor
	}
	return nil
}

func triggerNamed(triggers []schemamodel.Trigger, table, name string) *schemamodel.Trigger {
	for i := range triggers {
		if triggers[i].Table == table && triggers[i].Name == name {
			return &triggers[i]
		}
	}
	return nil
}
