package pgaggregatesource

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/tableref"
)

// The blocks of an aggregate: one for each argument, and one for each
// aggregated argument of an ordered-set aggregate, whose `arg` blocks are then
// the direct arguments.
const (
	hclBlock       = "aggregate"
	argumentBlock  = "arg"
	orderedBlock   = "order_by"
	variadicMode   = "VARIADIC"
	modeAttribute  = "mode"
	typeAttribute  = "type"
	commentAttr    = "comment"
	functionRefers = "function"
)

// HCL reads and writes the `aggregate` block. Its `arg` blocks, `state_type`
// and `state_func` are the ones Atlas documents; the other options are Ptah's,
// named alike in every source.
func HCL() hclext.Extension {
	attributes := []hclext.Attribute{{Name: "schema", Kind: hclext.Ref, Refers: "schema", Optional: true}}
	for _, option := range options {
		attributes = append(attributes, hclAttribute(option))
	}
	argument := []hclext.Attribute{{Name: typeAttribute, Kind: hclext.TypeName}, {Name: modeAttribute, Kind: hclext.Text}}
	return hclext.Extension{Owner: pgaggregate.Owner, Kinds: []schemaext.Kind{pgaggregate.Kind},
		Blocks: []hclext.Block{{Site: hclext.TopLevel, Type: hclBlock, Naming: hclext.SchemaAndName,
			Dialects: pgaggregate.Targets(), Unscoped: true,
			Attributes: append(attributes, hclext.Attribute{Name: commentAttr, Kind: hclext.String}),
			Children: []hclext.Child{{Type: argumentBlock, OptionalLabel: true, Attributes: argument},
				{Type: orderedBlock, OptionalLabel: true, Attributes: argument}}}},
		Decoder: blocks{}, Encoder: blocks{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return complete() },
	}
}

func hclAttribute(option option) hclext.Attribute {
	attribute := hclext.Attribute{Name: option.name, Kind: hclext.Text}
	switch option.value {
	case functionValue:
		attribute.Kind, attribute.Refers, attribute.Optional = hclext.Ref, functionRefers, true
	case typeValue:
		attribute.Kind = hclext.TypeName
	case numberValue:
		attribute.Kind = hclext.Number
	case flagValue:
		attribute.Kind = hclext.Bool
	}
	return attribute
}

// blocks reads and writes the aggregate blocks of one document.
type blocks struct{}

// DecodeHCL declares one aggregate for each block.
func (blocks) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	if ctx == nil {
		return hclext.Result{}, fmt.Errorf("%w: aggregate decoding requires a context", schemaext.ErrInvalidValue)
	}
	result := hclext.Result{Declarations: make([]hclext.Declaration, 0, len(request.Claims))}
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		arguments, err := hclArguments(claim.Children)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		object, err := declare(claim.Schema, claim.Name, arguments, claim.Attributes[commentAttr].Text, "", hclOptions(claim.Attributes), nil)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: fmt.Errorf("aggregate %q: %w", claim.Name, err)}
		}
		result.Declarations = append(result.Declarations, hclext.Declaration{Objects: []schemaext.Object{object}})
	}
	return result, ctx.Err()
}

func hclOptions(attributes map[string]hclext.Value) map[string]string {
	written := make(map[string]string)
	for _, option := range options {
		value, present := attributes[option.name]
		switch {
		case !present:
		case value.Reference != nil:
			written[option.name] = exactName(value.Reference)
		case option.value == flagValue:
			written[option.name] = fmt.Sprint(value.Bool)
		default:
			written[option.name] = value.Text
		}
	}
	return written
}

// exactName is the name of a reference, which holds it as the server stores it.
func exactName(reference *hclext.Reference) string {
	if reference.Schema == "" {
		return namePart(reference.Name)
	}
	return namePart(reference.Schema) + "." + namePart(reference.Name)
}

func hclArguments(children []hclext.ClaimChild) (string, error) {
	var list pgaggregate.ArgumentList
	for _, child := range children {
		argument := pgaggregate.Argument{Type: strings.TrimSpace(child.Attributes[typeAttribute].Text)}
		if argument.Type == "" {
			return "", fmt.Errorf("aggregate %s needs a type", child.Type)
		}
		if child.Name != "" {
			argument.Name = tableref.CanonicalExact("", child.Name)
		}
		if mode := strings.TrimSpace(child.Attributes[modeAttribute].Text); mode != "" {
			if !strings.EqualFold(mode, variadicMode) {
				return "", fmt.Errorf("aggregate %s takes the mode %s alone, not %q", child.Type, variadicMode, mode)
			}
			argument.Variadic = true
		}
		if child.Type == orderedBlock {
			list.Aggregated, list.Ordered = append(list.Aggregated, argument), true
			continue
		}
		list.Direct = append(list.Direct, argument)
	}
	if !list.Ordered {
		list.Direct, list.Aggregated = nil, list.Direct
	}
	return list.String(), nil
}

// EncodeHCL writes one block for each aggregate. A function is written by its
// name rather than as a reference to a block, since the document may not hold
// the function, and a read of some of the aggregates is refused.
func (blocks) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	if ctx == nil {
		return hclext.EncodeResult{}, fmt.Errorf("%w: aggregate export requires a context", schemaext.ErrInvalidValue)
	}
	if err := requireComplete(request.Coverage, "HCL"); err != nil {
		return hclext.EncodeResult{}, err
	}
	var result hclext.EncodeResult
	for _, object := range request.Objects {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		declared, err := declaredValue(object)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		block := hclext.EncodedBlock{Type: hclBlock, Placement: hclext.AfterTables, Schema: object.Ref.Schema.Authored(),
			Name: object.Ref.Name.Source, Object: object.Ref, Targets: pgaggregate.Targets(), Path: "aggregates." + pgaggregate.Name(object.Ref), Children: encodedArguments(declared.Arguments)}
		for _, option := range options {
			if text, set := option.written(&declared.Definition); set {
				block.Attributes = append(block.Attributes, hclext.EncodedAttribute{Name: option.name, Value: encodedValue(option, text)})
			}
		}
		if declared.Comment != "" {
			block.Attributes = append(block.Attributes, hclext.EncodedAttribute{Name: commentAttr, Value: hclext.Value{Kind: hclext.String, Text: declared.Comment}})
		}
		result.Blocks = append(result.Blocks, block)
	}
	return result, ctx.Err()
}

func encodedValue(option option, text string) hclext.Value {
	switch option.value {
	case typeValue:
		return hclext.Value{Kind: hclext.SQL, Text: text}
	case numberValue:
		return hclext.Value{Kind: hclext.Number, Text: text}
	case flagValue:
		return hclext.Value{Kind: hclext.Bool, Bool: true}
	case functionValue:
		return hclext.Value{Kind: hclext.String, Text: functionName(text)}
	default:
		return hclext.Value{Kind: hclext.String, Text: text}
	}
}

func encodedArguments(arguments string) []hclext.EncodedChild {
	list := pgaggregate.ParseArguments(arguments)
	if !list.Ordered {
		return encodedArgumentBlocks(argumentBlock, list.Aggregated)
	}
	return append(encodedArgumentBlocks(argumentBlock, list.Direct), encodedArgumentBlocks(orderedBlock, list.Aggregated)...)
}

func encodedArgumentBlocks(block string, arguments []pgaggregate.Argument) []hclext.EncodedChild {
	children := make([]hclext.EncodedChild, 0, len(arguments))
	for _, argument := range arguments {
		child := hclext.EncodedChild{Type: block, Name: argument.StoredName(), Unlabeled: argument.Name == "",
			Attributes: []hclext.EncodedAttribute{{Name: typeAttribute, Value: hclext.Value{Kind: hclext.SQL, Text: argument.Type}}}}
		if argument.Variadic {
			child.Attributes = append(child.Attributes, hclext.EncodedAttribute{Name: modeAttribute, Value: hclext.Value{Kind: hclext.String, Text: variadicMode}})
		}
		children = append(children, child)
	}
	return children
}
