package atlashcl

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
	"go.yaml.in/yaml/v3"
)

func valueFunctions() map[string]function.Function {
	return map[string]function.Function{
		"empty": function.New(&function.Spec{
			Params: []function.Parameter{{Name: "collection", Type: cty.DynamicPseudoType}},
			Type:   function.StaticReturnType(cty.Bool),
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
				typ := args[0].Type()
				if !typ.IsCollectionType() && !typ.IsTupleType() {
					return cty.NilVal, errors.New("collection must be a list, a set, a map or a tuple")
				}
				return cty.BoolVal(args[0].LengthInt() == 0), nil
			},
		}),
		"regexreplace": function.New(&function.Spec{
			Params: []function.Parameter{{Name: "string", Type: cty.String}, {Name: "pattern", Type: cty.String}, {Name: "replacement", Type: cty.String}},
			Type:   function.StaticReturnType(cty.String),
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
				pattern, err := regexp.Compile(args[1].AsString())
				if err != nil {
					return cty.NilVal, err
				}
				return cty.StringVal(pattern.ReplaceAllString(args[0].AsString(), args[2].AsString())), nil
			},
		}),
		"regexpescape": function.New(&function.Spec{
			Params: []function.Parameter{{Name: "string", Type: cty.String}},
			Type:   function.StaticReturnType(cty.String),
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
				return cty.StringVal(regexp.QuoteMeta(args[0].AsString())), nil
			},
		}),
		"yamlmerge": function.New(&function.Spec{
			Params:   []function.Parameter{{Name: "first", Type: cty.String}},
			VarParam: &function.Parameter{Name: "values", Type: cty.String},
			Type:     function.StaticReturnType(cty.String),
			Impl:     mergeYAML,
		}),
	}
}

func mergeYAML(args []cty.Value, _ cty.Type) (cty.Value, error) {
	merged := make(map[string]any)
	for _, arg := range args {
		var m map[string]any
		if err := yaml.Unmarshal([]byte(arg.AsString()), &m); err != nil {
			return cty.NilVal, fmt.Errorf("read YAML: %w", err)
		}
		mergeMapping(merged, m)
	}
	b, err := yaml.Marshal(merged)
	if err != nil {
		return cty.NilVal, err
	}
	return cty.StringVal(string(b)), nil
}

func mergeMapping(dst, src map[string]any) {
	for key, value := range src {
		switch old := dst[key].(type) {
		case map[string]any:
			if nested, ok := value.(map[string]any); ok {
				mergeMapping(old, nested)
				continue
			}
		case []any:
			if items, ok := value.([]any); ok {
				dst[key] = append(old, items...)
				continue
			}
		}
		dst[key] = value
	}
}
