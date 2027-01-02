package pgaggregatesource

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/schemaext"
	"ptah.run/core/yamlext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/tableref"
	"ptah.run/internal/yamlvalue"
)

// Key is the top-level YAML section for aggregates.
const Key = "aggregates"

// YAML registers the aggregates section. A mapping key names the aggregate
// unless the entry has a name of its own, which two overloads need.
func YAML() yamlext.Extension {
	return yamlext.Extension{Owner: pgaggregate.Owner, Kinds: []schemaext.Kind{pgaggregate.Kind},
		Sections: []yamlext.Section{{Key: Key, Decode: decodeYAML}}, Coverage: complete}
}

// yamlAggregate is one entry. Its option keys are the names of [options]. A
// key written without a value reads as one left out.
type yamlAggregate struct {
	StructName yamlvalue.Scalar `yaml:"struct_name"`
	Name       yamlvalue.Scalar `yaml:"name"`
	Schema     yamlvalue.Scalar `yaml:"schema"`
	Params     yamlvalue.Scalar `yaml:"params"`
	Comment    yamlvalue.Scalar `yaml:"comment"`
	Dialects   yaml.Node        `yaml:"dialects"`

	StateFunc             *yamlvalue.Scalar `yaml:"state_func"`
	StateType             *yamlvalue.Scalar `yaml:"state_type"`
	StateSize             *yamlvalue.Scalar `yaml:"state_size"`
	FinalFunc             *yamlvalue.Scalar `yaml:"final_func"`
	FinalFuncExtra        *yamlvalue.Scalar `yaml:"final_func_extra"`
	FinalFuncModify       *yamlvalue.Scalar `yaml:"final_func_modify"`
	CombineFunc           *yamlvalue.Scalar `yaml:"combine_func"`
	SerialFunc            *yamlvalue.Scalar `yaml:"serial_func"`
	DeserialFunc          *yamlvalue.Scalar `yaml:"deserial_func"`
	InitialValue          *yamlvalue.Scalar `yaml:"initial_value"`
	MovingStateFunc       *yamlvalue.Scalar `yaml:"moving_state_func"`
	MovingInverseFunc     *yamlvalue.Scalar `yaml:"moving_inverse_func"`
	MovingStateType       *yamlvalue.Scalar `yaml:"moving_state_type"`
	MovingStateSize       *yamlvalue.Scalar `yaml:"moving_state_size"`
	MovingFinalFunc       *yamlvalue.Scalar `yaml:"moving_final_func"`
	MovingFinalFuncExtra  *yamlvalue.Scalar `yaml:"moving_final_func_extra"`
	MovingFinalFuncModify *yamlvalue.Scalar `yaml:"moving_final_func_modify"`
	MovingInitialValue    *yamlvalue.Scalar `yaml:"moving_initial_value"`
	SortOperator          *yamlvalue.Scalar `yaml:"sort_operator"`
	Parallel              *yamlvalue.Scalar `yaml:"parallel"`
	Hypothetical          *yamlvalue.Scalar `yaml:"hypothetical"`
}

// options are the options the entry writes, by name.
func (a yamlAggregate) options() map[string]string {
	written := make(map[string]string)
	for name, value := range map[string]*yamlvalue.Scalar{
		"state_func": a.StateFunc, "state_type": a.StateType, "state_size": a.StateSize, "final_func": a.FinalFunc,
		"final_func_extra": a.FinalFuncExtra, "final_func_modify": a.FinalFuncModify, "combine_func": a.CombineFunc,
		"serial_func": a.SerialFunc, "deserial_func": a.DeserialFunc, "initial_value": a.InitialValue,
		"moving_state_func": a.MovingStateFunc, "moving_inverse_func": a.MovingInverseFunc, "moving_state_type": a.MovingStateType,
		"moving_state_size": a.MovingStateSize, "moving_final_func": a.MovingFinalFunc, "moving_final_func_extra": a.MovingFinalFuncExtra,
		"moving_final_func_modify": a.MovingFinalFuncModify, "moving_initial_value": a.MovingInitialValue,
		"sort_operator": a.SortOperator, "parallel": a.Parallel, "hypothetical": a.Hypothetical,
	} {
		if value != nil {
			written[name] = string(*value)
		}
	}
	return written
}

func decodeYAML(decode func(any) error, _ yamlext.Tables) ([]yamlext.Contribution, error) {
	var entries map[string]yamlAggregate
	if err := decode(&entries); err != nil {
		return nil, err
	}
	contributions := make([]yamlext.Contribution, 0, len(entries))
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		object, err := yamlObject(key, entries[key])
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", Key, key, err)
		}
		contributions = append(contributions, yamlext.Contribution{Object: &object, Label: "aggregate " + pgaggregate.Name(object.Ref)})
	}
	return contributions, nil
}

func yamlObject(key string, entry yamlAggregate) (schemaext.Object, error) {
	var targets []string
	if entry.Dialects.Kind != 0 {
		var names yamlvalue.List
		if err := entry.Dialects.Decode(&names); err != nil {
			return schemaext.Object{}, err
		}
		var err error
		if targets, err = dialectscope.Parse(strings.Join(names, ",")); err != nil {
			return schemaext.Object{}, fmt.Errorf("dialects: %w", err)
		}
	}
	name := string(entry.Name)
	if name == "" {
		name = key
	}
	schema, err := tableref.DocumentName("schema name", string(entry.Schema))
	if err != nil {
		return schemaext.Object{}, err
	}
	return declare(schema, name, string(entry.Params), string(entry.Comment), string(entry.StructName), entry.options(), targets)
}
