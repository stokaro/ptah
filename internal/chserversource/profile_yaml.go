package chserversource

import (
	"fmt"
	"maps"
	"slices"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/yamlext"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/internal/yamlvalue"
)

// ProfileKey is the top-level YAML section for settings profiles.
const ProfileKey = "settings_profiles"

// ProfileYAML registers the settings_profiles section. A mapping key names the
// profile unless the entry has a name of its own.
func ProfileYAML() yamlext.Extension {
	return yamlext.Extension{Owner: chprofile.Owner, Kinds: []schemaext.Kind{chprofile.Kind},
		Sections: []yamlext.Section{{Key: ProfileKey, Decode: decodeProfileYAML}}, Coverage: ProfileCoverage}
}

// yamlProfile is one entry. Settings maps a setting to its value, or to a
// mapping with its constraints.
type yamlProfile struct {
	StructName yamlvalue.Scalar `yaml:"struct_name"`
	Name       yamlvalue.Scalar `yaml:"name"`
	Settings   yaml.Node        `yaml:"settings"`
	Inherit    yaml.Node        `yaml:"inherit"`
	To         yamlvalue.Scalar `yaml:"to"`
	Dialects   yaml.Node        `yaml:"dialects"`
}

func decodeProfileYAML(decode func(any) error, _ yamlext.Tables) ([]yamlext.Contribution, error) {
	var entries map[string]yamlProfile
	if err := decode(&entries); err != nil {
		return nil, err
	}
	contributions := make([]yamlext.Contribution, 0, len(entries))
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		object, err := yamlProfileObject(key, entries[key])
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", ProfileKey, key, err)
		}
		contributions = append(contributions, yamlext.Contribution{Object: &object, Label: "settings profile " + object.Ref.Name.Source})
	}
	return contributions, nil
}

func yamlProfileObject(key string, entry yamlProfile) (schemaext.Object, error) {
	targets, err := yamlTargets(entry.Dialects)
	if err != nil {
		return schemaext.Object{}, err
	}
	var definition chprofile.Definition
	if definition.Inherit, err = yamlNames(entry.Inherit); err != nil {
		return schemaext.Object{}, fmt.Errorf("inherit: %w", err)
	}
	if definition.Settings, err = yamlSettings(entry.Settings); err != nil {
		return schemaext.Object{}, fmt.Errorf("settings: %w", err)
	}
	if definition.To, err = parseTargets(string(entry.To)); err != nil {
		return schemaext.Object{}, fmt.Errorf("to: %w", err)
	}
	name := string(entry.Name)
	if name == "" {
		name = key
	}
	return declareProfile(name, definition, string(entry.StructName), targets)
}

// yamlSettings reads the settings of an entry. The model refuses a setting that
// stands twice.
func yamlSettings(node yaml.Node) ([]chprofile.Setting, error) {
	if node.Kind == 0 || node.Tag == "!!null" {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%w: line %d: expected a mapping of settings", ptaherr.ErrInvalidAttributeValue, node.Line)
	}
	settings := make([]chprofile.Setting, 0, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		setting, err := yamlSetting(node.Content[i].Value, node.Content[i+1])
		if err != nil {
			return nil, err
		}
		settings = append(settings, setting)
	}
	return settings, nil
}

func yamlSetting(name string, node *yaml.Node) (chprofile.Setting, error) {
	setting := chprofile.Setting{Name: name}
	if node.Kind == yaml.ScalarNode {
		setting.Value = yamlLiteral(node)
		return setting, nil
	}
	if node.Kind != yaml.MappingNode {
		return setting, fmt.Errorf("%w: line %d: the setting %s takes a value, or a mapping of value, min, max and writability",
			ptaherr.ErrInvalidAttributeValue, node.Line, name)
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if value.Kind != yaml.ScalarNode {
			return setting, fmt.Errorf("%w: line %d: %s of the setting %s takes one value", ptaherr.ErrInvalidAttributeValue, value.Line, key.Value, name)
		}
		switch key.Value {
		case "value":
			setting.Value = yamlLiteral(value)
		case "min":
			setting.Min = yamlLiteral(value)
		case "max":
			setting.Max = yamlLiteral(value)
		case writabilityName:
			setting.Writability = writability(value.Value)
		default:
			return setting, fmt.Errorf("%w: line %d: the setting %s takes value, min, max and writability, not %s",
				ptaherr.ErrUnknownAttribute, key.Line, name, key.Value)
		}
	}
	return setting, nil
}
