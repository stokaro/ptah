package yamlschema

import (
	"fmt"

	"go.yaml.in/yaml/v3"
)

type sourceEntries map[string]map[string]yaml.Node

// checkSourceValues checks declarations whose typed representation loses
// key presence or source positions, including explicit nulls.
func checkSourceValues(data []byte) error {
	var source struct {
		Tables map[string]struct {
			Columns sourceEntries `yaml:"columns"`
			Fields  sourceEntries `yaml:"fields"`
			Indexes sourceEntries `yaml:"indexes"`
		} `yaml:"tables"`
		Indexes   sourceEntries        `yaml:"indexes"`
		Functions sourceEntries        `yaml:"functions"`
		Grants    sourceEntries        `yaml:"grants"`
		Revokes   sourceEntries        `yaml:"revokes"`
		Enums     map[string]yaml.Node `yaml:"enums"`
	}
	if err := yaml.Unmarshal(data, &source); err != nil {
		return fmt.Errorf("parse YAML schema: %w", err)
	}

	indexKeys := [][2]string{{"fields", "columns"}, {"where", "condition"}}
	privilegeKeys := [2]string{"privilege", "privileges"}
	for _, group := range []struct {
		kind    string
		entries sourceEntries
		pairs   [][2]string
	}{
		{"index", source.Indexes, indexKeys},
		{"function", source.Functions, [][2]string{{"parameters", "params"}}},
		{"grant", source.Grants, [][2]string{privilegeKeys}},
		{"revoke", source.Revokes, [][2]string{privilegeKeys}},
	} {
		if err := group.entries.checkAlternatives(group.kind, group.pairs...); err != nil {
			return err
		}
	}
	for _, name := range sortedKeys(source.Enums) {
		if err := checkEnumItems(source.Enums[name]); err != nil {
			return err
		}
	}
	for _, name := range sortedKeys(source.Tables) {
		table := source.Tables[name]
		if err := table.Indexes.checkAlternatives("index", indexKeys...); err != nil {
			return err
		}
		for _, columns := range []sourceEntries{table.Columns, table.Fields} {
			if err := columns.checkColumns(name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (entries sourceEntries) checkColumns(table string) error {
	if err := entries.checkAlternatives("column", [2]string{"nullable", "not_null"}); err != nil {
		return err
	}
	for _, column := range sortedKeys(entries) {
		entry := entries[column]
		if index, written := entry["index"]; written {
			return fmt.Errorf("parse YAML schema: line %d: column %q of table %q does not accept index. Use the table's indexes section",
				index.Line, column, table)
		}
		if err := checkEnumItems(entry["enum"]); err != nil {
			return err
		}
	}
	return nil
}

func (entries sourceEntries) checkAlternatives(kind string, pairs ...[2]string) error {
	for _, name := range sortedKeys(entries) {
		entry := entries[name]
		for _, pair := range pairs {
			_, first := entry[pair[0]]
			second, present := entry[pair[1]]
			if first && present {
				return fmt.Errorf("parse YAML schema: line %d: %s %q sets both %s and %s. Write one", second.Line, kind, name, pair[0], pair[1])
			}
		}
	}
	return nil
}

func checkEnumItems(values yaml.Node) error {
	if values.Kind == yaml.MappingNode || values.Kind == yaml.AliasNode && values.Alias != nil && values.Alias.Kind == yaml.MappingNode {
		var spec struct {
			Values yaml.Node `yaml:"values"`
		}
		if err := values.Decode(&spec); err != nil {
			return fmt.Errorf("parse YAML schema: %w", err)
		}
		values = spec.Values
	}
	if values.Kind == yaml.AliasNode && values.Alias != nil {
		values = *values.Alias
	}
	if values.Kind != yaml.SequenceNode {
		return nil
	}
	for _, item := range values.Content {
		value := item
		if item.Kind == yaml.AliasNode && item.Alias != nil {
			value = item.Alias
		}
		if value.ShortTag() == "!!null" {
			return fmt.Errorf("parse YAML schema: line %d: an enum value cannot be null. Quote it to declare a string", item.Line)
		}
	}
	return nil
}
