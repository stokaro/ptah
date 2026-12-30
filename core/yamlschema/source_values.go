package yamlschema

import (
	"fmt"
	"slices"

	"go.yaml.in/yaml/v3"

	"ptah.run/internal/dialectscope"
)

type sourceEntries map[string]map[string]yaml.Node

// A provider can own an entire table group. Its target names and aliases
// also apply to columns, indexes and properties the provider does not own.
type sourcePlatforms struct {
	targets, groups []string
}

// checkSourceValues checks declarations whose typed representation loses
// key presence or source positions, including explicit nulls.
func checkSourceValues(data []byte, platforms sourcePlatforms) error {
	var source struct {
		Tables map[string]struct {
			Platform  yaml.Node     `yaml:"platform"`
			Overrides yaml.Node     `yaml:"overrides"`
			Columns   sourceEntries `yaml:"columns"`
			Fields    sourceEntries `yaml:"fields"`
			Indexes   sourceEntries `yaml:"indexes"`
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
		if err := group.entries.checkAlternatives(platforms, group.kind, group.pairs...); err != nil {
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
		if err := platforms.check(table.Platform, "table"); err != nil {
			return err
		}
		if err := platforms.check(table.Overrides, "table"); err != nil {
			return err
		}
		if err := table.Indexes.checkAlternatives(platforms, "index", indexKeys...); err != nil {
			return err
		}
		for _, columns := range []sourceEntries{table.Columns, table.Fields} {
			if err := columns.checkColumns(platforms, name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (rows sourceEntries) checkColumns(platforms sourcePlatforms, table string) error {
	if err := rows.checkAlternatives(platforms, "column", [2]string{"nullable", "not_null"}, [2]string{"default", "default_expr"}); err != nil {
		return err
	}
	for _, column := range sortedKeys(rows) {
		entry := rows[column]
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

func (rows sourceEntries) checkAlternatives(platforms sourcePlatforms, kind string, pairs ...[2]string) error {
	for _, name := range sortedKeys(rows) {
		entry := rows[name]
		if kind == "index" || kind == "column" {
			for _, key := range []string{"platform", "overrides"} {
				if err := platforms.check(entry[key], kind); err != nil {
					return err
				}
			}
		}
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

func (p sourcePlatforms) check(node yaml.Node, kind string) error {
	if node.Kind == 0 {
		return nil
	}
	var groups map[string]yaml.Node
	if err := node.Decode(&groups); err != nil {
		return fmt.Errorf("parse YAML platform overrides: %w", err)
	}
	for _, name := range sortedKeys(groups) {
		group := groups[name]
		if kind == "table" && slices.Contains(p.groups, name) {
			continue
		}
		if !dialectscope.KnownPlatform(name, p.targets) {
			return fmt.Errorf("parse YAML schema: line %d: unknown platform %q", group.Line, name)
		}
		if kind == "column" {
			var properties map[string]yaml.Node
			if err := group.Decode(&properties); err != nil {
				return fmt.Errorf("parse YAML column overrides: %w", err)
			}
			if _, literal := properties["default"]; literal {
				if expr, set := properties["default_expr"]; set {
					return fmt.Errorf("parse YAML schema: line %d: platform %q sets both default and default_expr", expr.Line, name)
				}
			}
		}
	}
	return nil
}
