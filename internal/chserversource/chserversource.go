// Package chserversource reads and writes the objects a ClickHouse server keeps
// beside its databases, settings profiles and named collections, in the four
// schema sources: their SQL statements, their HCL blocks, their Go annotations
// and their YAML sections. Each kind has one grammar for its lists, which every
// format with a text form shares and which the catalog read uses for the
// statement the server prints.
package chserversource

import (
	"context"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/internal/chddl"
	"ptah.run/internal/dialectscope"
)

// ownTargets is the scope of a declaration that states none: the one engine
// that has these objects.
func ownTargets() []string { return []string{platform.ClickHouse} }

// scoped is an object under the targets its source states, or [ownTargets].
func scoped(object schemaext.Object, targets []string) schemaext.Object {
	if object.Targets = targets; len(targets) == 0 {
		object.Targets = ownTargets()
	}
	return object
}

// statesTargets reports a scope a format has to write: every other scope is the
// one a declaration without it has.
func statesTargets(targets []string) bool {
	return len(targets) > 0 && (len(targets) != 1 || targets[0] != platform.ClickHouse)
}

// annotationTargets reads the scope of a Go annotation.
func annotationTargets(attributes map[string]string, inherited []string) ([]string, error) {
	raw, present := attributes["dialects"]
	if !present {
		return inherited, nil
	}
	targets, err := dialectscope.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("dialects: %w", err)
	}
	return targets, nil
}

// yamlTargets reads the scope of a YAML entry.
func yamlTargets(node yaml.Node) ([]string, error) {
	if node.Kind == 0 {
		return nil, nil
	}
	names, err := yamlNames(node)
	if err != nil {
		return nil, fmt.Errorf("dialects: %w", err)
	}
	targets, err := dialectscope.Parse(strings.Join(names, ","))
	if err != nil {
		return nil, fmt.Errorf("dialects: %w", err)
	}
	return targets, nil
}

// yamlNames reads a list of names, or one.
func yamlNames(node yaml.Node) ([]string, error) {
	switch node.Kind {
	case 0:
		return nil, nil
	case yaml.ScalarNode:
		if node.Tag == "!!null" {
			return nil, nil
		}
		return []string{node.Value}, nil
	case yaml.SequenceNode:
		names := make([]string, len(node.Content))
		for i, element := range node.Content {
			if element.Kind != yaml.ScalarNode || element.Tag == "!!null" {
				return nil, fmt.Errorf("%w: line %d: expected a name", ptaherr.ErrInvalidAttributeValue, element.Line)
			}
			names[i] = element.Value
		}
		return names, nil
	}
	return nil, fmt.Errorf("%w: line %d: expected a list of names", ptaherr.ErrInvalidAttributeValue, node.Line)
}

// yamlLiteral is [chddl.Value] for a scalar, whose quotes in the document make a
// number a text.
func yamlLiteral(node *yaml.Node) string {
	if node.Tag == "!!str" {
		return chddl.QuoteText(node.Value)
	}
	return chddl.Value(node.Value)
}

// plain is a SQL literal as such a format writes it.
func plain(literal string) string {
	if text, quoted := chddl.Text(literal); quoted {
		return text
	}
	return literal
}

// requireContext refuses a call without a context, and a canceled one.
func requireContext(ctx context.Context, what string) error {
	if ctx == nil {
		return fmt.Errorf("%w: %s requires a context", schemaext.ErrInvalidValue, what)
	}
	return ctx.Err()
}

// ProfileCoverage is the claim of a document about settings profiles: it holds
// each one its author manages, so a comparison with the document as the current
// side creates one it leaves out. A comparison with the document as the desired
// side still drops none; see [chprofile.CompareService].
func ProfileCoverage() (schemaext.Coverage, error) {
	return chprofile.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
}

// CollectionCoverage is [ProfileCoverage] for named collections.
func CollectionCoverage() (schemaext.Coverage, error) {
	return chcollection.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
}
