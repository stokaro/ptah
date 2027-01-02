// Package yamlvalue holds the value types Ptah's YAML schema format reads its
// keys with: a scalar read as its text, a list written as a sequence or a
// comma-separated scalar, and a mapping that keeps the order its keys were
// written in. The frontend, ptah.run/core/yamlschema, and the feature owners
// that read keys of their own share them, so a key reads alike whoever owns
// it.
package yamlvalue

import (
	"fmt"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
)

// Refuse returns the refusal of a document at node, which reads as the
// formatted text. [docrefusal.Position] finds the line and column in it.
func Refuse(node *yaml.Node, format string, args ...any) error {
	reason := fmt.Errorf(format, args...)
	return docrefusal.At(ptaherr.ParseError{Line: node.Line, Column: node.Column, Err: reason}, reason.Error())
}

// refuseLine is [Refuse] for a text that opens with the line.
func refuseLine(node *yaml.Node, format string, args ...any) error {
	reason := fmt.Errorf(format, args...)
	return docrefusal.At(ptaherr.ParseError{Line: node.Line, Column: node.Column, Err: reason}, fmt.Sprintf("line %d: %v", node.Line, reason))
}

// Scalar is a scalar read as its text, whatever its YAML type: `10`, `true`
// and `PT1H` all read as written. A null reads as the empty string.
type Scalar string

// UnmarshalYAML reads a scalar node, and refuses any other.
func (s *Scalar) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode {
		return Refuse(value, "expected scalar, got %s", value.ShortTag())
	}
	if value.Tag == "!!null" {
		*s = ""
		return nil
	}
	*s = Scalar(value.Value)
	return nil
}

// List is a list of scalars, written as a sequence or as one comma-separated
// scalar. A null or an empty scalar reads as no list.
type List []string

// UnmarshalYAML reads a sequence or a scalar node, and refuses any other.
func (s *List) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.SequenceNode:
		values := make([]string, 0, len(value.Content))
		for _, item := range value.Content {
			var scalar Scalar
			if err := item.Decode(&scalar); err != nil {
				return err
			}
			values = append(values, string(scalar))
		}
		*s = values
	case yaml.ScalarNode:
		if value.Tag == "!!null" || value.Value == "" {
			*s = nil
			return nil
		}
		*s = strings.Split(value.Value, ",")
	default:
		return Refuse(value, "expected scalar or sequence, got %s", value.ShortTag())
	}
	return nil
}

// OrderedMap is a mapping read in the order its keys were written, which a Go
// map does not keep. Each value is read strictly: a key its type does not
// declare is refused.
type OrderedMap[V any] []Entry[V]

// Entry is one key of an [OrderedMap] and its value.
type Entry[V any] struct {
	Name  string
	Value V
}

// UnmarshalYAML reads a mapping node, refusing a key written twice. A null
// reads as no entries.
func (m *OrderedMap[V]) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode && value.Tag == "!!null" {
		*m = nil
		return nil
	}
	if value.Kind != yaml.MappingNode {
		return Refuse(value, "expected mapping, got %s", value.ShortTag())
	}

	pairs, err := entriesOf(value)
	if err != nil {
		return err
	}
	entries := make([]Entry[V], 0, len(pairs))
	for _, item := range pairs {
		var v V
		if err := DecodeKnownFields(item.value, &v); err != nil {
			return err
		}
		entries = append(entries, Entry[V]{Name: item.key.Value, Value: v})
	}

	*m = entries
	return nil
}

// DecodeKnownFields decodes node into target, refusing a key target's type
// does not declare, which yaml.Node.Decode alone does not.
func DecodeKnownFields[V any](node *yaml.Node, target *V) error {
	t := reflect.TypeFor[V]()
	if t.Kind() == reflect.Struct {
		if err := checkFields(node, t); err != nil {
			return err
		}
	}
	// Decode the original node so aliases still reach their anchors,
	// folded text retains its value and errors name the author's lines.
	return node.Decode(target)
}

// Mapping keys captured by an inline map belong to the selected owner.
// The schema reader checks those names after decoding.
func checkFields(node *yaml.Node, t reflect.Type) error {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node.Kind != yaml.MappingNode {
		return nil
	}
	known := make(map[string]bool)
	for field := range t.Fields() {
		name, opts, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if opts == "inline" {
			return nil
		}
		known[name] = true
	}
	pairs, err := entriesOf(node)
	if err != nil {
		return err
	}
	for _, item := range pairs {
		if !known[item.key.Value] {
			return refuseLine(item.key, "field %s not found in type %s", item.key.Value, t)
		}
	}
	return nil
}

type pair struct{ key, value *yaml.Node }

// entriesOf follows YAML merge precedence. Explicit keys take priority,
// then the first mapping in a merge sequence. Traverse each source once
// even when several merges share the same anchors.
func entriesOf(node *yaml.Node) ([]pair, error) {
	m := mappingReader{visited: make(map[*yaml.Node]bool), seen: make(map[string]bool)}
	if err := m.read(node); err != nil {
		return nil, err
	}
	return m.pairs, nil
}

type mappingReader struct {
	visited map[*yaml.Node]bool
	seen    map[string]bool
	pairs   []pair
}

func (m *mappingReader) read(node *yaml.Node) error {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if done, seen := m.visited[node]; seen {
		if !done {
			return refuseLine(node, "recursive YAML merge")
		}
		return nil
	}
	m.visited[node] = false
	switch node.Kind {
	case yaml.SequenceNode:
		for _, source := range node.Content {
			if err := m.read(source); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		if err := m.mapping(node); err != nil {
			return err
		}
	default:
		return refuseLine(node, "expected mapping for YAML merge")
	}
	m.visited[node] = true
	return nil
}
func (m *mappingReader) mapping(node *yaml.Node) error {
	var merge *yaml.Node
	keys := make(map[string]bool)
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if keys[key.Value] {
			return Refuse(key, "duplicate key %q", key.Value)
		}
		keys[key.Value] = true
		if key.ShortTag() == "!!merge" {
			merge = value
			continue
		}
		if !m.seen[key.Value] {
			m.seen[key.Value] = true
			m.pairs = append(m.pairs, pair{key, value})
		}
	}
	if merge != nil {
		return m.read(merge)
	}
	return nil
}
