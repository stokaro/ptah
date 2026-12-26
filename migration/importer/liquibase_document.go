package importer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	yaml "go.yaml.in/yaml/v3"
)

// A YAML or JSON changelog is decoded into one tree of map[string]any, []any,
// string and nil. Every scalar in it is a string that spells the value the way
// the author wrote it, so a date stays a date and an integer keeps every digit:
// a decoder's own time.Time and float64 cannot be printed back as the text they
// came from. An id, an attribute and the text of a change all come from this
// tree, so one value is spelled one way wherever it is read.

// decodeLiquibaseYAML decodes a YAML document into the tree described above.
//
// The first decode checks the document and discards the result. It is the one
// that counts how far aliases expand, over the whole document; the decode of
// [liquibaseYAMLValue] starts a decoder per collection and would not. A second
// document is refused, as Liquibase refuses it: the changesets in it would not be
// read.
func decodeLiquibaseYAML(content []byte) (any, error) {
	var checked, second any
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	if err := decoder.Decode(&checked); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	switch err := decoder.Decode(&second); {
	case err == nil:
		return nil, errors.New("the file holds a second YAML document; write every changeset into one document")
	case !errors.Is(err, io.EOF):
		return nil, err
	}
	var document liquibaseYAMLValue
	if err := yaml.Unmarshal(content, &document); err != nil {
		return nil, err
	}
	return document.value, nil
}

// liquibaseYAMLValue is one YAML value whose scalars are read from the
// document's text. The decoder hands it a node with aliases resolved, and
// merges `<<` keys into the mapping it fills.
type liquibaseYAMLValue struct {
	value any
}

func (v *liquibaseYAMLValue) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.MappingNode:
		var mapping map[string]liquibaseYAMLValue
		if err := node.Decode(&mapping); err != nil {
			return err
		}
		tree := make(map[string]any, len(mapping))
		for key, entry := range mapping {
			tree[key] = entry.value
		}
		v.value = tree
	case yaml.SequenceNode:
		var list []liquibaseYAMLValue
		if err := node.Decode(&list); err != nil {
			return err
		}
		tree := make([]any, 0, len(list))
		for _, entry := range list {
			tree = append(tree, entry.value)
		}
		v.value = tree
	default:
		scalar, err := liquibaseYAMLScalar(node)
		if err != nil {
			return err
		}
		v.value = scalar
	}
	return nil
}

// liquibaseDecimalInteger is an integer whose YAML spelling is also its SQL
// spelling.
var liquibaseDecimalInteger = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)$`)

// liquibaseYAMLScalar spells a YAML scalar.
//
// The text of the document is the answer, except where YAML gives that text a
// meaning SQL does not. `0x10`, `010` and `1_000` are the integers 16, 8 and
// 1000 in YAML, and Liquibase writes those, so an integer in such a spelling is
// written in decimal. The digit separators of a floating-point number go for
// the same reason, and a boolean is written `true` or `false` whatever its
// letter case.
func liquibaseYAMLScalar(node *yaml.Node) (string, error) {
	switch node.ShortTag() {
	case "!!int":
		if liquibaseDecimalInteger.MatchString(node.Value) {
			return node.Value, nil
		}
		var integer any
		if err := node.Decode(&integer); err != nil {
			return "", err
		}
		return fmt.Sprint(integer), nil
	case "!!float":
		return strings.ReplaceAll(node.Value, "_", ""), nil
	case "!!bool":
		var flag bool
		if err := node.Decode(&flag); err != nil {
			return "", err
		}
		return strconv.FormatBool(flag), nil
	case "!!binary":
		var decoded string
		if err := node.Decode(&decoded); err != nil {
			return "", err
		}
		return decoded, nil
	default:
		return node.Value, nil
	}
}

// decodeLiquibaseJSON decodes a JSON document into the tree described above.
func decodeLiquibaseJSON(content []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("text follows the end of the document")
	}
	return liquibaseJSONTree(document), nil
}

// liquibaseJSONTree spells the scalars of a decoded JSON value: a number by its
// text in the document, and a boolean as `true` or `false`.
func liquibaseJSONTree(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, entry := range typed {
			typed[key] = liquibaseJSONTree(entry)
		}
		return typed
	case []any:
		for index, entry := range typed {
			typed[index] = liquibaseJSONTree(entry)
		}
		return typed
	case json.Number:
		return typed.String()
	case bool:
		return strconv.FormatBool(typed)
	default:
		return typed
	}
}

// liquibaseEntryShape describes an entry of databaseChangeLog that is not a
// mapping with one key, for the refusal that names it.
func liquibaseEntryShape(entry any) string {
	switch typed := entry.(type) {
	case map[string]any:
		if len(typed) == 0 {
			return "is a mapping with no keys"
		}
		return "holds the keys " + strings.Join(slices.Sorted(maps.Keys(typed)), ", ")
	case []any:
		return "is a list"
	default:
		return fmt.Sprintf("is the text %q", typed)
	}
}
