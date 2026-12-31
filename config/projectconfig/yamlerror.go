package projectconfig

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// ptahConfigFlagName is the CLI flag that selects an explicit ptah.yaml path.
// It is spelled here rather than imported because internal/cli/internal/dbcli, which
// registers it, depends on this package. TestPtahConfigFlagNameMatchesCLI in
// internal/cli/internal/dbcli holds the two spellings together.
const ptahConfigFlagName = "config"

// atlasConfigExtension is the extension that makes --config read a path as an
// Atlas project config. Duplicated from the CLI rather than imported, because
// this package sits below it and the advice would otherwise invert the
// dependency (stokaro/ptah#1215).
const atlasConfigExtension = ".hcl"

// The go-yaml strict decoder reports rejected input against the Go type it was
// decoding into: `cannot unmarshal !!str `app` into []string`. That names a
// symbol the user cannot act on, and it does not name the key. So a document
// the decoder refuses is read again as a tree of nodes, beside the types it
// decodes into, and each mistake is reported by its key; see
// [ptahYAMLProblems]. The accepted keys come from the struct tags by
// reflection, so adding a ptah.yaml key updates the "supported keys are ..."
// list without a second edit.

var (
	// yamlFieldNotFoundPattern matches go-yaml's strict-mode unknown-key error.
	yamlFieldNotFoundPattern = regexp.MustCompile(`(?s)^line (\d+): field (.+) not found in type \S+$`)
	// yamlCannotUnmarshalPattern matches go-yaml's type-mismatch error. The
	// middle group is the optional excerpt of the offending scalar.
	yamlCannotUnmarshalPattern = regexp.MustCompile(`(?s)^line (\d+): cannot unmarshal (\S+)(?: .*?)? into (\S+)$`)
)

// ptahDocumentType is the Go type the whole document decodes into. A type
// mismatch reported against it means the file is not a YAML mapping at all,
// which is what pointing --config at an atlas.hcl looks like.
var ptahDocumentType = reflect.TypeFor[yamlDocument]()

// ptahYAMLField is one key a ptah.yaml block accepts and the type of its value.
type ptahYAMLField struct {
	key string
	typ reflect.Type
}

// ptahYAMLFields lists the keys a struct accepts in declaration order,
// expanding inline structs so the list matches what the strict decoder allows.
func ptahYAMLFields(structType reflect.Type) []ptahYAMLField {
	var fields []ptahYAMLField
	for field := range structType.Fields() {
		key, opts, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if strings.Contains(opts, "inline") {
			fields = append(fields, ptahYAMLFields(field.Type)...)
			continue
		}
		if key == "" || key == "-" {
			continue
		}
		fields = append(fields, ptahYAMLField{key: key, typ: field.Type})
	}
	return fields
}

func joinYAMLPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// ptahYAMLProblems reports the keys of a refused document that ptah.yaml does
// not have and the values of the wrong type, in the order of the document. It
// returns nothing for a document that does not parse.
func ptahYAMLProblems(data []byte) []string {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil || len(document.Content) == 0 {
		return nil
	}
	var walk ptahYAMLWalk
	walk.block(document.Content[0], ptahDocumentType, "")
	return walk.problems
}

// ptahYAMLWalk compares a document with the types it decodes into. It goes
// down one type level with every step, so an alias cannot make it loop.
type ptahYAMLWalk struct {
	problems []string
	// env is the path of the env the walk is in, and empty outside the env
	// mapping.
	env string
}

func (w *ptahYAMLWalk) addf(node *yaml.Node, format string, args ...any) {
	w.problems = append(w.problems, fmt.Sprintf("line %d: ", node.Line)+fmt.Sprintf(format, args...))
}

// value checks the value of the key at path.
func (w *ptahYAMLWalk) value(node *yaml.Node, typ reflect.Type, path string) {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	// The decoder reads a null as a key that is not set, whatever its type.
	if node.ShortTag() == "!!null" {
		return
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.Struct:
		if node.Kind != yaml.MappingNode {
			w.addf(node, "cannot read %s as the %s %s block", node.ShortTag(), PtahFileName, path)
			return
		}
		w.block(node, typ, path)
	case reflect.Map:
		w.environments(node, typ, path)
	default:
		// The decoder itself says whether it accepts the value, so this check
		// and the read cannot disagree.
		if err := node.Decode(reflect.New(typ).Interface()); err != nil {
			w.addf(wrongPtahYAMLElement(node, typ), "%q must be %s", path, ptahYAMLValueWords(typ))
		}
	}
}

// wrongPtahYAMLElement returns the first element of a refused list that the
// decoder does not accept, so the message gives its line, or node itself where
// the value is not a list.
func wrongPtahYAMLElement(node *yaml.Node, typ reflect.Type) *yaml.Node {
	if typ.Kind() != reflect.Slice || node.Kind != yaml.SequenceNode {
		return node
	}
	for _, element := range node.Content {
		if err := element.Decode(reflect.New(typ.Elem()).Interface()); err != nil {
			return element
		}
	}
	return node
}

// environments checks the env mapping, the one ptah.yaml mapping whose keys
// the author chooses.
func (w *ptahYAMLWalk) environments(node *yaml.Node, typ reflect.Type, path string) {
	if node.Kind != yaml.MappingNode {
		w.addf(node, "%q must be a mapping of environment names", path)
		return
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.ShortTag() == "!!merge" {
			continue
		}
		name := joinYAMLPath(path, key.Value)
		if value.Kind != yaml.MappingNode && value.Kind != yaml.AliasNode && value.ShortTag() != "!!null" {
			w.addf(value, "%q must be a mapping of %s keys", name, PtahFileName)
			continue
		}
		w.env = name
		w.value(value, typ.Elem(), name)
		w.env = ""
	}
}

// block checks the keys of the mapping at path against the fields of typ. A
// merged mapping is read where the file writes it out, not through its alias.
func (w *ptahYAMLWalk) block(node *yaml.Node, typ reflect.Type, path string) {
	fields := ptahYAMLFields(typ)
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.ShortTag() == "!!merge" {
			if value.Kind == yaml.MappingNode {
				w.block(value, typ, path)
			}
			continue
		}
		at := slices.IndexFunc(fields, func(field ptahYAMLField) bool { return field.key == key.Value })
		if at < 0 {
			w.unknownKey(key, fields, path)
			continue
		}
		w.value(value, fields[at].typ, joinYAMLPath(path, key.Value))
	}
}

// unknownKey names a key no field has, under the block it stands in. A block
// takes the same keys in every env, so the env is left out of its name.
func (w *ptahYAMLWalk) unknownKey(key *yaml.Node, fields []ptahYAMLField, path string) {
	where := ""
	if block := strings.TrimPrefix(strings.TrimPrefix(path, w.env), "."); block != "" {
		where = " under " + block
	}
	supported := make([]string, 0, len(fields))
	for _, field := range fields {
		supported = append(supported, field.key)
	}
	w.addf(key, "unknown %s key %q%s; supported keys are %s",
		PtahFileName, key.Value, where, strings.Join(supported, ", "))
}

// ptahYAMLValueWords says what a value of typ is in the words of the file.
func ptahYAMLValueWords(typ reflect.Type) string {
	switch typ.Kind() {
	case reflect.Slice:
		return "a list of strings"
	case reflect.Bool:
		return "true or false"
	case reflect.Int, reflect.Int64:
		return "a whole number that fits in 64 bits"
	default:
		return "a string"
	}
}

// ptahConfigSource says how the config file was selected, which decides
// whether a diagnostic can point at the --config flag.
type ptahConfigSource int

const (
	// discoveredPtahConfig is the conventional ./ptah.yaml path.
	discoveredPtahConfig ptahConfigSource = iota
	// explicitPtahConfig is a path the user passed with --config.
	explicitPtahConfig
)

// translatePtahYAMLError rewrites a go-yaml decoder error over data into
// ptah.yaml terms. It never returns a message containing a Go type.
func translatePtahYAMLError(err error, data []byte, filename string, source ptahConfigSource) error {
	lines := ptahYAMLErrorLines(err)

	// A type mismatch against the document type means the file is not a YAML
	// mapping. When the path came from --config, the actionable fact is what
	// --config accepts, not which YAML node kind was found.
	if found, line, ok := ptahYAMLRootMismatch(lines); ok {
		if source == explicitPtahConfig {
			return fmt.Errorf(
				"--%s takes a %s file, and %s is not a YAML mapping (line %s: found %s); an Atlas project config is discovered as ./%s, named on --%s when it ends in %s, and selected with --env",
				ptahConfigFlagName,
				PtahFileName,
				filename,
				line,
				found,
				AtlasFileName,
				ptahConfigFlagName,
				atlasConfigExtension,
			)
		}
		return fmt.Errorf(
			"failed to parse ptah config %s: line %s: expected a YAML mapping of %s keys, found %s",
			filename,
			line,
			PtahFileName,
			found,
		)
	}

	translated := translatePtahYAMLLines(lines, data)
	if len(translated) == 1 {
		return fmt.Errorf("failed to parse ptah config %s: %s", filename, translated[0])
	}
	return fmt.Errorf(
		"failed to parse ptah config %s:\n  %s",
		filename,
		strings.Join(translated, "\n  "),
	)
}

// ptahYAMLErrorLines splits a decoder error into its individual complaints.
func ptahYAMLErrorLines(err error) []string {
	var typeErr *yaml.TypeError
	if errors.As(err, &typeErr) && len(typeErr.Errors) > 0 {
		return typeErr.Errors
	}
	return []string{err.Error()}
}

// ptahYAMLRootMismatch reports the node kind and line of a type mismatch
// against the document type, which is what a non-mapping file produces.
func ptahYAMLRootMismatch(lines []string) (found, line string, ok bool) {
	for _, raw := range lines {
		match := yamlCannotUnmarshalPattern.FindStringSubmatch(raw)
		if match != nil && match[3] == ptahDocumentType.String() {
			return match[2], match[1], true
		}
	}
	return "", "", false
}

// translatePtahYAMLLines says what the decoder's complaints mean. An unknown
// key and a value of the wrong type name a Go type, so they are replaced by
// what [ptahYAMLProblems] finds in data. The other complaints, such as a
// syntax error or a key written twice, are already in the words of the file.
func translatePtahYAMLLines(lines []string, data []byte) []string {
	var typed, translated []string
	for _, line := range lines {
		if match := yamlFieldNotFoundPattern.FindStringSubmatch(line); match != nil {
			typed = append(typed, fmt.Sprintf("line %s: unknown %s key %q", match[1], PtahFileName, match[2]))
			continue
		}
		if match := yamlCannotUnmarshalPattern.FindStringSubmatch(line); match != nil {
			typed = append(typed, fmt.Sprintf("line %s: a value has the wrong type for its %s key", match[1], PtahFileName))
			continue
		}
		translated = append(translated, line)
	}
	if len(typed) == 0 {
		return translated
	}
	// The walk does not follow a merged alias, so a mistake it does not find
	// keeps the line the decoder gave it.
	if problems := ptahYAMLProblems(data); len(problems) > 0 {
		typed = problems
	}
	return append(typed, translated...)
}
