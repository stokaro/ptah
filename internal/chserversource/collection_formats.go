package chserversource

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/annotation"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/yamlext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/internal/yamlvalue"
)

// The names of a named collection in the three formats besides SQL.
const (
	CollectionDirective = "ptah:schema:namedcollection"
	CollectionKey       = "named_collections"

	collectionBlock = "named_collection"
	itemBlock       = "item"
	overridableName = "overridable"
)

// CollectionAnnotations reads and writes the named collection directive. An
// export writes each value as the reference to its variable.
func CollectionAnnotations() annotation.Extension {
	return annotation.Extension{Owner: chcollection.Owner, Kinds: []schemaext.Kind{chcollection.Kind},
		Directives: []annotation.Directive{{Name: CollectionDirective, Description: "Declares a named collection on ClickHouse.",
			Scopes: []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Named collection name.", Value: "string", Required: true},
				{Name: "items", Description: "Keys and values as SQL writes them: `host = 'db', password = $PTAH_SECRET_DB_PASSWORD NOT OVERRIDABLE`. " +
					"`$PTAH_SECRET_NAME` reads the value from the environment variable of that name.", Value: "string", Required: true},
				{Name: "dialects", Description: "Comma-separated target dialects for this declaration.", Value: "list"},
			}}},
		Decode: decodeCollectionAnnotation, Coverage: annotation.Unlimited(CollectionCoverage),
		Encoder: collectionAnnotations{}, Retainer: collectionAnnotations{}, Encodes: []schemaext.Kind{chcollection.Kind}}
}

func decodeCollectionAnnotation(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	object, err := collectionAnnotation(declaration)
	if err != nil {
		return nil, &annotation.DeclarationError{Declaration: declaration, Err: err}
	}
	return []annotation.Contribution{{Object: &object, Source: declaration, Label: "named collection " + object.Ref.Name.Source}}, nil
}

func collectionAnnotation(declaration annotation.Declaration) (schemaext.Object, error) {
	if declaration.Directive != CollectionDirective {
		return schemaext.Object{}, fmt.Errorf("%w: unexpected named collection directive %q", schemaext.ErrInvalidValue, declaration.Directive)
	}
	targets, err := annotationTargets(declaration.Attributes, declaration.Targets)
	if err != nil {
		return schemaext.Object{}, err
	}
	items, err := parseItems(declaration.Attributes["items"])
	if err != nil {
		return schemaext.Object{}, fmt.Errorf("items: %w", err)
	}
	return declareCollection(declaration.Attributes["name"], items, declaration.Struct, targets)
}

// collectionAnnotations writes collections as directives and finds the ones a
// document holds already.
type collectionAnnotations struct{}

// EncodeAnnotations writes one directive for each collection.
func (collectionAnnotations) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	if err := requireContext(ctx, "named collection export"); err != nil {
		return annotation.EncodeResult{}, err
	}
	objects := slices.Clone(request.Objects)
	slices.SortFunc(objects, func(a, b schemaext.Object) int { return schemaext.CompareRefs(a.Ref, b.Ref) })
	var result annotation.EncodeResult
	for _, object := range objects {
		declared, err := declaredCollection(object)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		encoded := annotation.EncodedDirective{Directive: CollectionDirective, Placement: annotation.AfterViews, Attributes: []annotation.EncodedAttribute{
			{Name: "name", Value: object.Ref.Name.Source}, {Name: "items", Value: chcollection.FormatItems(object.Ref.Name.Source, declared.Items)}}}
		if statesTargets(object.Targets) {
			encoded.Targets = slices.Clone(object.Targets)
		}
		result.Directives = append(result.Directives, encoded)
	}
	return result, ctx.Err()
}

// RetainAnnotations reports the declarations an export keeps: those whose
// collection the exported schema holds unchanged.
func (collectionAnnotations) RetainAnnotations(ctx context.Context, request annotation.RetentionRequest) ([]bool, error) {
	return retained(ctx, request, collectionAnnotation)
}

// CollectionHCL reads and writes the `named_collection` block as Atlas
// documents it: one `item` block for each key, with its `value` and
// `overridable = ALLOW` or `DENY`. An export writes each value as the reference
// to its variable.
func CollectionHCL() hclext.Extension {
	return hclext.Extension{Owner: chcollection.Owner, Kinds: []schemaext.Kind{chcollection.Kind},
		Blocks: []hclext.Block{{Site: hclext.TopLevel, Type: collectionBlock, Naming: hclext.JoinedName, Dialects: ownTargets(), Unscoped: true,
			Children: []hclext.Child{{Type: itemBlock, Attributes: []hclext.Attribute{
				{Name: "value", Kind: hclext.Text}, {Name: overridableName, Kind: hclext.Text},
			}}}}},
		Decoder: collectionBlocks{}, Encoder: collectionBlocks{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return CollectionCoverage() },
	}
}

// collectionBlocks reads and writes the named collection blocks of one
// document.
type collectionBlocks struct{}

// DecodeHCL declares one collection for each block.
func (collectionBlocks) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	if err := requireContext(ctx, "named collection decoding"); err != nil {
		return hclext.Result{}, err
	}
	result := hclext.Result{Declarations: make([]hclext.Declaration, 0, len(request.Claims))}
	for i, claim := range request.Claims {
		object, err := hclCollection(claim)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations = append(result.Declarations, hclext.Declaration{Objects: []schemaext.Object{object}})
	}
	return result, ctx.Err()
}

func hclCollection(claim hclext.Claim) (schemaext.Object, error) {
	items := make([]chcollection.Item, len(claim.Children))
	for i, child := range claim.Children {
		value, written := child.Attributes["value"]
		if !written {
			return schemaext.Object{}, fmt.Errorf("%w: item %q needs a value", ptaherr.ErrMissingRequiredAttribute, child.Name)
		}
		item, err := declareItem(child.Name, value.Text)
		if err != nil {
			return schemaext.Object{}, err
		}
		if item.Overridable, err = overridable(child.Name, child.Attributes[overridableName].Text); err != nil {
			return schemaext.Object{}, err
		}
		items[i] = item
	}
	return declareCollection(claim.Name, items, "", nil)
}

// overridable reads the flag of a key: ALLOW and true, DENY and false, and
// nothing for a key that leaves it to the server.
func overridable(key, text string) (*bool, error) {
	switch strings.ToUpper(strings.TrimSpace(text)) {
	case "":
		return nil, nil
	case "ALLOW", "TRUE":
		return new(true), nil
	case "DENY", "FALSE":
		return new(false), nil
	}
	return nil, fmt.Errorf("%w: overridable of the key %q is ALLOW or DENY", ptaherr.ErrInvalidAttributeValue, key)
}

// EncodeHCL writes one block for each collection.
func (collectionBlocks) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	if err := requireContext(ctx, "named collection export"); err != nil {
		return hclext.EncodeResult{}, err
	}
	var result hclext.EncodeResult
	for _, object := range request.Objects {
		declared, err := declaredCollection(object)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		name := object.Ref.Name.Source
		block := hclext.EncodedBlock{Type: collectionBlock, Placement: hclext.AfterTables, SchemaRole: hclext.SchemaAddress, Name: name, Object: object.Ref,
			Targets: []string{platform.ClickHouse}, Path: "named_collections." + name}
		for _, item := range declared.Items {
			child := hclext.EncodedChild{Type: itemBlock, Name: item.Key, Attributes: []hclext.EncodedAttribute{
				{Name: "value", Value: hclext.Value{Kind: hclext.String, Text: "$" + chcollection.VariableOf(name, item)}}}}
			if item.Overridable != nil {
				word := "DENY"
				if *item.Overridable {
					word = "ALLOW"
				}
				child.Attributes = append(child.Attributes, hclext.EncodedAttribute{Name: overridableName, Value: hclext.Value{Kind: hclext.String, Text: word}})
			}
			block.Children = append(block.Children, child)
		}
		result.Blocks = append(result.Blocks, block)
	}
	return result, ctx.Err()
}

// CollectionYAML registers the named_collections section. A mapping key names
// the collection unless the entry has a name of its own.
func CollectionYAML() yamlext.Extension {
	return yamlext.Extension{Owner: chcollection.Owner, Kinds: []schemaext.Kind{chcollection.Kind},
		Sections: []yamlext.Section{{Key: CollectionKey, Decode: decodeCollectionYAML}}, Coverage: CollectionCoverage}
}

// yamlCollection is one entry. Items maps a key to its value, or to a mapping
// with its value and its flag.
type yamlCollection struct {
	StructName yamlvalue.Scalar `yaml:"struct_name"`
	Name       yamlvalue.Scalar `yaml:"name"`
	Items      yaml.Node        `yaml:"items"`
	Dialects   yaml.Node        `yaml:"dialects"`
}

func decodeCollectionYAML(decode func(any) error, _ yamlext.Tables) ([]yamlext.Contribution, error) {
	var entries map[string]yamlCollection
	if err := decode(&entries); err != nil {
		return nil, err
	}
	contributions := make([]yamlext.Contribution, 0, len(entries))
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		object, err := yamlCollectionObject(key, entries[key])
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", CollectionKey, key, err)
		}
		contributions = append(contributions, yamlext.Contribution{Object: &object, Label: "named collection " + object.Ref.Name.Source})
	}
	return contributions, nil
}

func yamlCollectionObject(key string, entry yamlCollection) (schemaext.Object, error) {
	targets, err := yamlTargets(entry.Dialects)
	if err != nil {
		return schemaext.Object{}, err
	}
	if entry.Items.Kind != yaml.MappingNode {
		return schemaext.Object{}, fmt.Errorf("%w: items is a mapping of keys to values", ptaherr.ErrInvalidAttributeValue)
	}
	items := make([]chcollection.Item, 0, len(entry.Items.Content)/2)
	for i := 0; i+1 < len(entry.Items.Content); i += 2 {
		item, err := yamlItem(entry.Items.Content[i].Value, entry.Items.Content[i+1])
		if err != nil {
			return schemaext.Object{}, err
		}
		items = append(items, item)
	}
	name := string(entry.Name)
	if name == "" {
		name = key
	}
	return declareCollection(name, items, string(entry.StructName), targets)
}

// yamlItem reads one key. An error names the key and its line, and never the
// value.
func yamlItem(key string, node *yaml.Node) (chcollection.Item, error) {
	value, flag := node, (*yaml.Node)(nil)
	if node.Kind == yaml.MappingNode {
		value = nil
		for i := 0; i+1 < len(node.Content); i += 2 {
			switch node.Content[i].Value {
			case "value":
				value = node.Content[i+1]
			case overridableName:
				flag = node.Content[i+1]
			default:
				return chcollection.Item{}, fmt.Errorf("%w: line %d: the key %q takes value and overridable, not %s",
					ptaherr.ErrUnknownAttribute, node.Content[i].Line, key, strconv.Quote(node.Content[i].Value))
			}
		}
	}
	if value == nil || value.Kind != yaml.ScalarNode || value.Tag == "!!null" {
		return chcollection.Item{}, fmt.Errorf("%w: line %d: the key %q needs one value", ptaherr.ErrInvalidAttributeValue, node.Line, key)
	}
	item, err := declareItem(key, value.Value)
	if err != nil || flag == nil {
		return item, err
	}
	item.Overridable, err = overridable(key, flag.Value)
	return item, err
}
