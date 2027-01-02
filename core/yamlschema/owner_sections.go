package yamlschema

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/internal/docrefusal"
	"ptah.run/internal/yamlvalue"
)

// ownKeys are the top-level keys the frontend reads itself, from the yaml tags
// of [document]. An owner section that took one of them would never be
// handed to its owner.
var ownKeys = sync.OnceValue(func() []string { return yamlKeys(reflect.TypeFor[document]()) })

// entryKeys are the keys the frontend reads itself in each entry an owner
// adds keys to.
var entryKeys = sync.OnceValue(func() map[string][]string {
	return map[string][]string{
		yamlext.EntryTable:            yamlKeys(reflect.TypeFor[tableSpec]()),
		yamlext.EntryIndex:            yamlKeys(reflect.TypeFor[indexSpec]()),
		yamlext.EntryColumn:           yamlKeys(reflect.TypeFor[fieldSpec]()),
		yamlext.EntryFunction:         yamlKeys(reflect.TypeFor[functionSpec]()),
		yamlext.EntryMaterializedView: yamlKeys(reflect.TypeFor[matViewSpec]()),
		yamlext.EntryRole:             yamlKeys(reflect.TypeFor[roleSpec]()),
	}
})

// yamlKeys are the keys the yaml tags of a struct type name.
func yamlKeys(structType reflect.Type) []string {
	var keys []string
	for field := range structType.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name != "" {
			keys = append(keys, name)
		}
	}
	return keys
}

// checkOwnedKeys refuses a top-level key the frontend does not read and no
// selected owner reads, naming its line, as the decoder refuses an unknown key
// of the frontend's own types. It refuses an owner section that takes the
// name of one of the frontend's own keys too.
func checkOwnedKeys(owners yamlext.Set, data []byte, owned map[string]yaml.Node) error {
	for _, key := range owners.SectionKeys() {
		if slices.Contains(ownKeys(), key) {
			owner, _ := owners.Section(key)
			return &docrefusal.CallerError{Err: fmt.Errorf("parse YAML schema: YAML key %q of %s takes the name of one of the frontend's own", key, owner)}
		}
	}
	for entry, own := range entryKeys() {
		for _, key := range owners.EntryKeys(entry) {
			if slices.Contains(own, key) {
				return &docrefusal.CallerError{Err: fmt.Errorf("parse YAML schema: key %q an owner adds to %s takes the name of one of the frontend's own", key, entry)}
			}
			for _, read := range owners.EntryReads(entry, key) {
				if !slices.Contains(own, read) {
					return &docrefusal.CallerError{Err: fmt.Errorf("parse YAML schema: the owner of key %q of %s reads %q with it, which is not a key of the frontend's own", key, entry, read)}
				}
			}
		}
	}
	for _, key := range sortedKeys(owned) {
		if _, read := owners.Section(key); !read {
			return refuseAt(keyNode(data, key), "unknown key %q", key)
		}
	}
	return nil
}

// ownedKeys sorts the keys an entry holds that the frontend does not read
// itself: the scalars of an owner, keyed by name, and the keys whose value an
// owner reads as a section. A key no selected owner reads is refused as
// unknown, naming the line of its value. origin names the entry.
func ownedKeys(owners yamlext.Set, entry, origin string, owned map[string]yaml.Node) (map[string]string, []string, error) {
	scalars := make(map[string]string)
	var sections []string
	for _, key := range sortedKeys(owned) {
		node := owned[key]
		found, scalar := owners.EntryKey(entry, key)
		switch {
		case !found:
			return nil, nil, refuseAt(&node, "unknown key %q of %s", key, origin)
		case !scalar:
			sections = append(sections, key)
		default:
			var value yamlvalue.Scalar
			if err := node.Decode(&value); err != nil {
				return nil, nil, docrefusal.At(ptaherr.ParseError{Line: node.Line, Column: node.Column, Err: fmt.Errorf("%s: key %q: %w", origin, key, err)},
					fmt.Sprintf("%s: line %d: key %q: %v", origin, node.Line, key, err))
			}
			scalars[key] = string(value)
		}
	}
	return scalars, sections, nil
}

// addTableSections hands each owner key of a table entry whose value is not a
// scalar to its owner, and joins what the owner declares: an object to the
// document's feature objects, a facet to the table, the last one db holds.
func addTableSections(db *schemamodel.Database, owners yamlext.Set, data []byte, table yamlext.Table, keys []string) error {
	for _, key := range keys {
		if owners.DocumentKey(yamlext.EntryTable, key) {
			continue
		}
		contributions, err := owners.DecodeEntrySection(key, func(target any) error {
			return decodeTableSection(data, table.Key, key, target)
		}, table)
		if err != nil {
			return err
		}
		for _, contribution := range contributions {
			contribution.Table = len(db.Tables) - 1
			if err := contribute(db, fmt.Sprintf("table %q", table.Key), contribution); err != nil {
				return err
			}
		}
	}
	return nil
}

// decodeTableSection unmarshals the value of key in the entry tableKey of the
// tables key into target, refusing a key target's type does not declare. It
// decodes the whole document again, so a refusal names the line the author
// wrote.
func decodeTableSection(data []byte, tableKey, key string, target any) error {
	value := reflect.ValueOf(target)
	if value.Kind() != reflect.Pointer || value.IsNil() {
		return &docrefusal.CallerError{Err: fmt.Errorf("decode key %q of table %q: the target is not a non-nil pointer", key, tableKey)}
	}
	rest := reflect.StructField{Name: "Rest", Type: reflect.TypeFor[map[string]yaml.Node](), Tag: `yaml:",inline"`}
	entry := reflect.StructOf([]reflect.StructField{
		{Name: "Section", Type: value.Type().Elem(), Tag: reflect.StructTag(fmt.Sprintf("yaml:%q", key))}, rest,
	})
	wrapper := reflect.New(reflect.StructOf([]reflect.StructField{
		{Name: "Tables", Type: reflect.MapOf(reflect.TypeFor[string](), entry), Tag: `yaml:"tables"`}, rest,
	}))
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(wrapper.Interface()); err != nil {
		return undecodable("parse YAML schema", err)
	}
	found := wrapper.Elem().Field(0).MapIndex(reflect.ValueOf(tableKey))
	if !found.IsValid() {
		return fmt.Errorf("decode key %q of table %q: the document declares no such table", key, tableKey)
	}
	value.Elem().Set(found.Field(0))
	return nil
}

// keyNode returns the node of a top-level key, or one without a position when
// the document does not parse as a mapping.
func keyNode(data []byte, key string) *yaml.Node {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil || len(root.Content) == 0 {
		return &yaml.Node{}
	}
	mapping := root.Content[0]
	for index := 0; index+1 < len(mapping.Content); index += 2 {
		if mapping.Content[index].Value == key {
			return mapping.Content[index]
		}
	}
	return &yaml.Node{}
}

// decodeSection unmarshals the value of the top-level key in data into
// target, refusing a key target's type does not declare. It decodes the whole
// document again, so a refusal names the line the author wrote.
func decodeSection(data []byte, key string, target any) error {
	value := reflect.ValueOf(target)
	if value.Kind() != reflect.Pointer || value.IsNil() {
		return &docrefusal.CallerError{Err: fmt.Errorf("decode YAML key %q: the target is not a non-nil pointer", key)}
	}
	wrapper := reflect.New(reflect.StructOf([]reflect.StructField{
		{Name: "Section", Type: value.Type().Elem(), Tag: reflect.StructTag(fmt.Sprintf("yaml:%q", key))},
		{Name: "Rest", Type: reflect.TypeFor[map[string]yaml.Node](), Tag: `yaml:",inline"`},
	}))
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(wrapper.Interface()); err != nil {
		return undecodable("parse YAML schema", err)
	}
	value.Elem().Set(wrapper.Elem().Field(0))
	return nil
}

// addOwnerSections hands each owner section of the document to the owner
// that reads it, and joins what the owner declares: an object to the
// document's feature objects, a facet to the table it names. data is the
// document, which the owner's decoder reads its section from.
func (d document) addOwnerSections(db *schemamodel.Database, owners yamlext.Set, data []byte) error {
	tables := d.documentTables(db)
	for _, key := range sortedKeys(d.Owned) {
		if owners.DocumentKey("", key) {
			continue
		}
		contributions, err := owners.Decode(key, func(target any) error { return decodeSection(data, key, target) }, tables)
		if err != nil {
			return err
		}
		for _, contribution := range contributions {
			if err := contribute(db, key, contribution); err != nil {
				return err
			}
		}
	}
	return nil
}

// documentTables are the document's tables as an owner reads them. db holds
// them in the order of their keys.
func (d document) documentTables(db *schemamodel.Database) yamlext.Tables {
	tables := make(yamlext.Tables, 0, len(db.Tables))
	for index, key := range sortedKeys(d.Tables) {
		table := db.Tables[index]
		tables = append(tables, yamlext.Table{Key: key, Schema: table.Schema, Name: table.Name, Struct: table.StructName})
	}
	return tables
}

// contribute joins what an owner declared to the document's schema. key
// names what declared it in a refusal.
func contribute(db *schemamodel.Database, key string, contribution yamlext.Contribution) error {
	if contribution.Object != nil {
		objects, err := db.FeatureObjects.With(*contribution.Object)
		if err != nil {
			return fmt.Errorf("%s: %s: %w", key, contribution.Label, err)
		}
		db.FeatureObjects = objects
		return nil
	}
	table := &db.Tables[contribution.Table]
	target, what, err := facetTarget(db, table, contribution)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	facets, err := target.With(contribution.Facet)
	if err != nil {
		return fmt.Errorf("%s: %s declares %s twice: %w", key, what, contribution.Label, schemaext.ErrDuplicate)
	}
	if len(contribution.Targets) > 0 {
		if facets, err = facets.WithTargetScope(contribution.Facet.Kind(), contribution.Targets...); err != nil {
			return err
		}
	}
	*target = facets
	return nil
}

// facetTarget returns the facets a contribution's facet joins: those of its
// table, or of the column or the index of the table it names, with what holds
// them for a refusal. A column or an index the table does not declare is
// refused.
func facetTarget(db *schemamodel.Database, table *schemamodel.Table, contribution yamlext.Contribution) (*schemaext.Facets, string, error) {
	switch {
	case contribution.Column != "":
		for i := range db.Fields {
			if field := &db.Fields[i]; field.StructName == table.StructName && field.Name == contribution.Column {
				return &field.Facets, fmt.Sprintf("column %q of table %q", field.Name, table.Name), nil
			}
		}
		return nil, "", fmt.Errorf("%w: %s names column %q, which table %q does not declare", schemaext.ErrInvalidValue, contribution.Label, contribution.Column, table.Name)
	case contribution.Index != "":
		for i := range db.Indexes {
			if index := &db.Indexes[i]; index.Name == contribution.Index && indexOf(*index, *table) {
				return &index.Facets, fmt.Sprintf("index %q of table %q", index.Name, table.Name), nil
			}
		}
		return nil, "", fmt.Errorf("%w: %s names index %q, which table %q does not declare", schemaext.ErrInvalidValue, contribution.Label, contribution.Index, table.Name)
	}
	return &table.Facets, fmt.Sprintf("table %q", table.Name), nil
}

// indexOf reports whether an index belongs to table: one of the table's
// entry, by its struct, or a top-level one that names the table.
func indexOf(index schemamodel.Index, table schemamodel.Table) bool {
	if index.StructName != "" {
		return index.StructName == table.StructName
	}
	return index.TableName == table.Name || (table.Schema != "" && index.TableName == table.Schema+"."+table.Name)
}
