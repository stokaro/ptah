package storedschema

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/featurejson"
)

// The codec writes every exported field of a [catalog.Database] under its Go
// name. The JSON tags of the catalog leave out the fields that describe the
// read, such as its dependencies and owners out of scope, and a comparison
// reads those too. A schema that lost one could compare clean where a replay
// does not, so a value the codec has no exact form for is an error.
//
// A nil slice, map or pointer is null, a pointer is a list of its one element,
// and a map is a list of pairs, so each state of a value has one form.

var (
	facetsType   = reflect.TypeFor[schemaext.Facets]()
	objectsType  = reflect.TypeFor[schemaext.Objects]()
	objectType   = reflect.TypeFor[schemaext.Object]()
	coverageType = reflect.TypeFor[schemaext.Coverage]()

	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

var errNotExact = errors.New("the schema has no exact stored form")

type codec struct {
	ctx      context.Context
	registry schemaext.Registry
}

// encodeDatabase returns the stored form of db after it checked that the form
// reads back as db.
func encodeDatabase(ctx context.Context, registry schemaext.Registry, db *catalog.Database) (json.RawMessage, error) {
	c := codec{ctx: ctx, registry: registry}
	encoded, err := c.encode(reflect.ValueOf(db).Elem())
	if err != nil {
		return nil, err
	}
	decoded, err := decodeDatabase(ctx, registry, encoded)
	if err != nil {
		return nil, fmt.Errorf("read the stored schema back: %w", err)
	}
	if path := difference(reflect.ValueOf(db).Elem(), reflect.ValueOf(decoded).Elem(), ""); path != "" {
		return nil, fmt.Errorf("%w: %s reads back as another value", errNotExact, path)
	}
	return encoded, nil
}

func decodeDatabase(ctx context.Context, registry schemaext.Registry, encoded json.RawMessage) (*catalog.Database, error) {
	var db catalog.Database
	c := codec{ctx: ctx, registry: registry}
	if err := c.decode(encoded, reflect.ValueOf(&db).Elem()); err != nil {
		return nil, err
	}
	return &db, nil
}

func ownedByFeatures(t reflect.Type) bool {
	return t == facetsType || t == objectsType || t == objectType || t == coverageType
}

func encodesItself(t reflect.Type) bool {
	return t.Implements(jsonMarshaler) || t.Implements(textMarshaler)
}

func (c codec) encode(value reflect.Value) (json.RawMessage, error) {
	t := value.Type()
	switch {
	case ownedByFeatures(t):
		return featurejson.Marshal(c.ctx, c.registry, schemaext.Observed, value.Interface())
	case encodesItself(t):
		return json.Marshal(value.Interface())
	}
	switch t.Kind() {
	case reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return json.Marshal(value.Interface())
	case reflect.Pointer:
		if value.IsNil() {
			return json.RawMessage("null"), nil
		}
		return c.encodeList(1, func(int) (json.RawMessage, error) { return c.encode(value.Elem()) })
	case reflect.Slice:
		if value.IsNil() {
			return json.RawMessage("null"), nil
		}
		return c.encodeList(value.Len(), func(i int) (json.RawMessage, error) { return c.encode(value.Index(i)) })
	case reflect.Map:
		return c.encodeMap(value)
	case reflect.Struct:
		return c.encodeStruct(value)
	}
	return nil, fmt.Errorf("%w: a value of type %s", errNotExact, t)
}

func (c codec) encodeList(count int, element func(int) (json.RawMessage, error)) (json.RawMessage, error) {
	elements := make([]json.RawMessage, count)
	for i := range elements {
		encoded, err := element(i)
		if err != nil {
			return nil, err
		}
		elements[i] = encoded
	}
	return json.Marshal(elements)
}

// encodeMap writes the pairs in the order of their keys, so equal maps have
// one form.
func (c codec) encodeMap(value reflect.Value) (json.RawMessage, error) {
	if value.IsNil() {
		return json.RawMessage("null"), nil
	}
	pairs := make([][2]json.RawMessage, 0, value.Len())
	for entry := value.MapRange(); entry.Next(); {
		key, err := c.encode(entry.Key())
		if err != nil {
			return nil, err
		}
		element, err := c.encode(entry.Value())
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, [2]json.RawMessage{key, element})
	}
	slices.SortFunc(pairs, func(a, b [2]json.RawMessage) int { return bytes.Compare(a[0], b[0]) })
	return json.Marshal(pairs)
}

func (c codec) encodeStruct(value reflect.Value) (json.RawMessage, error) {
	t := value.Type()
	fields := make(map[string]json.RawMessage)
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			return nil, fmt.Errorf("%w: the field %s of %s", errNotExact, field.Name, t)
		}
		// Only the zero value is left out. An empty list is not one.
		if value.Field(i).IsZero() {
			continue
		}
		encoded, err := c.encode(value.Field(i))
		if err != nil {
			return nil, err
		}
		fields[field.Name] = encoded
	}
	return json.Marshal(fields)
}

func (c codec) decode(encoded json.RawMessage, target reflect.Value) error {
	t := target.Type()
	switch {
	case ownedByFeatures(t):
		return featurejson.Unmarshal(c.ctx, c.registry, schemaext.Observed, encoded, target.Addr().Interface())
	case encodesItself(t):
		return json.Unmarshal(encoded, target.Addr().Interface())
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice:
		return c.decodeList(encoded, target)
	case reflect.Map:
		return c.decodeMap(encoded, target)
	case reflect.Struct:
		return c.decodeStruct(encoded, target)
	default:
		return json.Unmarshal(encoded, target.Addr().Interface())
	}
}

func (c codec) decodeList(encoded json.RawMessage, target reflect.Value) error {
	var elements []json.RawMessage
	if err := json.Unmarshal(encoded, &elements); err != nil {
		return err
	}
	if elements == nil {
		return nil
	}
	if target.Kind() == reflect.Pointer {
		if len(elements) != 1 {
			return fmt.Errorf("a stored pointer has %d elements", len(elements))
		}
		target.Set(reflect.New(target.Type().Elem()))
		return c.decode(elements[0], target.Elem())
	}
	target.Set(reflect.MakeSlice(target.Type(), len(elements), len(elements)))
	for i, element := range elements {
		if err := c.decode(element, target.Index(i)); err != nil {
			return err
		}
	}
	return nil
}

func (c codec) decodeMap(encoded json.RawMessage, target reflect.Value) error {
	var pairs [][2]json.RawMessage
	if err := json.Unmarshal(encoded, &pairs); err != nil {
		return err
	}
	if pairs == nil {
		return nil
	}
	t := target.Type()
	target.Set(reflect.MakeMapWithSize(t, len(pairs)))
	for _, pair := range pairs {
		key, element := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
		if err := errors.Join(c.decode(pair[0], key), c.decode(pair[1], element)); err != nil {
			return err
		}
		target.SetMapIndex(key, element)
	}
	return nil
}

func (c codec) decodeStruct(encoded json.RawMessage, target reflect.Value) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return err
	}
	for name, content := range fields {
		field := target.FieldByName(name)
		if !field.IsValid() {
			return fmt.Errorf("%s has no field %s", target.Type(), name)
		}
		if err := c.decode(content, field); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// difference returns the path of a value that a and b do not share, or "".
// [reflect.DeepEqual] does not do, because equal feature objects can be held
// in different layers.
func difference(a, b reflect.Value, path string) string {
	t := a.Type()
	switch {
	case t == facetsType || t == objectsType || t == coverageType:
		if a.MethodByName("Equal").Call([]reflect.Value{b})[0].Bool() {
			return ""
		}
		return path
	case t.Kind() == reflect.Pointer && !a.IsNil() && !b.IsNil():
		return difference(a.Elem(), b.Elem(), path)
	case t.Kind() == reflect.Slice && a.IsNil() == b.IsNil() && a.Len() == b.Len():
		for i := range a.Len() {
			if found := difference(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", path, i)); found != "" {
				return found
			}
		}
		return ""
	case t.Kind() == reflect.Struct && !encodesItself(t):
		for i := range t.NumField() {
			if found := difference(a.Field(i), b.Field(i), path+"."+t.Field(i).Name); found != "" {
				return found
			}
		}
		return ""
	case reflect.DeepEqual(a.Interface(), b.Interface()):
		return ""
	}
	return path
}
