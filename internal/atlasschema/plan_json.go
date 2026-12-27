package atlasschema

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"ptah.run/core/schemaext"
)

// A reviewer and an executor must see the same members. CanonicalJSON
// rejects duplicate keys and trailing data. The typed JSON decoder also
// accepts case variants, so compare names against the plan tags first.
func validatePlanJSON(contents []byte) error {
	canonical, err := schemaext.CanonicalJSON(contents)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(canonical))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	return checkPlanKeys(value, reflect.TypeFor[PlanFile]())
}

func checkPlanKeys(value any, typ reflect.Type) error {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.Struct:
		fields, ok := value.(map[string]any)
		if !ok {
			return nil
		} // The typed decoder reports type errors.
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			field, ok := planField(typ, name)
			if !ok {
				return fmt.Errorf("json: unknown field %q", name)
			}
			if err := checkPlanKeys(fields[name], field); err != nil {
				return err
			}
		}
	case reflect.Slice:
		// Native payloads have an owner-defined schema.
		if typ == reflect.TypeFor[json.RawMessage]() {
			return nil
		}
		items, _ := value.([]any)
		for _, item := range items {
			if err := checkPlanKeys(item, typ.Elem()); err != nil {
				return err
			}
		}
	}
	return nil
}

func planField(typ reflect.Type, name string) (reflect.Type, bool) {
	for field := range typ.Fields() {
		key, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if key != "" && key != "-" && key == name {
			return field.Type, true
		}
	}
	return nil, false
}
