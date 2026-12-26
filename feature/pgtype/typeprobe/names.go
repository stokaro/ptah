package typeprobe

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/pgtypealias"
)

// writtenName is one name a declared type writes beside the text the held type
// has in its place.
type writtenName struct {
	declared *string
	held     string
	function bool
}

// is reports whether text is the held name, as the comparison reads the two.
func (n writtenName) is(text string) bool {
	if n.function {
		return pgtypealias.Reference(text) == pgtypealias.Reference(n.held)
	}
	return pgtypealias.Canonical(text) == pgtypealias.Canonical(n.held)
}

// withHeldNames returns desired with each name the session writes as the held
// type does in the held type's text; see [Service].
func withHeldNames(ctx context.Context, request schemaext.NormalizationRequest, desired schemaext.ObjectState) (schemaext.ObjectState, error) {
	observed, err := request.Current.Objects.All()
	if err != nil {
		return schemaext.ObjectState{}, err
	}
	held := make(map[objectidentity.Key]schemaext.Value, len(observed))
	for _, object := range observed {
		held[object.Ref.Key()] = object.Value
	}
	objects, err := desired.Objects.All()
	if err != nil {
		return schemaext.ObjectState{}, err
	}
	var asked []dbexprprobe.NameProbe
	written := make(map[int][]writtenName)
	for i, object := range objects {
		value, names := namesOf(object.Value, held[object.Ref.Key()])
		names = slices.DeleteFunc(names, func(name writtenName) bool {
			return !strings.Contains(*name.declared, ".") || name.is(*name.declared)
		})
		if len(names) == 0 {
			continue
		}
		objects[i].Value, written[i] = value, names
		for j, name := range names {
			bare, _ := withoutModifier(*name.declared)
			asked = append(asked, dbexprprobe.NameProbe{Key: nameKey(i, j), Name: bare, Function: name.function,
				Object: pgtype.Label(object.Ref) + " " + object.Ref.Path()})
		}
	}
	answers, err := dbexprprobe.ProbeNames(ctx, request.Session, request.Target, asked)
	if err != nil {
		return schemaext.ObjectState{}, err
	}
	for i, names := range written {
		changed := false
		for j, name := range names {
			answer := answers[nameKey(i, j)]
			_, modifier := withoutModifier(*name.declared)
			if answer.Resolved && name.is(withModifier(answer.Text, modifier)) {
				*name.declared, changed = name.held, true
			}
		}
		if !changed {
			continue
		}
		if desired.Objects, err = desired.Objects.Replace(objects[i]); err != nil {
			return schemaext.ObjectState{}, fmt.Errorf("spell %s as the server does: %w", objects[i].Ref.Path(), err)
		}
	}
	return desired, nil
}

// namesOf returns a copy of a declared type and the names in it that held, the
// type the database has under its identity, has a text for. A declaration the
// database does not hold has none.
func namesOf(declared, held schemaext.Value) (schemaext.Value, []writtenName) {
	switch declared := declared.(type) {
	case *pgtype.DesiredDomain:
		if held, ok := held.(*pgtype.ObservedDomain); ok {
			value := declared.Copy()
			return value, []writtenName{{declared: &value.BaseType, held: held.BaseType}}
		}
	case *pgtype.DesiredComposite:
		if held, ok := held.(*pgtype.ObservedComposite); ok {
			value := declared.Copy()
			var names []writtenName
			for i := range value.Attributes {
				at := slices.IndexFunc(held.Attributes, func(attribute pgtype.Attribute) bool { return attribute.Name == value.Attributes[i].Name })
				if at >= 0 {
					names = append(names, writtenName{declared: &value.Attributes[i].Type, held: held.Attributes[at].Type})
				}
			}
			return value, names
		}
	case *pgtype.DesiredRange:
		if held, ok := held.(*pgtype.ObservedRange); ok {
			value := declared.Copy()
			return value, []writtenName{
				{declared: &value.Subtype, held: held.Subtype},
				{declared: &value.Canonical, held: held.Canonical, function: true},
				{declared: &value.SubtypeDiff, held: held.SubtypeDiff, function: true},
			}
		}
	}
	return declared, nil
}

// nameKey identifies the name at position name of the declaration at position
// object.
func nameKey(object, name int) string { return strconv.Itoa(object) + "." + strconv.Itoa(name) }

// withoutModifier splits the modifier off a type name: public.vector(3)[] is
// public.vector[] and (3). The server's lookup of a type by name takes none.
func withoutModifier(name string) (bare, modifier string) {
	open, end := strings.IndexByte(name, '('), strings.LastIndexByte(name, ')')
	if open < 0 || end < open {
		return name, ""
	}
	return strings.TrimSpace(name[:open]) + name[end+1:], name[open : end+1]
}

// withModifier puts modifier back into name, before the brackets of an array.
func withModifier(name, modifier string) string {
	element := strings.TrimRight(name, "[]")
	return element + modifier + name[len(element):]
}
