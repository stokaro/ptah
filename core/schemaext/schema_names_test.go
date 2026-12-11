package schemaext_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

const holderValueKind schemaext.Kind = "example.org/holder"

// holderValue holds its name in the object namespace of its schema when holds
// is set.
type holderValue struct{ holds bool }

func (*holderValue) Kind() schemaext.Kind { return holderValueKind }
func (v *holderValue) Clone() schemaext.Value {
	cloned := *v
	return &cloned
}
func (v *holderValue) Equal(other schemaext.Value) bool {
	o, ok := other.(*holderValue)
	return ok && *v == *o
}
func (v *holderValue) HoldsSchemaName() bool { return v.holds }

func holderObject(schema, name string, value schemaext.Value) schemaext.Object {
	return schemaext.Object{Ref: objectidentity.ID{
		Kind:   objectidentity.Kind(value.Kind()),
		Schema: objectidentity.Part{Source: schema, Normalized: schema},
		Name:   objectidentity.Part{Source: name, Normalized: name},
	}, Value: value}
}

// SchemaNames returns the identities of the objects whose value holds a name
// in its schema's namespace, in identity order whatever order the objects
// came in; a value that says it holds none, and a value that does not
// implement the interface, are left out.
func TestSchemaNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	second := holderObject("s2", "a", &holderValue{holds: true})
	first := holderObject("dbo", "b", &holderValue{holds: true})
	objects, err := schemaext.NewObjects(
		second,
		holderObject("dbo", "declines", &holderValue{}),
		first,
		holderObject("dbo", "c", &retention{Days: 1}),
	)
	c.Assert(err, qt.IsNil)

	c.Assert(schemaext.SchemaNames(objects), qt.DeepEquals, []objectidentity.ID{first.Ref, second.Ref})
}

// A collection with no holder answers nil, as the zero collection does.
func TestSchemaNames_NoHolder(t *testing.T) {
	for _, test := range []struct {
		name    string
		objects []schemaext.Object
	}{
		{name: "the zero collection"},
		{name: "a value that holds no name", objects: []schemaext.Object{holderObject("dbo", "a", &holderValue{})}},
		{name: "a value without the interface", objects: []schemaext.Object{holderObject("dbo", "a", &retention{Days: 1})}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			objects, err := schemaext.NewObjects(test.objects...)
			c.Assert(err, qt.IsNil)

			c.Assert(schemaext.SchemaNames(objects), qt.IsNil)
		})
	}
}

// SchemaNames returns identities independent of the collection: changing one
// the first call returned leaves the identities of the next call as they are.
func TestSchemaNames_IndependentIdentities(t *testing.T) {
	c := qt.New(t)
	objects, err := schemaext.NewObjects(holderObject("dbo", "t_n_check", &holderValue{holds: true}))
	c.Assert(err, qt.IsNil)

	first := schemaext.SchemaNames(objects)
	first[0].Name = objectidentity.Part{Source: "changed", Normalized: "changed"}

	c.Assert(schemaext.SchemaNames(objects)[0].Name.Source, qt.Equals, "t_n_check")
	c.Assert(objects.Refs()[0].Name.Source, qt.Equals, "t_n_check")
}
