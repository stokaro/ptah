package schemaext_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// numbered is the i-th widget of a collection, with a name that says which
// step of a test wrote its value.
func numbered(i int, name string) schemaext.Object {
	return schemaext.Object{Ref: widgetRef("t", fmt.Sprintf("w%05d", i)), Value: &widget{ID: widgetKind, Names: []string{name}}}
}

// bytesOf is the memory call asks for. The test binary runs these tests one
// at a time, so nothing else allocates in between.
func bytesOf(call func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	call()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestObjects_CostGrowsWithTheObjects builds a collection object by object, as
// a schema reader does, and replaces every object in it, as a normalization
// does, for a number of objects and for eight times as many. Copying the
// collection at each step asks for sixty-four times the memory. The count of
// bytes does not depend on how busy the machine is, as a time does.
func TestObjects_CostGrowsWithTheObjects(t *testing.T) {
	for _, test := range []struct {
		name string
		step func(objects schemaext.Objects, i int) schemaext.Objects
		held int
	}{
		{name: "With", step: func(objects schemaext.Objects, i int) schemaext.Objects {
			return must.Must(objects.With(numbered(i, "added")))
		}},
		{name: "Declare", step: func(objects schemaext.Objects, i int) schemaext.Objects {
			return must.Must(objects.Declare(numbered(i, "declared")))
		}},
		{name: "Replace", held: 1, step: func(objects schemaext.Objects, i int) schemaext.Objects {
			return must.Must(objects.Replace(numbered(i, "replaced")))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			asked := func(count int) uint64 {
				var held []schemaext.Object
				for i := range count * test.held {
					held = append(held, numbered(i, "held"))
				}
				objects := must.Must(schemaext.NewObjects(held...))
				bytes := bytesOf(func() {
					for i := range count {
						objects = test.step(objects, i)
					}
				})
				c.Assert(objects.Len(), qt.Equals, count)
				return bytes
			}

			short, long := asked(250), asked(2000)

			c.Assert(long < 20*short, qt.IsTrue, qt.Commentf("%d bytes for 250 objects, %d for 2000", short, long))
		})
	}
}

// changed applies one random step to objects and to model, the names of the
// same objects by number: it adds a missing object, and replaces, drops or
// declares again a held one.
func changed(random *rand.Rand, objects schemaext.Objects, model map[int]string, step int) (schemaext.Objects, map[int]string) {
	i, name := random.IntN(40), fmt.Sprintf("step %d", step)
	model = maps.Clone(model)
	_, held := model[i]
	switch {
	case !held:
		model[i] = name
		return must.Must(objects.With(numbered(i, name))), model
	case step%5 == 0:
		delete(model, i)
		return objects.Without(numbered(i, "").Ref), model
	case step%7 == 0:
		kept := func(ref objectidentity.ID) bool { return ref != numbered(i, "").Ref }
		delete(model, i)
		return objects.Select(kept), model
	default:
		model[i] = name
		return must.Must(objects.Replace(numbered(i, name))), model
	}
}

// modeled is the collection that holds the objects of model and no other.
func modeled(model map[int]string) []schemaext.Object {
	objects := make([]schemaext.Object, 0, len(model))
	for _, i := range slices.Sorted(maps.Keys(model)) {
		objects = append(objects, numbered(i, model[i]))
	}
	return objects
}

// TestObjects_KeepEverySnapshot changes a collection step by step and compares
// the collection after each step with a plain map the same steps change.
// Collections share storage, so a later step must not reach into an earlier
// collection: every one is read once all the steps are done.
func TestObjects_KeepEverySnapshot(t *testing.T) {
	c := qt.New(t)
	random := rand.New(rand.NewPCG(1, 8045)) // #nosec G404 -- A fixed sequence of steps, not a secret.
	collections, models := []schemaext.Objects{{}}, []map[int]string{{}}
	for step := range 600 {
		objects, model := changed(random, collections[step], models[step], step)
		collections, models = append(collections, objects), append(models, model)
	}

	for step, objects := range collections {
		want := modeled(models[step])
		absent := numbered(40, "never added").Ref
		c.Assert(must.Must(objects.All()), qt.DeepEquals, want, qt.Commentf("step %d", step))
		c.Assert(objects.Len(), qt.Equals, len(want))
		c.Assert(objects.Refs(), qt.HasLen, len(want))
		c.Assert(objects.Equal(must.Must(schemaext.NewObjects(want...))), qt.IsTrue)
		c.Assert(objects.Has(absent), qt.IsFalse)
		c.Assert(slices.IndexFunc(want, func(object schemaext.Object) bool { return !objects.Has(object.Ref) }), qt.Equals, -1)
	}
	c.Assert(slices.ContainsFunc(models, func(model map[int]string) bool { return len(model) > 20 }), qt.IsTrue)
}
