package descriptor_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

func TestNewRegistry_PortableTypes_HappyPath(t *testing.T) {
	c := qt.New(t)

	_, err := descriptor.NewRegistry(descriptor.Dialect{
		Name: "testdb", Family: "testdb", Placeholder: descriptor.PlaceholderQuestion,
		Conversion: descriptor.Conversion{PortableTypes: map[string]string{
			"clob": "text", "decimal": "decimal{args}", "varchar": "varchar{length}", "bit string": "bit{args}",
			"binary": "raw{args!}|blob", "datetime": "datetime{fraction}",
		}},
	})

	c.Assert(err, qt.IsNil)
}

func TestNewRegistry_PortableTypes_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		types map[string]string
		want  string
	}{
		{"a name no tool offers", map[string]string{"CLOB": "text"}, `.*the portable type "CLOB" is not a name a migration tool offers`},
		{"no spelling", map[string]string{"clob": " "}, `.*the portable type "clob" has no spelling; leave the name out to refuse it`},
		{"an unknown placeholder", map[string]string{"clob": "text{size}"}, `.*the portable type "clob" holds an unknown placeholder in "text\{size\}"`},
		{"a second type nothing chooses", map[string]string{"clob": "text{args}|blob"}, `.*the portable type "clob" needs a type with required arguments before "\|" .*`},
		{"an empty second type", map[string]string{"clob": "text{args!}|"}, `.*the portable type "clob" needs .* and a type with none after it`},
		{"a second type with a placeholder", map[string]string{"clob": "text{args!}|text{args}"}, `.*the portable type "clob" needs .* and a type with none after it`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := descriptor.NewRegistry(descriptor.Dialect{
				Name: "testdb", Family: "testdb", Placeholder: descriptor.PlaceholderQuestion,
				Conversion: descriptor.Conversion{PortableTypes: test.types},
			})

			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
