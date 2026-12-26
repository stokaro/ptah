package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlasfilter"
)

// exceptTypes leaves out the user types, as `types = false` of a schema mode
// does.
const exceptTypes = "*[type=enum|domain|composite_type|range|type]"

// typedColumnsDeclared is a table whose columns are of an enum and of a domain.
func typedColumnsDeclared() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "td", StructName: "td"}},
		Fields: []schemamodel.Field{{StructName: "td", Name: "mood", Type: "mood"}, {StructName: "td", Name: "zip", Type: "zip"}},
		Enums:  []schemamodel.Enum{{Name: "mood", Values: []string{"a"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtype.Ref(pgtype.DomainKind, "", "zip"), Value: &pgtype.DesiredDomain{BaseType: "text"},
		})),
	}
}

// typedColumnsRead is a read of the same table and types.
func typedColumnsRead() *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{Schema: "public", Name: "td", Columns: []catalog.Column{
			{Name: "mood", DataType: "USER-DEFINED", UDTName: "mood"},
			{Name: "zip", DataType: "text", DomainName: "zip", DomainSchema: "public"},
		}}},
		Enums: []catalog.Enum{{Schema: "public", Name: "mood", Values: []string{"a"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtype.Ref(pgtype.DomainKind, "public", "zip"), Value: &pgtype.ObservedDomain{BaseType: "text"},
		})),
	}
}

// impliedBy is a selection of the table td whose exclusion of the types a
// project setting stands for.
func impliedBy(sources atlasfilter.ExcludeSources) atlasfilter.Scope {
	return atlasfilter.Scope{
		Include: []string{"td"}, Exclude: []string{exceptTypes}, ExcludeSources: sources,
		DefaultSchema: "public", Selections: ownerSelections(),
	}
}

// TestScope_AnImpliedExclusionOfATypeKeepsItsColumns keeps a table whose
// columns use a type that a project setting leaves out. The setting says the
// run does not manage the type, and the table is still created and changed: a
// change of the table names the type the database holds.
func TestScope_AnImpliedExclusionOfATypeKeepsItsColumns(t *testing.T) {
	c := qt.New(t)
	implied := atlasfilter.ExcludeSources{}
	implied.Imply(exceptTypes)

	declared, declaredErr := atlasfilter.ScopeGenerated(typedColumnsDeclared(), impliedBy(implied))
	read, readErr := atlasfilter.ScopeDatabase(typedColumnsRead(), impliedBy(implied))

	c.Assert(declaredErr, qt.IsNil)
	c.Assert(declared.Tables, qt.HasLen, 1)
	c.Assert(declared.Fields, qt.HasLen, 2)
	c.Assert(declared.Enums, qt.HasLen, 0)
	c.Assert(declared.FeatureObjects.Refs(), qt.HasLen, 0)
	c.Assert(readErr, qt.IsNil)
	c.Assert(read.Tables, qt.HasLen, 1)
	c.Assert(read.Tables[0].Columns, qt.HasLen, 2)
	c.Assert(read.Enums, qt.HasLen, 0)
	c.Assert(read.FeatureObjects.Refs(), qt.HasLen, 0)
}

// TestScope_AWrittenExclusionOfAUsedTypeIsRefused refuses the same selector
// where the run wrote it: the author took the type away from the table they
// selected.
func TestScope_AWrittenExclusionOfAUsedTypeIsRefused(t *testing.T) {
	flag := atlasfilter.ExcludeSources{}
	flag.Add("--exclude", exceptTypes)
	tests := []struct {
		name    string
		sources atlasfilter.ExcludeSources
	}{
		{name: "by the flag", sources: flag},
		{name: "with no source named"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, declaredErr := atlasfilter.ScopeGenerated(typedColumnsDeclared(), impliedBy(test.sources))
			_, readErr := atlasfilter.ScopeDatabase(typedColumnsRead(), impliedBy(test.sources))

			c.Assert(declaredErr, qt.ErrorMatches, `(?s).*selected tables use enum .*mood.*is not selected.*`)
			c.Assert(declaredErr, qt.ErrorMatches, `(?s).*zip.*`)
			c.Assert(readErr, qt.ErrorMatches, `(?s).*selected tables use enum .*mood.*is not selected.*`)
			c.Assert(readErr, qt.ErrorMatches, `(?s).*zip.*`)
		})
	}
}

// TestScope_AWrittenExclusionBesideAnImpliedOneIsRefused holds an exclusion
// the run wrote to its refusal where a project setting leaves out something
// else.
func TestScope_AWrittenExclusionBesideAnImpliedOneIsRefused(t *testing.T) {
	c := qt.New(t)
	sources := atlasfilter.ExcludeSources{}
	sources.Imply("*[type=enum]")
	sources.Add("--exclude", "zip[type=domain]")
	scope := impliedBy(sources)
	scope.Exclude = []string{"*[type=enum]", "zip[type=domain]"}

	_, declaredErr := atlasfilter.ScopeGenerated(typedColumnsDeclared(), scope)

	c.Assert(declaredErr, qt.ErrorMatches, `(?s).*zip.*`)
	c.Assert(declaredErr, qt.Not(qt.ErrorMatches), `(?s).*mood.*`)
}
