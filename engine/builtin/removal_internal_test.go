package builtin

// White-box testing required: the public runtime hides codec prototypes
// and which kinds belong to named objects rather than table facets.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/mssql/mssqldiff"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/dialect/timescaledb/tsdiff"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/internal/mssqlstorage"
)

// Named objects can outlive an additive test step. A facet only changes
// alongside its host and does not have the same removal contract.
func TestNamedObjectChangesDeclareRemoval(t *testing.T) {
	c := qt.New(t)
	providers, err := bundledProviders()
	c.Assert(err, qt.IsNil)
	checked := make(map[schemaext.Kind]bool)
	for _, provider := range providers {
		for _, comparison := range provider.Comparisons {
			for _, kind := range comparison.ChangeKinds {
				checked[kind] = false
			}
		}
		recordRemovalContracts(checked, provider.Codecs)
	}
	c.Assert(len(checked) >= 10, qt.IsTrue)
	for kind, covered := range checked {
		c.Check(covered, qt.IsTrue, qt.Commentf("%s must report drops to additive schema tests", kind))
	}
}

func TestAdditiveSchemaRecognizesOnlyObjectDrops(t *testing.T) {
	c := qt.New(t)
	for _, change := range []struct {
		drop, create, update schemaext.ChangeValue
	}{
		{
			&chdiff.RowPolicy{Before: &chschema.ObservedRowPolicy{}},
			&chdiff.RowPolicy{After: &chschema.DesiredRowPolicy{}},
			&chdiff.RowPolicy{Before: &chschema.ObservedRowPolicy{}, After: &chschema.DesiredRowPolicy{}},
		},
		{
			&mssqldiff.SecurityPolicy{Before: &mssqlschema.ObservedSecurityPolicy{}},
			&mssqldiff.SecurityPolicy{After: &mssqlschema.DesiredSecurityPolicy{}},
			&mssqldiff.SecurityPolicy{Before: &mssqlschema.ObservedSecurityPolicy{}, After: &mssqlschema.DesiredSecurityPolicy{}},
		},
		{
			&mssqlproperty.Change{Before: &mssqlproperty.ObservedProperty{}},
			&mssqlproperty.Change{After: &mssqlproperty.DesiredProperty{}},
			&mssqlproperty.Change{Before: &mssqlproperty.ObservedProperty{}, After: &mssqlproperty.DesiredProperty{}},
		},
		{
			&mssqlstorage.Change{FilegroupBefore: &mssqlstorage.ObservedFilegroup{}},
			&mssqlstorage.Change{FilegroupAfter: &mssqlstorage.DesiredFilegroup{}},
			&mssqlstorage.Change{FilegroupBefore: &mssqlstorage.ObservedFilegroup{}, FilegroupAfter: &mssqlstorage.DesiredFilegroup{}},
		},
		{
			&mssqlstorage.Change{FunctionBefore: &mssqlstorage.ObservedFunction{}},
			&mssqlstorage.Change{FunctionAfter: &mssqlstorage.DesiredFunction{}},
			&mssqlstorage.Change{FunctionBefore: &mssqlstorage.ObservedFunction{}, FunctionAfter: &mssqlstorage.DesiredFunction{}},
		},
		{
			&mssqlstorage.Change{SchemeBefore: &mssqlstorage.ObservedScheme{}},
			&mssqlstorage.Change{SchemeAfter: &mssqlstorage.DesiredScheme{}},
			&mssqlstorage.Change{SchemeBefore: &mssqlstorage.ObservedScheme{}, SchemeAfter: &mssqlstorage.DesiredScheme{}},
		},
		{
			&tsdiff.ContinuousAggregate{Before: &tsschema.ObservedContinuousAggregate{}},
			&tsdiff.ContinuousAggregate{After: &tsschema.DesiredContinuousAggregate{}},
			&tsdiff.ContinuousAggregate{Before: &tsschema.ObservedContinuousAggregate{}, After: &tsschema.DesiredContinuousAggregate{}},
		},
	} {
		c.Check(schemaext.RemovesState(change.drop), qt.IsTrue, qt.Commentf("%T", change.drop))
		c.Check(schemaext.RemovesState(change.create), qt.IsFalse, qt.Commentf("%T", change.create))
		c.Check(schemaext.RemovesState(change.update), qt.IsFalse, qt.Commentf("%T", change.update))
	}
}

func recordRemovalContracts(checked map[schemaext.Kind]bool, codecs []schemaext.Codec) {
	for _, codec := range codecs {
		if codec.Representation != schemaext.Change {
			continue
		}
		kind := codec.Prototype.Kind()
		if _, named := checked[kind]; named {
			_, checked[kind] = codec.Prototype.(schemaext.StateRemoval)
		}
	}
}
