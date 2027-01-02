package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
)

// The codecs of the built-in owners say which kinds belong to the whole server,
// under which name a read records that it could not list one, and how its
// statements name it.
func TestRuntime_ServerObjectKinds(t *testing.T) {
	c := qt.New(t)
	c.Assert(builtintest.Runtime().Codecs().ServerObjectKinds(), qt.DeepEquals, []schemaext.ServerObjectKind{
		{Model: chcollection.Kind, NotDescribed: "named_collection", Statements: []string{"NAMED COLLECTION"}},
		{Model: chprofile.Kind, NotDescribed: "settings_profile", Statements: []string{"PROFILE"}},
		{Model: chschema.WorkloadEntityKind, NotDescribed: "workload_entity", Statements: []string{"RESOURCE", "WORKLOAD"}},
	})
}
