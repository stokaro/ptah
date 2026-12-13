package preexisting_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/preexisting"
)

// The note counts the objects and names each, in the order the read found
// them, and says nothing for a read that left nothing out.
func TestReport(t *testing.T) {
	tests := []struct {
		name string
		held []objectidentity.ID
		want string
	}{
		{name: "nothing held"},
		{
			name: "one object", held: []objectidentity.ID{chschema.WorkloadEntityRef("w")},
			want: "note: the checkpoint leaves out 1 object the server held before the replay: " +
				"ptah.run/clickhouse/workload-entity w\n",
		},
		{
			name: "two objects", held: []objectidentity.ID{chschema.WorkloadEntityRef("b"), chschema.WorkloadEntityRef("a")},
			want: "note: the checkpoint leaves out 2 objects the server held before the replay: " +
				"ptah.run/clickhouse/workload-entity b, ptah.run/clickhouse/workload-entity a\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out bytes.Buffer
			preexisting.Report(&out, test.held)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

// Without a stream the note goes nowhere, and the call does not fail.
func TestReport_NoStream(t *testing.T) {
	preexisting.Report(nil, []objectidentity.ID{chschema.WorkloadEntityRef("w")})
}
