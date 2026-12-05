package chreverse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chreverse"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

func columnRuntime() *engine.Runtime {
	return must.Must(engine.New(engine.Provider{
		ID: "example.org/column-reversal", Targets: []engine.Target{{Name: "clickhouse"}},
		Codecs:    append(chschema.ColumnCodecs(), chdiff.ColumnCodecs()...),
		Reversals: []engine.Reversal{{Target: "clickhouse", Kinds: []schemaext.Kind{chdiff.ColumnKind}, Service: chreverse.ColumnService{}}},
	}))
}

func storedColumn() objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).ColumnParts("analytics", "events", "n")
}

// A codec or a TTL changed, set or removed is set back in place, and the
// forward state is what the forward change leaves; reversing the reversal gives
// the forward change back.
func TestColumnReversal_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		change  chdiff.Column
		forward schemaext.Value
	}{
		{
			name:    "a codec changed",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "ZSTD(1)"}, After: chdiff.ColumnClauses{Codec: "LZ4"}},
			forward: &chschema.ObservedColumn{Codec: "LZ4"},
		},
		{
			name:    "a TTL set beside a codec that stays",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "LZ4"}, After: chdiff.ColumnClauses{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"}},
			forward: &chschema.ObservedColumn{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"},
		},
		{
			name:    "both clauses removed",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "ZSTD(1)", TTL: "d + toIntervalDay(1)"}},
			forward: nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			record := schemaext.ChangeRecord{Subject: storedColumn(), Value: &test.change}

			result, err := columnRuntime().ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: "clickhouse", Changes: []schemaext.ChangeRecord{record}})

			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.HasLen, 1)
			c.Assert(result[0].Change, qt.DeepEquals, schemaext.ChangeRecord{
				Subject: storedColumn(), Value: &chdiff.Column{Before: test.change.After, After: test.change.Before},
			})
			c.Assert(result[0].ForwardState, qt.DeepEquals, []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: chschema.ColumnKind, Value: test.forward}})
			c.Assert(result[0].Strategy, qt.Equals, "set the column's codec and TTL back in place")
			roundTrip, err := columnRuntime().ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: "clickhouse", Changes: []schemaext.ChangeRecord{result[0].Change}})
			c.Assert(err, qt.IsNil)
			c.Assert(roundTrip[0].Change, qt.DeepEquals, record)
		})
	}
}

// A change that is not a column change, or that changes no clause, is refused
// with no partial batch.
func TestColumnReversal_FailurePath(t *testing.T) {
	table := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindTable, "analytics", "events")
	tests := []struct {
		name    string
		record  schemaext.ChangeRecord
		wantErr string
	}{
		{
			name:    "a table subject",
			record:  schemaext.ChangeRecord{Subject: table, Value: &chdiff.Column{After: chdiff.ColumnClauses{Codec: "LZ4"}}},
			wantErr: `(?s).*reversal requires a ClickHouse change on a column.*`,
		},
		{
			name:    "no clause changes",
			record:  schemaext.ChangeRecord{Subject: storedColumn(), Value: &chdiff.Column{Before: chdiff.ColumnClauses{Codec: "LZ4"}, After: chdiff.ColumnClauses{Codec: "LZ4"}}},
			wantErr: `(?s).*ClickHouse column change requires a codec or a TTL that changes.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := chreverse.ColumnService{}.ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: "clickhouse", Changes: []schemaext.ChangeRecord{test.record}})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(result, qt.IsNil)
		})
	}
}
