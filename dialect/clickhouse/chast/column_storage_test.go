package chast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/engine"
)

// The operation travels through the registry without the bundled runtime. It
// names the column's type exactly when it sets a TTL.
func TestModifyColumnStorage_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		op   *chast.ModifyColumnStorage
	}{
		{name: "a codec removed", op: &chast.ModifyColumnStorage{Column: "n", Change: chdiff.Column{Before: chdiff.ColumnClauses{Codec: "ZSTD(1)"}}}},
		{name: "a TTL set", op: &chast.ModifyColumnStorage{Column: "n", Type: "Int32", Change: chdiff.Column{After: chdiff.ColumnClauses{TTL: "d + INTERVAL 1 DAY"}}}},
		{name: "a TTL removed", op: &chast.ModifyColumnStorage{Column: "n", Change: chdiff.Column{Before: chdiff.ColumnClauses{TTL: "d + toIntervalDay(1)"}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := must.Must(engine.New(engine.Provider{ID: "example.org/column-storage", Codecs: chast.Codecs()})).Codecs()

			data, err := registry.Marshal(t.Context(), schemaext.Operation, []schemaext.Payload{test.op})
			c.Assert(err, qt.IsNil)
			decoded, err := registry.Unmarshal(t.Context(), data)

			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, []schemaext.Payload{test.op})
			c.Assert(test.op.Validate(), qt.IsNil)
		})
	}
}

// A TTL set without the column's type, or a type named where no TTL is set, is
// refused: 24.10 refuses the first with a syntax error, and the second would
// write a type change nobody planned.
func TestModifyColumnStorage_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		op   *chast.ModifyColumnStorage
	}{
		{name: "a TTL set without a type", op: &chast.ModifyColumnStorage{Column: "n", Change: chdiff.Column{After: chdiff.ColumnClauses{TTL: "d + INTERVAL 1 DAY"}}}},
		{name: "a type with a codec change", op: &chast.ModifyColumnStorage{Column: "n", Type: "Int32", Change: chdiff.Column{After: chdiff.ColumnClauses{Codec: "LZ4"}}}},
		{name: "a type with a TTL removed", op: &chast.ModifyColumnStorage{Column: "n", Type: "Int32", Change: chdiff.Column{Before: chdiff.ColumnClauses{TTL: "d + toIntervalDay(1)"}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := test.op.Validate()

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, `(?s).*names the column's type exactly when it sets a TTL.*`)
		})
	}
}
