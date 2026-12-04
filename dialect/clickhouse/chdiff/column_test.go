package chdiff_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
)

// A column change names each clause that changes, with none for an absent
// side, and round-trips through its codec with an absent clause left out.
func TestColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		change  chdiff.Column
		text    string
		encoded string
	}{
		{
			name:    "a codec removed",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "Delta(8), ZSTD(1)"}},
			text:    "codec Delta(8), ZSTD(1) -> none",
			encoded: `{"before":{"codec":"Delta(8), ZSTD(1)"},"after":{}}`,
		},
		{
			name:    "a TTL set beside a codec that stays",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "LZ4"}, After: chdiff.ColumnClauses{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"}},
			text:    "TTL none -> d + INTERVAL 1 DAY",
			encoded: `{"before":{"codec":"LZ4"},"after":{"codec":"LZ4","ttl":"d + INTERVAL 1 DAY"}}`,
		},
		{
			name:    "both clauses changed",
			change:  chdiff.Column{Before: chdiff.ColumnClauses{Codec: "ZSTD(1)", TTL: "d + toIntervalDay(1)"}, After: chdiff.ColumnClauses{Codec: "LZ4", TTL: "d + INTERVAL 2 DAY"}},
			text:    "codec ZSTD(1) -> LZ4, TTL d + toIntervalDay(1) -> d + INTERVAL 2 DAY",
			encoded: `{"before":{"codec":"ZSTD(1)","ttl":"d + toIntervalDay(1)"},"after":{"codec":"LZ4","ttl":"d + INTERVAL 2 DAY"}}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			codec := chdiff.ColumnCodecs()[0]

			encoded, err := codec.Encode(&test.change)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.encoded)
			c.Assert(test.change.String(), qt.Equals, test.text)
			c.Assert(test.change.Effect().Impact, qt.Equals, schemaext.Behavioral)
			decoded, err := codec.Decode(encoded)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, &test.change)
		})
	}
}

// A change that changes no clause, or an encoding with a key the encoder never
// writes, is refused.
func TestColumn_FailurePath(t *testing.T) {
	tests := []struct {
		name, encoded, wantErr string
	}{
		{name: "no clause changes", encoded: `{"before":{"codec":"LZ4"},"after":{"codec":"LZ4"}}`, wantErr: `(?s).*requires a codec or a TTL that changes.*`},
		{name: "an empty clause", encoded: `{"before":{"codec":""},"after":{"codec":"LZ4"}}`, wantErr: `(?s).*codec.*`},
		{name: "an unknown key", encoded: `{"before":{"codecs":"LZ4"},"after":{}}`, wantErr: `(?s).*codecs.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			decoded, err := chdiff.ColumnCodecs()[0].Decode(json.RawMessage(test.encoded))

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(decoded, qt.IsNil)
		})
	}
}
