package builtin_test

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/cockroachdb/crdbast"
	"ptah.run/dialect/cockroachdb/crdbdiff"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/dialect/timescaledb/tsast"
	"ptah.run/dialect/timescaledb/tsdiff"
	"ptah.run/dialect/timescaledb/tsschema"
)

// documentCodecs are the codecs of the ClickHouse, CockroachDB and TimescaleDB
// owners, each under the name testdata/codec-documents.tsv gives it.
func documentCodecs() map[string]schemaext.Codec {
	codecs := make(map[string]schemaext.Codec)
	for _, codec := range slices.Concat(
		chschema.Codecs(), chschema.ColumnCodecs(), chschema.IndexCodecs(), chschema.RefreshCodecs(), chschema.RowPolicyCodecs(),
		chschema.ViewSecurityCodecs(), chschema.ViewStorageCodecs(), chschema.WorkloadEntityCodecs(),
		chdiff.Codecs(), chdiff.IndexCodecs(), chdiff.ColumnCodecs(), chdiff.RefreshCodecs(), chdiff.RowPolicyCodecs(),
		chdiff.ViewSecurityCodecs(), chdiff.WorkloadEntityCodecs(), chast.Codecs(),
		crdbschema.Codecs(), crdbdiff.Codecs(), crdbast.Codecs(), tsschema.Codecs(), tsdiff.Codecs(), tsast.Codecs(),
	) {
		codecs[string(codec.Prototype.Kind())+"\t"+string(codec.Representation)] = codec
	}
	return codecs
}

// A document an earlier build encoded is read, and encodes to itself: a plan
// file and a stored snapshot outlive the program that wrote them.
func TestOwnerCodecs_ReadStoredDocuments(t *testing.T) {
	codecs := documentCodecs()
	read := make(map[string]bool)
	for line := range strings.Lines(string(must.Must(os.ReadFile("testdata/codec-documents.tsv")))) {
		fields := strings.SplitN(strings.TrimSuffix(line, "\n"), "\t", 3)
		name := fields[0] + "\t" + fields[1]
		read[name] = true
		t.Run(fields[0]+" "+fields[1], func(t *testing.T) {
			c := qt.New(t)
			codec, found := codecs[name]
			c.Assert(found, qt.IsTrue)

			value, err := codec.Decode(json.RawMessage(fields[2]))
			c.Assert(err, qt.IsNil)
			encoded, err := codec.Encode(value)
			c.Assert(err, qt.IsNil)

			c.Assert(string(must.Must(schemaext.CanonicalJSON(encoded))), qt.Equals, fields[2])
		})
	}
	qt.New(t).Assert(read, qt.HasLen, len(codecs))
}

// Each codec refuses a document with one message, which names the first unknown
// key in the order of the keys, and the refusal is typed.
func TestOwnerCodecs_RefuseADocumentWithOneMessage(t *testing.T) {
	for name, codec := range documentCodecs() {
		t.Run(strings.ReplaceAll(name, "\t", " "), func(t *testing.T) {
			c := qt.New(t)
			for range 20 {
				_, err := codec.Decode(json.RawMessage(`{"zeta":1,"alpha":2,"mid":3}`))

				var refused *schemaext.InvalidModelError
				c.Assert(err, qt.ErrorAs, &refused)
				c.Assert(refused.Kind, qt.Equals, codec.Prototype.Kind())
				c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
				c.Assert(err, qt.ErrorMatches, `.*unknown .* property "alpha"`)
			}
		})
	}
}

// A payload of another type and a nil one are refused, never encoded or cloned.
func TestOwnerCodecs_RefuseAnotherPayload(t *testing.T) {
	for name, codec := range documentCodecs() {
		t.Run(strings.ReplaceAll(name, "\t", " "), func(t *testing.T) {
			c := qt.New(t)
			for _, payload := range []schemaext.Payload{nil, otherPayload{}} {
				_, err := codec.Encode(payload)
				c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
				_, err = codec.Clone(payload)
				c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			}
		})
	}
}

type otherPayload struct{}

func (otherPayload) Kind() schemaext.Kind { return "example.org/other" }
