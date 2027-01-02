package embedrpc_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// retiringStore is a run-state store whose generation holds rows, and that
// records the drops the backend asks for.
type retiringStore struct {
	*fakeStore

	rows  int64
	index bool
	drops []*protocol.DropEmbeddingGenerationRequest
}

func (r *retiringStore) ReadEmbeddingStructure(_ context.Context, request *protocol.ReadEmbeddingStructureRequest) (*protocol.EmbeddingStructure, error) {
	structure := &protocol.EmbeddingStructure{TableExists: true, ColumnExists: true, ColumnType: "BLOB", IndexExists: r.index, RowsCounted: request.GetCountRows()}
	if r.index {
		structure.IndexMethod = "flat"
	}
	if request.GetCountRows() {
		structure.Rows = r.rows
	}
	return structure, nil
}

func (r *retiringStore) DropEmbeddingGeneration(_ context.Context, request *protocol.DropEmbeddingGenerationRequest) (*protocol.EmbeddingWriteResult, error) {
	r.drops = append(r.drops, request)
	return &protocol.EmbeddingWriteResult{RequestId: request.GetRequestId(), Outcome: protocol.EmbeddingWriteResult_APPLIED}, nil
}

func retiring(c *qt.C) *retiringStore {
	c.Helper()
	return &retiringStore{fakeStore: seeded(c), rows: 5}
}

// TestBackend_RetireGeneration_DropsWhatTheApprovalNames records the
// retirement first and then drops the storage the approval names, at the
// location the record gives.
func TestBackend_RetireGeneration_DropsWhatTheApprovalNames(t *testing.T) {
	tests := []struct {
		name        string
		destruction embedbackend.RetirementDestruction
		storage     protocol.DropEmbeddingGenerationRequest_Storage
	}{
		{name: "the index alone", storage: protocol.DropEmbeddingGenerationRequest_INDEX_ONLY},
		{name: "the columns", destruction: embedbackend.RetirementDestruction{DropColumns: true}, storage: protocol.DropEmbeddingGenerationRequest_COLUMNS},
		{name: "the table", destruction: embedbackend.RetirementDestruction{DropTable: true}, storage: protocol.DropEmbeddingGenerationRequest_TABLE},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			store := retiring(c)

			retirement, err := backendOver(store).RetireGeneration(c.Context(), "gen-1", embedstore.Pointer{}, 5, test.destruction)

			c.Assert(err, qt.IsNil)
			c.Assert(retirement.RetiredAt.IsZero(), qt.IsFalse)
			c.Assert(retirement.Runs, qt.HasLen, 1)
			c.Assert(retirement.Runs[0].From, qt.Equals, embedrun.PhaseBoundaryCaptured)
			c.Assert(retirement.Runs[0].Run.Status, qt.Equals, embedrun.StatusComplete)
			c.Assert(store.mutations, qt.HasLen, 1)
			c.Assert(store.mutations[0].GetRecords().GetGenerations()[0].GetRetiredAt(), qt.IsNotNil)
			c.Assert(store.drops, qt.HasLen, 1)
			c.Assert(store.drops[0].GetStorage(), qt.Equals, test.storage)
			c.Assert(store.drops[0].GetLocation().GetNames().GetOwnershipMark(), qt.Equals, "ptah embedding target for generation gen-1")
			c.Assert(store.drops[0].GetLocation().GetNames().GetIndex(), qt.Equals, "articles_embedding_gen-1_idx")
		})
	}
}

// TestBackend_RetireGeneration_FailurePath refuses a retirement whose
// approved row count or index state is not what the engine holds now, before
// anything is recorded or dropped.
func TestBackend_RetireGeneration_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		rows  int
		index bool
		want  string
	}{
		{name: "a row count that changed", rows: 4, want: `the state changed underneath this write: generation gen-1 row count changed from approved 4 to 5`},
		{name: "an index that appeared", rows: 5, index: true, want: `the state changed underneath this write: generation gen-1 index state changed from approved false to true`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			store := retiring(c)
			store.index = test.index

			_, err := backendOver(store).RetireGeneration(c.Context(), "gen-1", embedstore.Pointer{}, test.rows, embedbackend.RetirementDestruction{})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err, qt.ErrorIs, embedstore.ErrConflict)
			c.Assert(store.mutations, qt.HasLen, 0)
			c.Assert(store.drops, qt.HasLen, 0)
		})
	}
}

// measuringStore is a provider store that counts a source and records the
// filter each measurement was asked under.
type measuringStore struct {
	*fakeStore

	filters []string
	fail    error
}

func (m *measuringStore) MeasureEmbedding(_ context.Context, request *protocol.MeasureEmbeddingRequest) (*protocol.EmbeddingMeasurement, error) {
	m.filters = append(m.filters, request.GetSpec().GetSource().GetFilter())
	if m.fail != nil {
		return nil, m.fail
	}
	return &protocol.EmbeddingMeasurement{SourceExists: true, TargetTableExists: true, RowsCounted: true, Rows: 7}, nil
}

func filteredSpec() embedgen.Spec {
	spec := targetSpec()
	spec.Source.Filter = "published = true"
	return spec
}

// TestBackend_Measure_RunsTheFilterOnlyWhenAsked holds the filter, which is
// SQL from the specification, back from a provider unless the caller runs it,
// and reports the count of a filtered source unknown then
// (stokaro/ptah#7658).
func TestBackend_Measure_RunsTheFilterOnlyWhenAsked(t *testing.T) {
	tests := []struct {
		name    string
		spec    embedgen.Spec
		options embedbackend.MeasureOptions
		sent    string
		rows    int64
	}{
		{name: "a filtered source", spec: filteredSpec(), sent: "", rows: -1},
		{name: "a filtered source whose filter runs", spec: filteredSpec(), options: embedbackend.MeasureOptions{RunFilter: true}, sent: "published = true", rows: 7},
		{name: "an unfiltered source", spec: targetSpec(), sent: "", rows: 7},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			store := &measuringStore{fakeStore: seeded(c)}

			measured, err := backendOver(store).Measure(c.Context(), test.spec, test.options)

			c.Assert(err, qt.IsNil)
			c.Assert(store.filters, qt.DeepEquals, []string{test.sent})
			c.Assert(measured.Rows, qt.Equals, test.rows)
		})
	}
}

// TestBackend_Measure_FailurePath names the failed measurement as a read of
// rows, so a caller that returns no row content can drop its message.
func TestBackend_Measure_FailurePath(t *testing.T) {
	c := qt.New(t)
	store := &measuringStore{fakeStore: seeded(c), fail: errors.New(`cannot cast "tok-SECRET" to Int32`)}

	_, err := backendOver(store).Measure(c.Context(), targetSpec(), embedbackend.MeasureOptions{})

	read := new(embedbackend.RowReadError)
	c.Assert(err, qt.ErrorAs, &read)
	c.Assert(read.Table, qt.Equals, "articles")
	c.Assert(err, qt.ErrorMatches, `measure generation .* on engine "fixture": cannot cast "tok-SECRET" to Int32`)
}
