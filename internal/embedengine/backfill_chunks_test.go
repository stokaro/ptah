package embedengine_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedengine"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// chunkedHarness holds three articles that split into 3, 1 and 5 chunks of twenty
// bytes, read in one page.
func chunkedHarness(c *qt.C, inputs int) *harness {
	desired := spec()
	desired.Source.InputFields = []string{"body"}
	desired.Preprocessing.Truncate = embedgen.TruncateChunk
	desired.Preprocessing.MaxInputBytes = 20
	h := newHarnessForSpec(c, embedrun.BatchBounds{MaxRows: 10, MaxInputs: inputs}, desired)
	h.source.rows = []embedgen.Row{
		{Key: []string{"1"}, Fields: []*string{new(strings.Repeat("a", 60))}},
		{Key: []string{"2"}, Fields: []*string{new("short")}},
		{Key: []string{"3"}, Fields: []*string{new(strings.Repeat("c", 100))}},
	}
	h.source.versions = []string{"7", "7", "7"}
	return h
}

// committedSet is the part of one source row one transaction wrote.
type committedSet struct {
	Key      string
	Ordinals []int
}

// committedSets lists what each transaction wrote, per source row.
func committedSets(commits []commit) [][]committedSet {
	all := make([][]committedSet, 0, len(commits))
	for _, landed := range commits {
		order := make([]string, 0, len(landed.writes))
		ordinals := make(map[string][]int, len(landed.writes))
		for _, write := range landed.writes {
			ordinals[write.Key[0]] = append(ordinals[write.Key[0]], write.Ordinal)
			order = append(order, write.Key[0])
		}
		sets := make([]committedSet, 0, len(ordinals))
		for _, key := range slices.Compact(order) {
			sets = append(sets, committedSet{Key: key, Ordinals: ordinals[key]})
		}
		all = append(all, sets)
	}
	return all
}

// TestBackfill_CommitsEverySourceRowWhole pins that one transaction holds all
// chunks of a source row, whatever one request holds, and that its checkpoint
// names the last of those rows. The target takes a second part of a row for
// work it already stored, so a row split over two transactions loses the
// second part.
func TestBackfill_CommitsEverySourceRowWhole(t *testing.T) {
	first := committedSet{Key: "1", Ordinals: []int{0, 1, 2}}
	second := committedSet{Key: "2", Ordinals: []int{0}}
	third := committedSet{Key: "3", Ordinals: []int{0, 1, 2, 3, 4}}
	tests := []struct {
		name        string
		inputs      int
		wantCalls   int
		wantCommits [][]committedSet
		wantCursors [][]string
	}{
		{
			name: "one input per request", inputs: 1, wantCalls: 9,
			wantCommits: [][]committedSet{{first}, {second}, {third}},
			wantCursors: [][]string{{"1"}, {"2"}, {"3"}},
		},
		{
			name: "a row crosses a request, and a row is larger than one", inputs: 2, wantCalls: 5,
			wantCommits: [][]committedSet{{first, second}, {third}},
			wantCursors: [][]string{{"2"}, {"3"}},
		},
		{
			name: "a request ends inside the last row", inputs: 7, wantCalls: 2,
			wantCommits: [][]committedSet{{first, second}, {third}},
			wantCursors: [][]string{{"2"}, {"3"}},
		},
		{
			name: "everything in one request", inputs: 32, wantCalls: 1,
			wantCommits: [][]committedSet{{first, second, third}},
			wantCursors: [][]string{{"3"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			h := chunkedHarness(c, test.inputs)

			run, _, err := h.engine.Backfill(t.Context(), "run-1")

			c.Assert(err, qt.IsNil)
			c.Assert(h.provider.calls, qt.HasLen, test.wantCalls)
			c.Assert(committedSets(h.target.commits), qt.DeepEquals, test.wantCommits)
			cursors := make([][]string, 0, len(h.target.commits))
			for _, landed := range h.target.commits {
				cursors = append(cursors, landed.cursor)
			}
			c.Assert(cursors, qt.DeepEquals, test.wantCursors)
			c.Assert(run.Progress.RowsScanned, qt.Equals, int64(3))
			c.Assert(run.Progress.RowsEmbedded, qt.Equals, int64(3))
		})
	}
}

// TestBackfill_AFailureInsideARowKeepsTheCheckpointBeforeIt stops the provider
// at the second request of the third row. The checkpoint names the row before
// it, so a resumed run embeds the third row from its first chunk.
func TestBackfill_AFailureInsideARowKeepsTheCheckpointBeforeIt(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 2)
	h.provider.failOn = 4

	_, _, err := h.engine.Backfill(t.Context(), "run-1")

	c.Assert(err, qt.ErrorMatches, `provider: .*503`)
	stored, err := h.store.Run(t.Context(), "run-1")
	c.Assert(err, qt.IsNil)
	c.Assert(stored.Cursor, qt.DeepEquals, []string{"2"})
	c.Assert(stored.Progress.RowsEmbedded, qt.Equals, int64(2))

	resumed := chunkedHarness(c, 2)
	stored.Status = embedrun.StatusRunning
	c.Assert(resumed.store.CreateRun(t.Context(), stored), qt.ErrorIs, embedstore.ErrConflict)
	c.Assert(resumed.store.SaveRun(t.Context(), stored), qt.IsNil)

	run, _, err := resumed.engine.Backfill(t.Context(), "run-1")

	c.Assert(err, qt.IsNil)
	c.Assert(committedSets(resumed.target.commits), qt.DeepEquals, [][]committedSet{{{Key: "3", Ordinals: []int{0, 1, 2, 3, 4}}}})
	c.Assert(run.Progress.RowsEmbedded, qt.Equals, int64(3))
}

// TestBackfill_CountsTheTokensOfEveryRequest keeps what the provider reported
// for a request whose chunks wait for the next one.
func TestBackfill_CountsTheTokensOfEveryRequest(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 2)
	h.provider.reportsUsageOn = []int{1, 2, 3, 4, 5}

	run, _, err := h.engine.Backfill(t.Context(), "run-1")

	c.Assert(err, qt.IsNil)
	c.Assert(run.Progress.ProviderPromptTokens, qt.Equals, int64(9))
	c.Assert(run.Progress.ProviderTotalTokens, qt.Equals, int64(18))
	c.Assert(run.Progress.ProviderUsageBatches, qt.Equals, int64(2))
}

// TestBackfill_CountsTheTokensOfAnUnfinishedRow keeps the tokens of the request
// that embedded the first chunks of the third row, whose next request fails.
func TestBackfill_CountsTheTokensOfAnUnfinishedRow(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 2)
	h.provider.reportsUsageOn = []int{1, 2, 3}
	h.provider.failOn = 4

	_, _, err := h.engine.Backfill(t.Context(), "run-1")

	c.Assert(err, qt.ErrorMatches, `provider: .*503`)
	stored, err := h.store.Run(t.Context(), "run-1")
	c.Assert(err, qt.IsNil)
	c.Assert(stored.Progress.RowsEmbedded, qt.Equals, int64(2))
	c.Assert(stored.Progress.ProviderPromptTokens, qt.Equals, int64(6))
	c.Assert(stored.Progress.ProviderUsageBatches, qt.Equals, int64(2))
}

// TestBackfill_CountsTheTokensOfARefusedCommit keeps the tokens of the three
// requests whose vectors the target did not take.
func TestBackfill_CountsTheTokensOfARefusedCommit(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 2)
	h.provider.reportsUsageOn = []int{1, 2, 3, 4, 5}
	h.target.failOn = 2

	_, _, err := h.engine.Backfill(t.Context(), "run-1")

	c.Assert(err, qt.ErrorMatches, `target: .*`)
	stored, err := h.store.Run(t.Context(), "run-1")
	c.Assert(err, qt.IsNil)
	c.Assert(stored.Cursor, qt.DeepEquals, []string{"2"})
	c.Assert(stored.Progress.RowsEmbedded, qt.Equals, int64(2))
	c.Assert(stored.Progress.ProviderPromptTokens, qt.Equals, int64(9))
}

// TestBackfill_CountsTheTokensOfAnInterruptedRow interrupts the run at the
// second request of the third row. The run is not failed, and the tokens of the
// first request are counted, unless another worker holds the run by then.
func TestBackfill_CountsTheTokensOfAnInterruptedRow(t *testing.T) {
	tests := []struct {
		name       string
		takeovers  int
		wantTokens int64
	}{
		{name: "this worker holds the run", wantTokens: 6},
		{name: "another worker took the run over", takeovers: 1, wantTokens: 4},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			h := chunkedHarness(c, 2)
			h.provider.reportsUsageOn = []int{1, 2, 3}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			nothing := func() {}
			interrupt := func() {
				for range test.takeovers {
					_, _, err := h.store.ClaimRun(t.Context(), "run-1", "worker-b", time.Now().Add(time.Hour))
					c.Check(err, qt.IsNil)
				}
				cancel()
			}
			requests := []func(){nothing, nothing, nothing, interrupt}
			h.provider.beforeEmbed = func() {
				requests[0]()
				requests = requests[1:]
			}

			_, _, err := h.engine.Backfill(ctx, "run-1")

			c.Assert(err, qt.ErrorIs, embedengine.ErrAborted)
			stored, err := h.store.Run(t.Context(), "run-1")
			c.Assert(err, qt.IsNil)
			c.Assert(stored.Status, qt.Equals, embedrun.StatusRunning)
			c.Assert(stored.Cursor, qt.DeepEquals, []string{"2"})
			c.Assert(stored.Progress.ProviderPromptTokens, qt.Equals, test.wantTokens)
		})
	}
}

type limitedTarget struct{ embedengine.Target }

func (limitedTarget) MaxChunksPerKey() int { return 2 }

func TestCatchUp_RefusesUnverifiableChangedKey(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 1)
	h.engine.Target = limitedTarget{h.engine.Target}
	source := livingRows("1")
	source.rows[embedcatchup.KeyIdentity([]string{"1"})] = h.source.rows[0]
	_, _, err := caughtUp(c, h, fourChanges(), source)
	c.Assert(err, qt.ErrorMatches, `(?s).*key \[1\] needs 3 chunks.*limit is 2.*`)
	c.Assert(h.provider.calls, qt.HasLen, 0)
}

func TestCatchUp_CountsChunkedSourceRowsAcrossRequests(t *testing.T) {
	c := qt.New(t)
	h := chunkedHarness(c, 1)
	source := livingRows("1")
	source.rows[embedcatchup.KeyIdentity([]string{"1"})] = h.source.rows[0]
	changes := &fakeChanges{
		pages:    [][]embedcatchup.Event{{changed(101, 1, "1", embedcatchup.OperationUpdate)}},
		horizons: []uint64{102},
	}
	run, delta, err := caughtUp(c, h, changes, source)
	c.Assert(err, qt.IsNil)
	c.Assert(h.provider.calls, qt.HasLen, 3)
	c.Assert(delta.RowsScanned, qt.Equals, int64(1))
	c.Assert(delta.RowsEmbedded, qt.Equals, int64(1))
	c.Assert(run.Progress.RowsEmbedded, qt.Equals, int64(1))
}
