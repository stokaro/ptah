package embedverify_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedverify"
)

const generation = "gen-1"

// healthy is a generation with nothing wrong with it. Every test below breaks
// exactly one thing, which is what makes each row measure that thing.
func healthy() (
	embedverify.Expectation,
	embedverify.Structure,
	[]embedverify.SourceRow,
	[]embedverify.TargetRow,
	embedverify.RunState,
) {
	expectation := embedverify.Expectation{
		Generation: generation, ColumnType: "vector(3)", Dimension: 3,
		IndexMethod: "hnsw", OperatorClass: "vector_cosine_ops", RequireIndex: true,
	}
	structure := embedverify.Structure{
		ColumnExists: true, ColumnType: "vector(3)", Dimension: 3,
		IndexExists: true, IndexMethod: "hnsw", OperatorClass: "vector_cosine_ops",
		IndexValid: true, ExtensionPresent: true,
	}
	source := []embedverify.SourceRow{
		{Key: "1", Version: "7", InputHash: "hash-1"},
		{Key: "2", Version: "7", InputHash: "hash-2"},
	}
	target := []embedverify.TargetRow{
		{Key: "1", Generation: generation, Version: "7", InputHash: "hash-1", Dimension: 3},
		{Key: "2", Generation: generation, Version: "7", InputHash: "hash-2", Dimension: 3},
	}
	state := embedverify.RunState{SnapshotComplete: true, CatchUpReached: true}
	return expectation, structure, source, target, state
}

// corpusOf turns a fixture's two lists into the walk the shipped reader would
// have produced from the same rows.
//
// One position per STORED row, in the target list's order, carrying the source
// row for that key where the fixture has one; then a position for each source
// row nothing stored. That order is not arbitrary: `embedverify.Corpus`
// requires equal keys to arrive adjacent, and pairing source-first would put a
// key's second stored row in the tail, where nothing sits next to the first.
//
// A key stored twice takes its source row on BOTH positions, because that is
// what the reader produces: an in-scope row is in scope on every result row
// carrying its key, and `scanVerificationPair` attaches a source to each. So a
// fixture with one source row and two stored rows for one key reports two
// source rows, which is the answer the server would give for the same data.
//
// This is a fixture rather than a second implementation of the join. The join
// is the SQL query, and integration/embedpg_out_of_scope_e2e_test.go drives
// that one against a live server.
func corpusOf(
	source []embedverify.SourceRow, target []embedverify.TargetRow,
) embedverify.Corpus {
	byKey := make(map[string]embedverify.SourceRow, len(source))
	for _, row := range source {
		byKey[row.Key] = row
	}
	return func(yield func(embedverify.Pair, error) bool) {
		taken := make(map[string]bool, len(source))
		for _, stored := range target {
			pair := embedverify.Pair{Target: &stored}
			if row, ok := byKey[stored.Key]; ok {
				taken[stored.Key] = true
				pair.Source = &row
			}
			if !yield(pair, nil) {
				return
			}
		}
		for _, row := range source {
			if taken[row.Key] {
				continue
			}
			if !yield(embedverify.Pair{Source: &row}, nil) {
				return
			}
		}
	}
}

// verify runs the layers over a fixture's two lists.
//
// The error is the corpus walk's, and a fixture's walk cannot fail, so this
// asserts it away rather than handing every caller an error to ignore. A test
// about a failing walk builds its own sequence and calls Verify directly.
func verify(
	c *qt.C,
	expectation embedverify.Expectation,
	structure embedverify.Structure,
	source []embedverify.SourceRow,
	target []embedverify.TargetRow,
	state embedverify.RunState,
) embedverify.Report {
	c.Helper()
	report, err := embedverify.Verify(expectation, structure, corpusOf(source, target), state)
	c.Assert(err, qt.IsNil)
	return report
}

// summaries lists what a report said.
func summaries(report embedverify.Report) []string {
	lines := make([]string, 0, len(report.Findings))
	for _, finding := range report.Findings {
		lines = append(lines, finding.Summary)
	}
	return lines
}

// TestVerify_AHealthyGenerationPasses is the control every other test needs.
//
// A verifier that failed everything would satisfy each row below and stop the
// product working, which is the failure mode a suite of only-negative rows
// cannot see.
func TestVerify_AHealthyGenerationPasses(t *testing.T) {
	c := qt.New(t)

	expectation, structure, source, target, state := healthy()

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Findings, qt.HasLen, 0, qt.Commentf("%v", summaries(report)))
	c.Assert(report.Passed(), qt.IsTrue)
	c.Assert(report.SourceRows, qt.Equals, 2)
	c.Assert(report.TargetRows, qt.Equals, 2)
}

// TestVerify_CountsMatchingIsNotCoverage is the finding a count comparison
// cannot make, and the reason coverage is answered key by key.
//
// The totals agree -- two source rows, two target rows -- and one of them is for
// a key the source does not have while the key it does have is missing. A
// verifier comparing counts reports success over a corpus that answers half its
// queries with somebody else's document.
func TestVerify_CountsMatchingIsNotCoverage(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	target[1].Key = "999"

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.SourceRows, qt.Equals, report.TargetRows)
	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains, "1 in-scope source rows have no vector in this generation")
	c.Assert(summaries(report), qt.Contains, "1 target rows are outside the generation's source scope")
}

// TestVerify_ARowCountMatchWithStaleVectorsFails is the epic's sentence, tested.
//
// Every key is present and every count agrees; one vector was computed from
// text the source has since changed. That corpus retrieves a document by text
// the source no longer holds.
func TestVerify_ARowCountMatchWithStaleVectorsFails(t *testing.T) {
	tests := []struct {
		name   string
		change func([]embedverify.TargetRow)
	}{
		{name: "the input hash moved", change: func(rows []embedverify.TargetRow) { rows[0].InputHash = "hash-old" }},
		{name: "the source version moved", change: func(rows []embedverify.TargetRow) { rows[0].Version = "6" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			test.change(target)

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(report.SourceRows, qt.Equals, report.TargetRows)
			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains,
				"1 target rows were computed from a source state that has since changed")
		})
	}
}

// TestVerify_StructuralFailuresBlock walks layer 1.
//
// The operator-class row is the one worth naming: a wrong class answers every
// query with the wrong distance, which produces plausible results in the wrong
// order -- the failure that looks least like a failure.
func TestVerify_StructuralFailuresBlock(t *testing.T) {
	tests := []struct {
		name   string
		change func(*embedverify.Structure)
		want   string
	}{
		{
			name: "no extension", change: func(s *embedverify.Structure) { s.ExtensionPresent = false },
			want: "the vector extension is not installed, so nothing here can be queried",
		},
		{
			name: "no column", change: func(s *embedverify.Structure) { s.ColumnExists = false },
			want: "the generation's vector column does not exist",
		},
		{
			name: "the wrong type", change: func(s *embedverify.Structure) { s.ColumnType = "halfvec(3)" },
			want: "the column is halfvec(3) and the generation expects vector(3)",
		},
		{
			name: "the wrong dimension", change: func(s *embedverify.Structure) { s.Dimension = 1024 },
			want: "the column holds 1024 dimensions and the generation expects 3",
		},
		{
			name: "an invalid index", change: func(s *embedverify.Structure) { s.IndexValid = false },
			want: "the index exists and is not valid, so queries fall back to a sequential scan",
		},
		{
			name: "the wrong index method", change: func(s *embedverify.Structure) { s.IndexMethod = "ivfflat" },
			want: "the index uses ivfflat and the generation expects hnsw",
		},
		{
			name:   "the wrong operator class",
			change: func(s *embedverify.Structure) { s.OperatorClass = "vector_l2_ops" },
			want:   "the index uses operator class vector_l2_ops and the generation expects vector_cosine_ops",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			test.change(&structure)

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains, test.want)
		})
	}
}

// TestVerify_AMovedActivePointerBlocksTheCutover is Scenario 13.
//
// The plan was built against one pointer and somebody else has cut over since.
// Executing it now would undo their work, and the plan cannot tell that from
// its own success.
func TestVerify_AMovedActivePointerBlocksTheCutover(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	expectation.PreviousPointer = "gen-0"
	structure.ActivePointer = "gen-other"

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains,
		`the active pointer is "gen-other" and the cutover plan was built against "gen-0"`)
}

// TestVerify_VectorValidityBlocks walks layer 4: what makes a stored vector
// unusable.
func TestVerify_VectorValidityBlocks(t *testing.T) {
	tests := []struct {
		name   string
		change func([]embedverify.TargetRow)
		want   string
	}{
		{
			name: "no payload",
			change: func(rows []embedverify.TargetRow) {
				rows[0].Dimension = 0
			},
			want: "1 rows carry no vector and are not marked skipped or deleted",
		},
		{
			name: "the wrong dimension",
			change: func(rows []embedverify.TargetRow) {
				rows[0].Dimension = 2
			},
			want: "1 stored vectors do not have the generation's dimension",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			test.change(target)

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains, test.want)
		})
	}
}

// TestVerify_ConsistencyFailuresBlock walks layer 5: whether the run finished
// what it started.
//
// The last row is the epic's cutover rule -- a mutable source with no
// consistency mode cannot be declared ready, because nothing establishes that
// what was read is what is there.
func TestVerify_ConsistencyFailuresBlock(t *testing.T) {
	tests := []struct {
		name   string
		change func(*embedverify.RunState)
		want   string
	}{
		{
			name: "the snapshot is unfinished", change: func(s *embedverify.RunState) { s.SnapshotComplete = false },
			want: "the backfill has not reached the end of its snapshot",
		},
		{
			name:   "catch-up has not reached the barrier",
			change: func(s *embedverify.RunState) { s.CatchUpReached = false },
			want:   "catch-up has not reached the barrier, so changes after the snapshot are unprocessed",
		},
		{
			name:   "a mutable source with no consistency mode",
			change: func(s *embedverify.RunState) { s.SourceMutable = true },
			want: "the source is mutable and the run has no consistency mode, so nothing establishes that " +
				"the backfill covers the source as it is now",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			test.change(&state)

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains, test.want)
		})
	}
}

// TestVerify_AMutableSourceWithAConsistencyModeIsAllowed is the control for the
// last row above: the rule is about the ABSENCE of a mode, not about mutability.
func TestVerify_AMutableSourceWithAConsistencyModeIsAllowed(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	state.SourceMutable = true
	state.ConsistencyMode = "outbox"

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_ASkippedRowIsNotACoverageGap keeps a deliberate gap from reading
// as a failure, and from going unsaid.
//
// The specification declined to embed the row -- an empty input under a skip
// policy -- and verification has to tell that from a row nobody got to. It is
// still reported: a policy that skips nine rows in ten passes every layer here
// and answers a tenth of the queries the generation was built for, and the
// operator is the one who can tell which of those two happened.
func TestVerify_ASkippedRowIsNotACoverageGap(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	source[1].Skipped = true
	target = target[:1]

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
	c.Assert(report.Blocking(), qt.HasLen, 0)
	c.Assert(summaries(report), qt.DeepEquals, []string{
		"1 in-scope source rows were skipped by the specification and carry no vector",
	})
	c.Assert(report.Findings[0].Severity, qt.Equals, embedverify.Advisory)
}

// TestVerify_ASetWhoseOrdinalsAreWrongBlocks is the finding as a chunked corpus
// leaves it.
//
// Reading a key that holds several rows as a duplicate and nothing else is
// wrong there, because several rows per key is the normal shape. What is left
// to report is a set whose stored rows are not 0, 1, 2 ... in order -- the
// shape a half-completed set write leaves behind (ADR 0017 section 3.5).
//
// Next to its twin rather than appended, because that is the only shape the
// reader can produce: `verificationQuery` orders by the key columns, so the
// rows of one key arrive adjacent. Verifying a corpus without holding it means
// the set is folded by that adjacency instead of by a map, and a fixture that
// scatters the rows asserts against a walk no server hands back
// (stokaro/ptah#2621).
func TestVerify_ASetWhoseOrdinalsAreWrongBlocks(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	target = slices.Insert(target, 1, target[0])

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains,
		"1 source keys hold rows their chunk set does not declare")
}

// TestVerify_AWellFormedSetIsNotAFinding is the discrimination the test above
// cannot make on its own.
//
// Two rows at one key satisfy both the old rule and the new one's failure case,
// so a walk that had simply kept reporting every repeated key would pass that
// test and block every chunked corpus. This is the shape that separates them:
// the same key, two rows, ordinals 0 and 1, and nothing wrong with it.
func TestVerify_AWellFormedSetIsNotAFinding(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	second := target[0]
	second.Ordinal = 1
	target = slices.Insert(target, 1, second)

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_AnEmptyCorpusSaysSo is the finding a clean report over nothing
// otherwise does not carry.
//
// Every layer passes over an empty corpus, and that reads exactly like every
// layer passing. The counts are in the header; the findings list is what a
// pipeline reads, and a readiness answer taken from an empty one would move
// queries onto a corpus with no vectors. The reachable cause is a
// `source.filter` with a typo in it, where the backfill embeds nothing and the
// verification reads the same nothing through the same predicate, so the two
// agree perfectly (stokaro/ptah#2870).
func TestVerify_AnEmptyCorpusSaysSo(t *testing.T) {
	c := qt.New(t)
	expectation, structure, _, _, state := healthy()

	report := verify(c, expectation, structure,
		make([]embedverify.SourceRow, 0), make([]embedverify.TargetRow, 0), state)

	c.Assert(report.SourceRows, qt.Equals, 0)
	c.Assert(summaries(report), qt.Contains,
		"this generation covers no source rows, so every layer below passed over nothing: "+
			"check the specification's source filter and schema before cutting over to it")
}

// TestVerify_AnEmptyCorpusStillPasses is the other half, and it is the half
// that says what this change is NOT.
//
// An empty generation is not wrong: a table being backfilled before its first
// rows arrive is a specification doing what it says. Turning the observation
// into a refusal would be a gate an environment cannot turn off, and whether
// one should exist is a policy question this does not answer.
func TestVerify_AnEmptyCorpusStillPasses(t *testing.T) {
	c := qt.New(t)
	expectation, structure, _, _, state := healthy()

	report := verify(c, expectation, structure,
		make([]embedverify.SourceRow, 0), make([]embedverify.TargetRow, 0), state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
	c.Assert(report.Blocking(), qt.HasLen, 0)
}

// TestVerify_APopulatedCorpusDoesNotSaySo is the control both need.
//
// Without it, an advisory added unconditionally would satisfy the first test
// and appear on every healthy run, which is how a finding stops being read.
func TestVerify_APopulatedCorpusDoesNotSaySo(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.SourceRows > 0, qt.IsTrue)
	c.Assert(summaries(report), qt.Not(qt.Contains),
		"this generation covers no source rows, so every layer below passed over nothing: "+
			"check the specification's source filter and schema before cutting over to it")
}

// TestVerify_ASourceRowIsCountedOncePerKey is the count a chunked corpus makes
// wrong in a way nothing else notices.
//
// A joined verification over a set repeats the SOURCE row once per stored
// chunk, because that is what a join does. Counting each would report a corpus
// several times its own size -- and every one of those repeats would also
// decide the key's coverage again, so a source row with three chunks would be
// judged three times and appear three times in whatever finding it produced.
//
// Two rows for one key, both well formed, and one source row: that is the whole
// shape, and the count is the only place it shows.
func TestVerify_ASourceRowIsCountedOncePerKey(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	second := target[0]
	second.Ordinal = 1
	target = slices.Insert(target, 1, second)

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.SourceRows, qt.Equals, len(source))
	c.Assert(report.TargetRows, qt.Equals, len(target))
}

// TestVerify_ASetWithAGapBlocks is the other half of malformed.
//
// Ordinals 0 and 2 is what a set write that stored its members and died before
// removing the surplus can leave, and it is invisible to a check that only
// looked for repeats.
func TestVerify_ASetWithAGapBlocks(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	third := target[0]
	third.Ordinal = 2
	target = slices.Insert(target, 1, third)

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains,
		"1 source keys hold rows their chunk set does not declare")
}

// TestVerify_ARowFromAnotherGenerationBlocks is Decision 6 at verification
// time: a row in this column belonging to another generation means two runs
// have written to one place.
func TestVerify_ARowFromAnotherGenerationBlocks(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	target[0].Generation = "gen-0"

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains, "1 target rows belong to another generation")
}

// TestVerify_TheReportIsBoundedAndStable keeps a report about a large failure
// readable, and keeps two runs over one state producing one document.
func TestVerify_TheReportIsBoundedAndStable(t *testing.T) {
	c := qt.New(t)
	expectation, structure, _, _, state := healthy()
	var source []embedverify.SourceRow
	for index := range 100 {
		source = append(source, embedverify.SourceRow{
			Key: string(rune('a'+index%26)) + string(rune('a'+index/26)), InputHash: "hash",
		})
	}

	first := verify(c, expectation, structure, source, nil, state)
	second := verify(c, expectation, structure, source, nil, state)

	c.Assert(first.Blocking(), qt.Not(qt.HasLen), 0)
	c.Assert(first.Findings[0].Count, qt.Equals, 100)
	c.Assert(first.Findings[0].Keys, qt.HasLen, embedverify.MaxReportedKeys)
	c.Assert(summaries(first), qt.DeepEquals, summaries(second))
	c.Assert(first.Findings[0].Keys, qt.DeepEquals, second.Findings[0].Keys)
}

// TestVerify_ASourceWithoutVersionsIsNotStale keeps the version comparison from
// firing where there is nothing to compare.
//
// Under a strategy that establishes no source version -- a content hash, say --
// every source row reports an empty one, and a verifier comparing it against
// what the target recorded would call the entire generation stale on every run.
func TestVerify_ASourceWithoutVersionsIsNotStale(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	source[0].Version = ""
	source[1].Version = ""

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_ATombstoneForADeletedSourceRowIsCorrect pins the state a delete
// leaves behind.
//
// The source row is gone and the target says so. That is what a tombstone is
// for, and a verifier reading it as a row outside the source's scope would fail
// every generation that ever saw a deletion.
func TestVerify_ATombstoneForADeletedSourceRowIsCorrect(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	target = append(target, embedverify.TargetRow{Key: "gone", Generation: generation, Tombstone: true})

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_ATombstoneOverALiveSourceRowIsAGap is the other side, and it is
// Scenario 4 read back.
//
// A row was deleted, the tombstone was written, and the source has it again.
// The target still refuses to answer for a key the source has, which is a
// coverage gap and not a freshness one -- there is no vector to be stale.
func TestVerify_ATombstoneOverALiveSourceRowIsAGap(t *testing.T) {
	tests := []struct {
		name string
		mark func(*embedverify.TargetRow)
	}{
		{name: "a tombstone", mark: func(row *embedverify.TargetRow) { row.Tombstone = true }},
		{name: "a skip", mark: func(row *embedverify.TargetRow) { row.Skipped = true }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			target[1] = embedverify.TargetRow{Key: "2", Generation: generation}
			test.mark(&target[1])

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains,
				"1 in-scope source rows have no vector in this generation")
		})
	}
}

// TestVerify_TheListedKeysAreTheSortedPrefix makes the bound mean something.
//
// Twenty keys out of a hundred thousand is only useful if it is the same twenty
// every time and an operator can find them. Whatever order the rows were walked
// in, the report lists the first twenty in key order.
func TestVerify_TheListedKeysAreTheSortedPrefix(t *testing.T) {
	c := qt.New(t)
	expectation, structure, _, _, state := healthy()
	source := make([]embedverify.SourceRow, 0, 100)
	for index := range 100 {
		// Walk order and key order deliberately disagree: this emits "aa",
		// "ba", "ca" ... so a report listing what it happened to visit first
		// would start "aa", "ba", "ca" rather than "aa", "ab", "ac".
		source = append(source, embedverify.SourceRow{
			Key: string(rune('a'+index%26)) + string(rune('a'+index/26)), InputHash: "hash",
		})
	}

	report := verify(c, expectation, structure, source, nil, state)

	c.Assert(report.Findings[0].Keys, qt.DeepEquals, []string{
		"aa", "ab", "ac", "ad", "ba", "bb", "bc", "bd", "ca", "cb",
		"cc", "cd", "da", "db", "dc", "dd", "ea", "eb", "ec", "ed",
	})
}

// TestVerify_ASkippedRowWrittenAsSkippedPasses is the state a skip policy
// leaves behind once the run has been over the row.
//
// Both sides say the same thing -- the specification declined to embed it -- so
// the absent vector is the correct answer rather than a missing one.
func TestVerify_ASkippedRowWrittenAsSkippedPasses(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	source[1].Skipped = true
	target[1] = embedverify.TargetRow{Key: "2", Generation: generation, Skipped: true}

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_AGenerationNotYetIndexedIsNotJudgedOnItsIndex separates the phases.
//
// Backfill runs before the index is built, and verification during backfill has
// to be able to say something useful about coverage without failing on an index
// nobody has asked for yet.
func TestVerify_AGenerationNotYetIndexedIsNotJudgedOnItsIndex(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	expectation.RequireIndex = false
	structure.IndexExists = false
	structure.IndexMethod = ""
	structure.OperatorClass = ""
	structure.IndexValid = false

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_VerificationOutsideACutoverIgnoresThePointer keeps the drift check
// tied to the plan that gives it meaning.
//
// Asking whether a generation is sound is not asking to cut over to it. Without
// a plan there is no pointer the answer was built against, and whatever queries
// currently read is somebody else's business.
func TestVerify_VerificationOutsideACutoverIgnoresThePointer(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	expectation.PreviousPointer = ""
	structure.ActivePointer = "gen-other"

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
}

// TestVerify_AGenerationWithoutADimensionSaysSo is what replaced two silent
// skips.
//
// A dimension is what both the column check and every stored vector are
// measured against. Guarding each of them on having one meant an expectation
// that arrived without a dimension passed two layers by asking them nothing,
// and the report said the generation was sound.
func TestVerify_AGenerationWithoutADimensionSaysSo(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	expectation.Dimension = 0

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsFalse)
	c.Assert(summaries(report), qt.Contains,
		"the generation declares no dimension, so nothing can be checked against one")
	c.Assert(summaries(report), qt.Not(qt.Contains),
		"2 stored vectors do not have the generation's dimension")
}

// TestVerify_AMissingColumnReportsOnceRatherThanCascading keeps the report
// honest about what is actually wrong.
//
// A catalog that has no column reports nothing about its type, its dimension or
// its index either. Carrying on down the layer turns one fact into four
// findings, three of which are restatements of the first, and an operator
// reading the report has to work out that they are the same problem.
func TestVerify_AMissingColumnReportsOnceRatherThanCascading(t *testing.T) {
	c := qt.New(t)
	expectation, _, source, target, state := healthy()

	report := verify(c, expectation, embedverify.Structure{ExtensionPresent: true}, source, target, state)

	c.Assert(summaries(report), qt.DeepEquals,
		[]string{"the generation's vector column does not exist"})
}

// TestVerify_AMissingIndexReportsOnceRatherThanCascading is the column case one
// level down.
//
// An index that does not exist has no method and no operator class either, so
// continuing past it produces three findings for one fact -- and two of them
// name a mismatch against an empty string, which reads like a different problem
// than the one there is.
func TestVerify_AMissingIndexReportsOnceRatherThanCascading(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	structure.IndexExists = false
	structure.IndexValid = false
	structure.IndexMethod = ""
	structure.OperatorClass = ""

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(summaries(report), qt.DeepEquals, []string{"the generation's index does not exist"})
}

// TestVerify_TheStoredValuesAreAlwaysReportedAsUnread is stokaro/ptah#2622.
//
// Saying it only when a caller declares it has not read the values makes the
// sentence conditional on nothing: `VectorValuesRead` is set in this file and
// nowhere else, and `embedpg.VerificationCorpus` reports each stored vector's
// width and never its values. The finiteness branch such a flag gates cannot
// fire.
//
// It could not fire even if the values were read. Measured live on
// pgvector 0.8.1: `vector`, `halfvec` and `sparsevec` each refuse a NaN and an
// infinity on write, so no such value can be in the corpus. What keeps it out
// is `embedprovider.validateVector`, which has a caller and a test that reddens
// without it.
//
// So the sentence is unconditional, and it says why the gap is not one.
func TestVerify_TheStoredValuesAreAlwaysReportedAsUnread(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Passed(), qt.IsTrue, qt.Commentf("%v", summaries(report)))
	c.Assert(report.Unmeasured, qt.HasLen, 1)
	c.Assert(report.Unmeasured[0], qt.Contains, "the stored vectors were not read back")
	c.Assert(report.Unmeasured[0], qt.Contains, "refuses a non-finite component on write")
}

// TestVerify_AnUnmeasuredVectorCheckIsNotABlocker keeps the note from stopping
// a cutover.
//
// It is something the operator should know, not a reason to refuse: the layer
// that could not run is one that cannot fail on this target anyway.
func TestVerify_AnUnmeasuredVectorCheckIsNotABlocker(t *testing.T) {
	c := qt.New(t)

	expectation, structure, source, target, state := healthy()

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Blocking(), qt.HasLen, 0)
	c.Assert(report.Unmeasured, qt.DeepEquals, []string{
		"the stored vectors were not read back, so their dimension was checked and their " +
			"values were not; the target refuses a non-finite component on write, so nothing " +
			"here could have carried one",
	})
}

// TestVerify_FreshnessIsTheLayerThatHadNoTest is the rule that decides whether
// a corpus is recomputed.
//
// This names LayerFreshness. Testing staleness through
// `embedgen.TargetRow.Stale` instead exercises a second implementation with no
// caller, so the rule that runs goes untested and the rule that is tested does
// not run. Comparing the two is what finds the defect the last row pins.
func TestVerify_FreshnessIsTheLayerThatHadNoTest(t *testing.T) {
	tests := []struct {
		name string
		// sourceVersion and targetVersion are what the two sides carry.
		sourceVersion string
		targetVersion string
		// sourceHash and targetHash are the model input each was computed from.
		sourceHash string
		targetHash string
		wantStale  bool
	}{
		{
			name:       "the text changed",
			sourceHash: "hash-new", targetHash: "hash-1",
			sourceVersion: "7", targetVersion: "7",
			wantStale: true,
		},
		{
			name:       "the source moved past the version the vector was computed at",
			sourceHash: "hash-1", targetHash: "hash-1",
			sourceVersion: "8", targetVersion: "7",
			wantStale: true,
		},
		{
			name:       "neither side records a version, and the text is the same",
			sourceHash: "hash-1", targetHash: "hash-1",
			sourceVersion: "", targetVersion: "",
			wantStale: false,
		},
		{
			// The row was written without a version and the source has one now.
			// That is a strategy change, not evidence the source moved: there
			// is no earlier version to have moved FROM, and the input hash --
			// which matches -- is what answers freshness here.
			//
			// Reporting it stale recomputes a corpus whose text has not
			// changed, at the provider's price.
			name:       "the row carries no version and the source does",
			sourceHash: "hash-1", targetHash: "hash-1",
			sourceVersion: "8", targetVersion: "",
			wantStale: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			source[0].Version, source[0].InputHash = test.sourceVersion, test.sourceHash
			target[0].Version, target[0].InputHash = test.targetVersion, test.targetHash
			source[1].Version, source[1].InputHash = test.sourceVersion, test.sourceHash
			target[1].Version, target[1].InputHash = test.targetVersion, test.targetHash

			report := verify(c, expectation, structure, source, target, state)

			c.Assert(freshnessFindings(report), qt.HasLen, boolToCount(test.wantStale))
		})
	}
}

// freshnessFindings returns the findings the freshness layer reported.
func freshnessFindings(report embedverify.Report) []embedverify.Finding {
	found := make([]embedverify.Finding, 0, len(report.Findings))
	for _, finding := range report.Findings {
		if finding.Layer == embedverify.LayerFreshness {
			found = append(found, finding)
		}
	}
	return found
}

// boolToCount is how many findings a row expects.
//
// The freshness layer reports one finding covering every stale row, so a table
// that expected a row count would be asserting the wrong number.
func boolToCount(stale bool) int {
	counts := map[bool]int{true: 1, false: 0}
	return counts[stale]
}

// TestVerify_ARowNothingWroteIsMissingRatherThanAnotherGenerations is the
// sentence a reader meets first.
//
// Before a backfill, every target row carries an empty generation marker.
// Reporting those as belonging to another generation named a generation that
// does not exist, on every row, and sent an operator looking for it. What is
// true of such a row is that this generation has no vector for it.
//
// Measured against a live PostgreSQL: two rows, prepared and not backfilled,
// reported "2 target rows belong to another generation".
func TestVerify_ARowNothingWroteIsMissingRatherThanAnotherGenerations(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	for index := range target {
		target[index].Generation = ""
		target[index].InputHash = ""
		target[index].Dimension = 0
	}

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(summaries(report), qt.Contains,
		"2 in-scope source rows have no vector in this generation")
	c.Assert(summaries(report), qt.Not(qt.Contains),
		"2 target rows belong to another generation")
}

// TestVerify_ARowAnotherGenerationWroteStillSaysSo is the control.
//
// Without it, treating every unmatched generation as missing would lose the
// finding that matters most in a side-by-side migration: a vector written for
// the corpus next door.
func TestVerify_ARowAnotherGenerationWroteStillSaysSo(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	for index := range target {
		target[index].Generation = "some-other-generation"
	}

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(summaries(report), qt.Contains, "2 target rows belong to another generation")
	c.Assert(summaries(report), qt.Not(qt.Contains),
		"2 in-scope source rows have no vector in this generation")
}

// TestVerify_ATombstoneCarryingAVectorIsOutOfScope closes the hole the
// out-of-scope check left open.
//
// A tombstone is Ptah's own record that a row left scope, so an out-of-scope
// tombstone is the normal outcome and is exempt. One that still holds a vector
// is not that shape at all: Ptah assigns the state column and the vector in one
// UPDATE, so it was written by something else -- and it is searchable, which is
// the whole reason the check exists (stokaro/ptah#2649 finding 2).
func TestVerify_ATombstoneCarryingAVectorIsOutOfScope(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	// A row the source no longer has, tombstoned, and still holding a vector.
	target = append(target, embedverify.TargetRow{
		Key: "4", Generation: generation, Tombstone: true, Dimension: 3,
	})

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(summaries(report), qt.Contains,
		"1 target rows are outside the generation's source scope")
}

// TestVerify_AnOrdinaryTombstoneIsStillExempt is the control.
//
// Reporting every out-of-scope tombstone would satisfy the test above and turn
// the documented way a row leaves scope into a blocking finding on every
// catch-up that processed a deletion.
func TestVerify_AnOrdinaryTombstoneIsStillExempt(t *testing.T) {
	c := qt.New(t)
	expectation, structure, source, target, state := healthy()
	// The same row, tombstoned the way catch-up writes one: no vector.
	target = append(target, embedverify.TargetRow{
		Key: "4", Generation: generation, Tombstone: true,
	})

	report := verify(c, expectation, structure, source, target, state)

	c.Assert(report.Blocking(), qt.HasLen, 0, qt.Commentf("%v", summaries(report)))
}

// TestRenderKey_ShowsACompositeKeyAsATuple is what an operator reads.
//
// The identity is length-prefixed so that no column value can forge a boundary,
// and it is not printable as it stands: a raw identity reads `6:acme1:2`, and
// the joiner it replaced was a control character a terminal swallowed --
// `(acme, 2)` and `(globex, 1)` printed as `acme2` and `globex1`, which is
// ambiguous as well as unreadable, since tenant `a` with id `11` and tenant
// `a1` with id `1` both render as `a11`.
func TestRenderKey_ShowsACompositeKeyAsATuple(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want string
	}{
		{name: "single component", key: embedverify.KeyIdentity("4"), want: "4"},
		{
			name: "two components",
			key:  embedverify.KeyIdentity("acme", "2"),
			want: "(acme, 2)",
		},
		{
			name: "components a comma would have folded",
			key:  embedverify.KeyIdentity("a", "11"),
			want: "(a, 11)",
		},
		{
			name: "the pair that folds onto it",
			key:  embedverify.KeyIdentity("a1", "1"),
			want: "(a1, 1)",
		},
		{
			name: "a component holding the separator the joiner used",
			key:  embedverify.KeyIdentity("a\x1fb", "c"),
			want: "(a\x1fb, c)",
		},
		{
			name: "an identity this package did not produce",
			key:  "not an encoding",
			want: "not an encoding",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(embedverify.RenderKey(test.key), qt.Equals, test.want)
		})
	}
}

func TestVerify_ChunkCoverageAndFreshness(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		expected                    int
		gen, hash, version, finding string
	}{
		{"missing tail", 3, generation, "hash-1", "7", "1 source keys have a different chunk count than their current text requires"},
		{"surplus tail", 1, generation, "hash-1", "7", "1 source keys have a different chunk count than their current text requires"},
		{"later generation", 2, "other", "hash-1", "7", "1 target rows belong to another generation"},
		{"later hash", 2, generation, "other", "7", "1 target rows were computed from a source state that has since changed"},
		{"later version", 2, generation, "hash-1", "6", "1 target rows were computed from a source state that has since changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			expectation, structure, source, target, state := healthy()
			source[0].ExpectedChunks = tc.expected
			second := target[0]
			second.Generation, second.InputHash, second.Version, second.Ordinal = tc.gen, tc.hash, tc.version, 1
			target = slices.Insert(target, 1, second)
			report := verify(c, expectation, structure, source, target, state)
			c.Assert(report.Passed(), qt.IsFalse)
			c.Assert(summaries(report), qt.Contains, tc.finding)
		})
	}
}
