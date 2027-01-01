package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// storedWriteReason is the reason the results below give.
const storedWriteReason = "the revision table has another layout"

func reasonedHistory(outcome protocol.HistoryResult_Outcome, reason string) *protocol.HistoryResult {
	return &protocol.HistoryResult{Scope: historyScope(), RequestId: "write", Outcome: outcome, DiagnosticCode: "E1",
		Message: "cannot write db.example:2136/local", Diagnostic: &protocol.ProviderDiagnostic{Reason: reason}}
}

func reasonedMetadata(kind protocol.MetadataScope_Kind, outcome protocol.MetadataResult_Outcome, reason string) *protocol.MetadataResult {
	return &protocol.MetadataResult{Scope: &protocol.MetadataScope{SessionId: "session", Table: "store", Kind: kind}, RequestId: "write", Outcome: outcome,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: reason}}
}

func reasonedRepeatable(outcome protocol.RepeatableResult_Outcome, holder, reason string) *protocol.RepeatableResult {
	return &protocol.RepeatableResult{Scope: recordScope(), RequestId: "write", Outcome: outcome, HolderRunId: holder,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: reason}}
}

// A write to the revision table that did not apply may say why, and the reason
// reaches the HistoryError after the outcome. The result's message and
// diagnostic_code never do.
func TestHistoryResultReason_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		outcome protocol.HistoryResult_Outcome
		cause   error
		want    string
	}{
		{name: "a refusal", outcome: protocol.HistoryResult_REFUSED, cause: provider.ErrExecution,
			want: "provider history outcome is REFUSED: " + storedWriteReason},
		{name: "a conflict", outcome: protocol.HistoryResult_CONFLICT, cause: provider.ErrExecution,
			want: "provider history outcome is CONFLICT: " + storedWriteReason},
		{name: "an unknown outcome", outcome: protocol.HistoryResult_UNKNOWN, cause: provider.ErrOutcomeUnknown,
			want: "provider history outcome is UNKNOWN: " + storedWriteReason},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := provider.CheckHistoryResult(historyScope(), "write", reasonedHistory(test.outcome, storedWriteReason))

			c.Assert(err, qt.ErrorIs, test.cause)
			c.Assert(err.Error(), qt.Equals, test.want)
			var failure *provider.HistoryError
			c.Assert(err, qt.ErrorAs, &failure)
			c.Assert(failure.Reason, qt.Equals, storedWriteReason)
			c.Assert(failure.Outcome, qt.Equals, test.outcome)
		})
	}
}

// A reason the check cannot read gives the error none: a malformed one, and
// any reason of a result bound to another request, whose outcome is unknown.
func TestHistoryResultReason_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, reason, requestID string
		cause                   error
		want                    string
	}{
		{name: "a reason of two lines", reason: "refused\nby the store", requestID: "write", cause: provider.ErrExecution,
			want: "provider history outcome is REFUSED"},
		{name: "an empty reason", requestID: "write", cause: provider.ErrExecution, want: "provider history outcome is REFUSED"},
		{name: "the result of another request", reason: storedWriteReason, requestID: "other", cause: provider.ErrOutcomeUnknown,
			want: "invalid provider protocol exchange: history result changed its request binding\nprovider history outcome is UNKNOWN"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := provider.CheckHistoryResult(historyScope(), test.requestID, reasonedHistory(protocol.HistoryResult_REFUSED, test.reason))

			c.Assert(err, qt.ErrorIs, test.cause)
			c.Assert(err.Error(), qt.Equals, test.want)
		})
	}
}

// A write to the migration log or the tag store that did not apply names the
// store it addressed, with the reason after the outcome.
func TestMetadataResultReason_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		kind    protocol.MetadataScope_Kind
		outcome protocol.MetadataResult_Outcome
		cause   error
		want    string
	}{
		{name: "a refused log write", kind: protocol.MetadataScope_LOG, outcome: protocol.MetadataResult_REJECTED, cause: provider.ErrExecution,
			want: "provider migration log outcome is REJECTED: " + storedWriteReason},
		{name: "a refused tag write", kind: protocol.MetadataScope_TAGS, outcome: protocol.MetadataResult_REJECTED, cause: provider.ErrExecution,
			want: "provider migration tag store outcome is REJECTED: " + storedWriteReason},
		{name: "a tag write of an unknown outcome", kind: protocol.MetadataScope_TAGS, outcome: protocol.MetadataResult_UNKNOWN,
			cause: provider.ErrOutcomeUnknown, want: "provider migration tag store outcome is UNKNOWN: " + storedWriteReason},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := provider.CheckMetadataResult(reasonedMetadata(test.kind, test.outcome, storedWriteReason))

			c.Assert(err, qt.ErrorIs, test.cause)
			c.Assert(err.Error(), qt.Equals, test.want)
			var failure *provider.MetadataError
			c.Assert(err, qt.ErrorAs, &failure)
			c.Assert(failure.Reason, qt.Equals, storedWriteReason)
			c.Assert(failure.Kind, qt.Equals, test.kind)
			c.Assert(failure.Outcome, qt.Equals, test.outcome)
		})
	}
}

// A metadata error without a reason it can show still names the store, and the
// zero value records an unknown outcome.
func TestMetadataResultReason_FailurePath(t *testing.T) {
	t.Run("a padded reason", func(t *testing.T) {
		c := qt.New(t)
		err := provider.CheckMetadataResult(reasonedMetadata(protocol.MetadataScope_LOG, protocol.MetadataResult_REJECTED, " refused"))
		c.Assert(err, qt.ErrorIs, provider.ErrExecution)
		c.Assert(err.Error(), qt.Equals, "provider migration log outcome is REJECTED")
	})
	t.Run("the zero value", func(t *testing.T) {
		c := qt.New(t)
		err := &provider.MetadataError{}
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		c.Assert(err.Error(), qt.Equals, "provider migration metadata outcome is UNKNOWN")
	})
}

// A write to the record of repeatable migrations that did not apply may say
// why, after the run that holds a conflicting row.
func TestRepeatableResultReason_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		outcome protocol.RepeatableResult_Outcome
		holder  string
		cause   error
		want    string
	}{
		{name: "a refusal", outcome: protocol.RepeatableResult_REFUSED, cause: provider.ErrExecution,
			want: "provider repeatable migration record outcome is REFUSED: " + storedWriteReason},
		{name: "a conflict that names the holder", outcome: protocol.RepeatableResult_CONFLICT, holder: "run-a", cause: provider.ErrExecution,
			want: `provider repeatable migration record outcome is CONFLICT: run "run-a" holds the row: ` + storedWriteReason},
		{name: "an unknown outcome", outcome: protocol.RepeatableResult_UNKNOWN, cause: provider.ErrOutcomeUnknown,
			want: "provider repeatable migration record outcome is UNKNOWN: " + storedWriteReason},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := provider.CheckRepeatableResult(reasonedRepeatable(test.outcome, test.holder, storedWriteReason))

			c.Assert(err, qt.ErrorIs, test.cause)
			c.Assert(err.Error(), qt.Equals, test.want)
			var failure *provider.RepeatableError
			c.Assert(err, qt.ErrorAs, &failure)
			c.Assert(failure.Reason, qt.Equals, storedWriteReason)
			c.Assert(failure.Holder, qt.Equals, test.holder)
		})
	}
}

func TestRepeatableResultReason_FailurePath(t *testing.T) {
	c := qt.New(t)
	err := provider.CheckRepeatableResult(reasonedRepeatable(protocol.RepeatableResult_REFUSED, "", "refused\nby the store"))
	c.Assert(err, qt.ErrorIs, provider.ErrExecution)
	c.Assert(err.Error(), qt.Equals, "provider repeatable migration record outcome is REFUSED")
}

// A diagnostic beside an applied write fails nothing, and no diagnostic makes
// a result invalid: a refused result would turn a confirmed outcome into an
// unknown one.
func TestStoredWriteReasonFailsNoResult(t *testing.T) {
	c := qt.New(t)
	c.Assert(provider.CheckHistoryResult(historyScope(), "write", reasonedHistory(protocol.HistoryResult_APPLIED, storedWriteReason)), qt.IsNil)
	c.Assert(provider.CheckMetadataResult(reasonedMetadata(protocol.MetadataScope_LOG, protocol.MetadataResult_APPLIED, storedWriteReason)), qt.IsNil)
	c.Assert(provider.CheckRepeatableResult(reasonedRepeatable(protocol.RepeatableResult_APPLIED, "", storedWriteReason)), qt.IsNil)

	malformed := reasonedHistory(protocol.HistoryResult_REFUSED, "refused\nby the store")
	c.Assert(provider.ValidateHistoryResult(historyScope(), "write", malformed), qt.IsNil)
	metadata := reasonedMetadata(protocol.MetadataScope_LOG, protocol.MetadataResult_REJECTED, "")
	c.Assert(provider.ValidatePrepareMetadataResult(&protocol.PrepareMetadataRequest{Scope: metadata.Scope, RequestId: "write"}, metadata), qt.IsNil)
	repeatable := reasonedRepeatable(protocol.RepeatableResult_REFUSED, "", "")
	c.Assert(provider.ValidatePrepareRepeatablesResult(&protocol.PrepareRepeatablesRequest{Scope: recordScope(), RequestId: "write"}, repeatable), qt.IsNil)
}
