package conformance_test

import (
	"context"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc/codes"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// hostRequires is what Ptah requires of every provider.
var hostRequires = []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature}

func notesTable() *protocol.Reference { return &protocol.Reference{Kind: "table", Name: "notes"} }

func createNotes() *protocol.Change {
	return &protocol.Change{Id: "create", Object: notesTable(), Operation: &protocol.Change_CreateTable{
		CreateTable: &protocol.Table{Columns: []*protocol.Column{{Name: "id", Type: "INTEGER", Nullable: true}}},
	}}
}

func dropNotes() *protocol.Change {
	return &protocol.Change{Id: "drop", Object: notesTable(), Operation: &protocol.Change_DropTable{DropTable: &protocol.Empty{}}}
}

// memoryConfig gives the suite something for every check: a call, a change,
// a refused unit and a credential address, over the database name names.
func memoryConfig(target conformance.Target, name string) conformance.Config {
	return conformance.Config{
		Target:            target,
		ProviderID:        memoryProviderID,
		RequiredFeatures:  hostRequires,
		CredentialAddress: "memory://user:" + conformance.Canary + "@nowhere/" + name,
		Calls: []conformance.Call{
			{Name: "render-create", Request: &protocol.RenderRequest{Engine: memoryEngine, Changes: []*protocol.Change{createNotes()}}},
			{Name: "render-index", Request: &protocol.RenderRequest{Engine: memoryEngine, Changes: []*protocol.Change{{
				Id: "column", Object: notesTable(), Operation: &protocol.Change_AddColumn{AddColumn: &protocol.Column{Name: "body", Type: "TEXT", Nullable: true}},
			}}}, Refused: true},
		},
		Live: &conformance.Live{
			Address: "memory:///" + name,
			Changes: []conformance.Change{{
				Name:   "notes",
				Apply:  conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{createNotes()}}},
				Revert: conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{dropNotes()}}},
			}},
			Refused: []*protocol.Unit{{ChangeId: "missing", Body: &protocol.Unit_Sql{Sql: "DROP TABLE missing"}}},
		},
	}
}

// statuses maps each check of a report to its outcome.
func statuses(report *conformance.Report) map[string]conformance.Status {
	found := make(map[string]conformance.Status, len(report.Results))
	for _, result := range report.Results {
		found[result.ID] = result.Status
	}
	return found
}

// failed returns the checks of a report that failed, sorted.
func failed(report *conformance.Report) []string {
	var ids []string
	for _, result := range report.Failures() {
		ids = append(ids, result.ID)
	}
	slices.Sort(ids)
	return ids
}

// conforming is the outcome of every check for the memory provider under
// memoryConfig: every check with something to check passes.
func conforming() map[string]conformance.Status {
	return map[string]conformance.Status{
		"bootstrap.start":              conformance.Passed,
		"handshake.other-major":        conformance.Passed,
		"handshake.contract-major":     conformance.Passed,
		"handshake.host-features":      conformance.Passed,
		"handshake.required-features":  conformance.Passed,
		"handshake.contract-26.0-host": conformance.Passed,
		"handshake.minimum-contract":   conformance.Passed,
		"description.valid":            conformance.Passed,
		"description.identity":         conformance.Passed,
		"description.stable":           conformance.Passed,
		"negotiation.description":      conformance.Passed,
		"services.advertised":          conformance.Passed,
		"services.unadvertised":        conformance.Passed,
		"sessions.unknown":             conformance.Passed,
		"database-context.credentials": conformance.NotApplicable,
		"models.recorded":              conformance.NotApplicable,
		"migrations.formats":           conformance.NotApplicable,
		"migrations.file-units":        conformance.NotApplicable,
		"calls.render-create":          conformance.Passed,
		"calls.render-index":           conformance.Passed,
		"live.open":                    conformance.Passed,
		"live.close":                   conformance.Passed,
		"live.sessions":                conformance.Passed,
		"live.restart":                 conformance.NotApplicable,
		"live.inspect":                 conformance.Passed,
		"live.locks":                   conformance.Passed,
		"live.transactions":            conformance.Passed,
		"live.credentials":             conformance.Passed,
		"live.changes.notes":           conformance.Passed,
		"live.refused":                 conformance.Passed,
		"live.calls":                   conformance.NotApplicable,
		"services.exercised":           conformance.NotApplicable,
		"reasons.negotiated":           conformance.Passed,
		"reasons.redacted":             conformance.Passed,
	}
}

// assertConforms asserts a report of the memory provider under memoryConfig
// in which nothing failed.
func assertConforms(c *qt.C, report *conformance.Report) {
	c.Helper()
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(report.Provider.ID, qt.Equals, memoryProviderID)
	c.Assert(report.Provider.Engines, qt.DeepEquals, []string{memoryEngine})
	c.Assert(report.Contract, qt.Equals, provider.ContractString(provider.Contract()))
	c.Assert(statuses(report), qt.DeepEquals, conforming())
}

func TestCheck_HappyPath(t *testing.T) {
	t.Run("in process", func(t *testing.T) {
		c := qt.New(t)
		target := conformance.InProcess(newMemoryProvider(memoryDefects{}).server())

		report, err := conformance.Check(c.Context(), memoryConfig(target, "happy"))

		c.Assert(err, qt.IsNil)
		assertConforms(c, report)
		c.Assert(report.Target, qt.Equals, "in-process")
	})
	t.Run("a wire service", func(t *testing.T) {
		c := qt.New(t)
		target := conformance.Wire(wireTarget(c, newMemoryProvider(memoryDefects{}), wireDefects{}))

		report, err := conformance.Check(c.Context(), memoryConfig(target, "happy"))

		c.Assert(err, qt.IsNil)
		assertConforms(c, report)
		c.Assert(report.Target, qt.Equals, "wire")
	})
}

// A credential of the live address shorter than five characters is quoted
// only where it stands as one. The memory provider refuses the credential
// address with a reason that says "database", which holds the credential
// "data" as letters of a word, and conforms.
func TestCheck_KeepsTheWordsOfAShortCredential_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).server())
	config := memoryConfig(target, "short")
	config.Live.Address += "?password=data"

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	assertConforms(c, report)
}

// A credential shorter than five characters is found after its user's name
// and a ":", where a session that names the login quotes it, as well as
// between the ":" and the "@" of an address. The suite reads the user name of
// the live address for that.
func TestCheck_FindsAShortCredentialAfterItsUser_FailurePath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{leakLogin: true}).server())
	config := memoryConfig(target, "login")
	config.CredentialAddress = ""
	config.Live.Address = "memory://app:ab@/login"

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err().Error(), qt.Contains, "session server version")
	c.Assert(failed(report), qt.DeepEquals, []string{"reasons.redacted"}, qt.Commentf("%v", report.Err()))
}

// A flag whose name holds a secret word, such as _foreign_keys, holds no
// secret, so a provider that quotes it conforms.
func TestCheck_AcceptsAQuotedFlagNamedForAKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{echoSettings: true}).server())
	config := memoryConfig(target, "flag")
	config.Live.Address = "memory:///flag?_foreign_keys=false"

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(statuses(report), qt.DeepEquals, conforming())
}

// The control for the test above: a provider that quotes a secret setting
// leaks it.
func TestCheck_FindsAQuotedSecretSetting_FailurePath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{echoSettings: true}).server())
	config := memoryConfig(target, "flag")
	config.Live.Address = "memory:///flag?api_key=Ap1KeyValue9"

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(failed(report), qt.DeepEquals, []string{"reasons.redacted"}, qt.Commentf("%v", report.Err()))
}

// A provider that needs a two-way feature refuses a host that lists none, as
// it refuses a host that leaves out that one feature, and the suite holds
// both refusals to one rule.
func TestCheck_HostWithoutTwoWayFeatures_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).tableOwnerServer())

	report, err := conformance.Check(c.Context(), memoryConfig(target, "owner"))

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(statuses(report), qt.DeepEquals, conforming())
}

// Each row breaks the memory provider in one way, and the suite fails
// exactly the checks that exist to find that defect. Without the defect,
// TestCheck_HappyPath passes every one of them.
func TestCheck_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		defects memoryDefects
		want    []string
	}{
		{name: "serializable unavailable", defects: memoryDefects{beginID: "t4", beginCode: codes.Unavailable}, want: []string{"live.transactions"}},
		{name: "serializable handle changed", defects: memoryDefects{beginID: "t4", wrongHandle: true}, want: []string{"live.transactions"}},
		{name: "serializable downgraded", defects: memoryDefects{beginID: "t4"}, want: []string{"live.transactions"}},
		{name: "serializable failed", defects: memoryDefects{beginID: "t4", beginCode: codes.Internal}, want: []string{"live.transactions"}},
		{name: "fenced ID failed", defects: memoryDefects{beginID: "t3", beginCode: codes.Internal}, want: []string{"live.transactions"}},
		{name: "closed session failed", defects: memoryDefects{beginID: "t6", beginCode: codes.Internal}, want: []string{"live.transactions"}},
		{name: "a render reply the validator refuses",
			defects: memoryDefects{renderDropsUnit: true},
			want:    []string{"calls.render-create", "live.changes.notes", "live.refused"},
		},
		{
			name:    "a render that depends on more than its request",
			defects: memoryDefects{renderCounts: true},
			want:    []string{"calls.render-create"},
		},
		{
			name:    "a reason that quotes the address",
			defects: memoryDefects{leakAddress: true},
			want:    []string{"live.credentials", "reasons.redacted"},
		},
		{
			name:    "a reply field of a feature the host did not list",
			defects: memoryDefects{unreadRegardless: true},
			want:    []string{"live.inspect"},
		},
		{
			name:    "a lock two sessions hold",
			defects: memoryDefects{sharedLocks: true},
			want:    []string{"live.locks"},
		},
		{
			name:    "namespaces a host that did not list them reads",
			defects: memoryDefects{namespacesRegardless: true},
			want:    []string{"live.inspect"},
		},
		{
			name:    "a seed ledger reserved for a host that did not list it",
			defects: memoryDefects{seedsRegardless: true},
			want:    []string{"live.inspect"},
		},
		{
			name:    "a UNIQUE constraint a host that did not list it reads",
			defects: memoryDefects{uniqueRegardless: true},
			want:    []string{"live.inspect"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(test.defects).server())

			report, err := conformance.Check(c.Context(), memoryConfig(target, "broken"))

			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, test.want, qt.Commentf("%v", report.Err()))
			c.Assert(report.Err(), qt.ErrorIs, conformance.ErrNonconforming)
		})
	}
}

// A provider outside the SDK can send what the SDK's server would not let
// one send. Each row breaks the wire service in one way.
func TestCheck_WireFailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		defects wireDefects
		want    []string
	}{
		{"other major", wireDefects{acceptRevision: true}, []string{"handshake.other-major"}},
		{"other contract", wireDefects{acceptContract: true}, []string{"handshake.contract-major"}},
		{"missing requirement", wireDefects{acceptRequirement: true}, []string{"handshake.required-features"}},
		{"future host", wireDefects{futureMinimum: true}, []string{"description.valid", "handshake.minimum-contract", "negotiation.description"}},
		{"changed description", wireDefects{unstable: true}, []string{"description.stable"}},
		{"unadvertised context", wireDefects{unadvertised: true}, []string{"services.unadvertised"}},
		{"unknown session", wireDefects{unknownSession: true}, []string{"sessions.unknown"}},
		{"refused open", wireDefects{failOpen: true}, []string{"live.open"}},
		{"serves closed session", wireDefects{stillOpen: true}, []string{"live.close"}},
		{"closes both sessions", wireDefects{closeBoth: true}, []string{"live.sessions"}},
		{"error message quotes credential", wireDefects{leakStatus: true}, []string{"live.credentials", "reasons.redacted"}},
		{
			name:    "a description that ignores the host's features",
			defects: wireDefects{describeAll: true},
			want:    []string{"handshake.contract-26.0-host", "handshake.host-features", "live.inspect", "negotiation.description", "reasons.negotiated"},
		},
		{
			name:    "a reason the host did not negotiate",
			defects: wireDefects{reasonAlways: true},
			want:    []string{"reasons.negotiated"},
		},
		{
			name:    "a certified release line that names an image and a linked engine",
			defects: wireDefects{imageAndLinked: true},
			want:    []string{"description.valid", "handshake.contract-26.0-host", "negotiation.description"},
		},
		{
			name:    "enum columns a host that did not list them receives",
			defects: wireDefects{enumColumnsRegardless: true},
			want:    []string{"handshake.contract-26.0-host", "negotiation.description"},
		},
		{
			name:    "an offered service that answers Unimplemented",
			defects: wireDefects{renderUnimplemented: true},
			want:    []string{"calls.render-create", "live.changes.notes", "live.refused", "services.advertised"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.Wire(wireTarget(c, newMemoryProvider(memoryDefects{}), test.defects))

			report, err := conformance.Check(c.Context(), memoryConfig(target, "broken"))

			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, test.want, qt.Commentf("%v", report.Err()))
		})
	}
}

func TestCheck_SerializableRefusal(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{beginID: "t4", beginCode: codes.FailedPrecondition}).server())
	report, err := conformance.Check(c.Context(), memoryConfig(target, "refuse"))
	c.Assert(err, qt.IsNil)
	assertConforms(c, report)
	c.Assert(report.Results, qt.Contains, conformance.Result{ID: "live.transactions", Status: conformance.Passed, Detail: "the provider does not offer SERIALIZABLE"})
}

func TestCheck_CanceledApply(t *testing.T) {
	checkCanceledChange(t, "ptah-conformance-apply-notes")
}

func TestCheck_CanceledRefusedPrefix(t *testing.T) {
	checkCanceledChange(t, "ptah-conformance-refused-prefix")
}

func checkCanceledChange(t *testing.T, request string) {
	t.Helper()
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	m := newMemoryProvider(memoryDefects{cancelRequest: request, cancel: cancel})
	config := memoryConfig(conformance.InProcess(m.server()), "canceled")
	report, err := conformance.Check(ctx, config)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(report.Failures(), qt.HasLen, 0)
	c.Assert(statuses(report), qt.Not(qt.Contains), "live.refused")
	m.mu.Lock()
	defer m.mu.Unlock()
	c.Assert(m.databases["canceled"], qt.HasLen, 0)
	c.Assert(m.sessions, qt.HasLen, 0)
}

func TestCheck_DoesNotRevertAnUnappliedChange(t *testing.T) {
	c := qt.New(t)
	m := newMemoryProvider(memoryDefects{})
	m.databases["existing"] = map[string][]*protocol.Column{"notes": {{Name: "original", Type: "INTEGER", Nullable: true}}}
	config := memoryConfig(conformance.InProcess(m.server()), "existing")
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.IsNil)
	c.Assert(failed(report), qt.DeepEquals, []string{"live.changes.notes"})
	m.mu.Lock()
	defer m.mu.Unlock()
	c.Assert(m.databases["existing"]["notes"], qt.HasLen, 1)
	c.Assert(m.databases["existing"]["notes"][0].GetName(), qt.Equals, "original")
}

func TestCheck_LostApplyReplyWithUnchangedDatabase(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	m := newMemoryProvider(memoryDefects{cancelRequest: "ptah-conformance-apply-notes", cancel: cancel, cancelBeforeApply: true})
	m.databases["unchanged"] = map[string][]*protocol.Column{"notes": {{Name: "original", Type: "INTEGER", Nullable: true}}}
	config := memoryConfig(conformance.InProcess(m.server()), "unchanged")
	report, err := conformance.Check(ctx, config)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(report.Failures(), qt.HasLen, 0)
	m.mu.Lock()
	defer m.mu.Unlock()
	c.Assert(m.databases["unchanged"]["notes"], qt.HasLen, 1)
	c.Assert(m.databases["unchanged"]["notes"][0].GetName(), qt.Equals, "original")
	c.Assert(m.sessions, qt.HasLen, 0)
}

func TestCheck_CanceledChangeReportsFailedCleanup(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	m := newMemoryProvider(memoryDefects{cancelRequest: "ptah-conformance-apply-notes", cancel: cancel})
	config := memoryConfig(conformance.InProcess(m.server()), "cleanup")
	config.Live.Changes[0].Revert.Render.Changes[0].Object.Name = "missing"
	report, err := conformance.Check(ctx, config)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err, qt.ErrorMatches, "(?s).*cleanup.*notes.*")
	c.Assert(report.Failures(), qt.HasLen, 0)
	m.mu.Lock()
	defer m.mu.Unlock()
	c.Assert(m.sessions, qt.HasLen, 0)
}

func TestCheck_ContextCredential_FailurePath(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.Wire(wireTarget(c, newMemoryProvider(memoryDefects{}), wireDefects{leakContext: true})), "offline")
	config.Live = nil
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.IsNil)
	c.Assert(failed(report), qt.DeepEquals, []string{"database-context.credentials", "reasons.redacted"}, qt.Commentf("%v", report.Err()))
}

func TestCheck_SessionsWithoutInspection(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.Wire(wireTarget(c, newMemoryProvider(memoryDefects{}), wireDefects{noInspect: true})), "limited")
	config.RequiredFeatures = nil
	config.Live.Changes = nil
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.IsNil)
	for _, id := range []string{"live.close", "live.sessions", "live.restart"} {
		c.Assert(statuses(report)[id], qt.Equals, conformance.NotApplicable, qt.Commentf("%s", id))
	}
}

func TestCheck_RefusedPrefixCleanup(t *testing.T) {
	for _, answer := range []string{"unknown", "not applied", "wrong count", "applied"} {
		t.Run(answer, func(t *testing.T) {
			c := qt.New(t)
			memory := newMemoryProvider(memoryDefects{})
			config := memoryConfig(conformance.Wire(wireTarget(c, memory, wireDefects{prefix: answer})), "prefix")
			report, err := conformance.Check(c.Context(), config)
			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, []string{"live.refused"}, qt.Commentf("%v", report.Err()))
			config.Target = conformance.InProcess(memory.server())
			next, err := conformance.Check(c.Context(), config)
			c.Assert(err, qt.IsNil)
			c.Assert(next.Err(), qt.IsNil)
		})
	}
}

// A call without a result says what came of it, for a refused unit alone and
// behind the prefix it ends.
func TestCheck_RefusedUnitWithoutAResult_FailurePath(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.InProcess(newMemoryProvider(memoryDefects{loseRefused: true}).server()), "lost")

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failures(), qt.DeepEquals, []conformance.Result{{ID: "live.refused", Status: conformance.Failed, Detail: "" +
		"refused unit 0 has no confirmed outcome: Execute refused: Internal: the memory engine lost the batch\n" +
		"the prefix and a refused unit have no confirmed outcome: Execute refused: Internal: the memory engine lost the batch\n" +
		"the database read the same after the change as before it"}})
}

func TestCheck_LostCommit_FailurePath(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.Wire(wireTarget(c, newMemoryProvider(memoryDefects{}), wireDefects{loseCommit: true})), "commit")

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failures(), qt.DeepEquals, []conformance.Result{{ID: "live.transactions", Status: conformance.Failed,
		Detail: "committing an empty transaction did not answer COMMITTED: Unavailable: the commit got no answer"}})
}

func TestCheck_AmbiguousPassword_FailurePath(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.InProcess(newMemoryProvider(memoryDefects{}).server()), "admin")
	config.Live.Address = "memory://admin:admin@/admin"
	report, err := conformance.Check(c.Context(), config)
	c.Assert(err, qt.ErrorIs, conformance.ErrConfig)
	c.Assert(err.Error(), qt.Not(qt.Contains), "admin")
	c.Assert(report, qt.IsNil)
}
