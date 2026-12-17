package conformance_test

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// memoryBinding ends a memory unit rendered outside the FILE form: it binds
// the unit to the table it was planned against, which a migration file must
// not hold.
const memoryBinding = " -- bound to the planned table"

// fileDefects are the ways the memory provider's FILE form can break the
// contract.
type fileDefects struct {
	// keepBinding writes, in the FILE form, the binding the ANY form writes.
	keepBinding bool
	// refuseFile refuses the first change of every FILE render, which the
	// contract allows.
	refuseFile bool
	// countRenders ends each FILE unit with the number of FILE renders so
	// far, so that the reply depends on more than its request.
	countRenders bool
}

// fileRenderer renders as the memory provider does, and binds each unit it
// renders outside the FILE form to its planned table.
type fileRenderer struct {
	*memoryProvider
	defects fileDefects
	renders *atomic.Int64
}

func (f fileRenderer) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	file := request.GetForm() == protocol.RenderRequest_FILE
	if file && f.defects.refuseFile {
		return &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: request.GetChanges()[0].GetId(), Reason: protocol.RenderRefusal_NO_FILE_FORM,
			Message: "the change holds only on the planned table"}}, nil
	}
	result, err := f.memoryProvider.Render(ctx, request)
	if err != nil {
		return result, err
	}
	var suffix string
	switch {
	case !file || f.defects.keepBinding:
		suffix = memoryBinding
	case f.defects.countRenders:
		suffix = fmt.Sprintf(" -- FILE render %d", f.renders.Add(1))
	default:
		return result, nil
	}
	for _, unit := range result.GetUnits() {
		unit.Body = &protocol.Unit_Sql{Sql: unit.GetSql() + suffix}
	}
	return result, nil
}

// fileServer is formatServer with render.file-units on the provider and its
// engine, rendered by a fileRenderer.
func (m *memoryProvider) fileServer(formats *memoryFormats, defects fileDefects) runtime.Server {
	server := m.formatServer(formats)
	server.Description.Features = append(server.Description.Features, provider.RenderFileUnitsFeature)
	server.Description.Engines[0].Features = append(server.Description.Engines[0].Features, provider.RenderFileUnitsFeature)
	server.Renderer = fileRenderer{memoryProvider: m, defects: defects, renders: new(atomic.Int64)}
	return server
}

// fileWireProvider is a wire provider in front of a fileServer that also
// answers a FILE render for a host that did not list render.file-units, by
// rendering the request in the ANY form. The SDK's server refuses such a
// request before the provider sees it, so only a provider outside the SDK can
// answer one.
type fileWireProvider struct {
	*wireProvider
}

// fileWireTarget is the memory provider's fileServer behind a
// fileWireProvider. Each connection gets a server of its own over the same
// databases and the same history.
func fileWireTarget(c *qt.C, memory *memoryProvider) func() protocol.ProviderServer {
	formats := &memoryFormats{}
	return func() protocol.ProviderServer {
		client, stop, err := runtime.ServeInMemory(memory.fileServer(formats, fileDefects{}))
		c.Assert(err, qt.IsNil)
		c.Cleanup(stop)
		return fileWireProvider{wireProvider: &wireProvider{inner: client}}
	}
}

func (f fileWireProvider) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	f.mu.Lock()
	listed := slices.Contains(f.hostFeatures, provider.RenderFileUnitsFeature)
	f.mu.Unlock()
	if request.GetForm() == protocol.RenderRequest_FILE && !listed {
		request = proto.CloneOf(request)
		request.Form = protocol.RenderRequest_ANY
	}
	return f.wireProvider.Render(ctx, request)
}

func (f fileWireProvider) EncodeMigration(ctx context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	reply, err := f.inner.EncodeMigration(ctx, request)
	return reply, f.refusal(err)
}

func (f fileWireProvider) SplitMigration(ctx context.Context, request *protocol.SplitMigrationRequest) (*protocol.MigrationSplit, error) {
	reply, err := f.inner.SplitMigration(ctx, request)
	return reply, f.refusal(err)
}

func (f fileWireProvider) ReadHistory(ctx context.Context, request *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	reply, err := f.inner.ReadHistory(ctx, request)
	return reply, f.refusal(err)
}

func (f fileWireProvider) PrepareHistory(ctx context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	reply, err := f.inner.PrepareHistory(ctx, request)
	return reply, f.refusal(err)
}

func (f fileWireProvider) MutateHistory(ctx context.Context, request *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	reply, err := f.inner.MutateHistory(ctx, request)
	return reply, f.refusal(err)
}

// details returns the detail of each check of a report.
func details(report *conformance.Report) map[string]string {
	found := make(map[string]string, len(report.Results))
	for _, result := range report.Results {
		found[result.ID] = result.Detail
	}
	return found
}

// A FILE render whose units a file holds passes, and so does one that
// refuses a change by name, which says that no file was encoded.
func TestCheck_FileUnits_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		defects fileDefects
		detail  string
	}{
		{"units without the binding", fileDefects{}, ""},
		{"a refusal of a change", fileDefects{refuseFile: true}, "every FILE render refused a change; no file was encoded"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(memoryDefects{}).fileServer(&memoryFormats{}, test.defects))

			report, err := conformance.Check(c.Context(), formatConfig(target))

			c.Assert(err, qt.IsNil)
			c.Assert(report.Err(), qt.IsNil)
			c.Assert(statuses(report)["migrations.file-units"], qt.Equals, conformance.Passed)
			c.Assert(details(report)["migrations.file-units"], qt.Equals, test.detail)
			c.Assert(statuses(report)["calls.render-create"], qt.Equals, conformance.Passed)
			c.Assert(statuses(report)["live.changes.notes"], qt.Equals, conformance.Passed)
		})
	}
}

// Each row breaks the FILE form in one way: a unit the format cannot hold,
// an encoder that rewrites a unit so that its split differs, and a reply that
// depends on more than its request.
func TestCheck_FileUnits_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		formats formatDefects
		file    fileDefects
		want    string
	}{
		{"a FILE unit that keeps its binding", formatDefects{}, fileDefects{keepBinding: true},
			`the UP file of format memory.json: EncodeMigration refused the FILE units, at unit "create": the unit is bound to the table it was planned against`},
		{"an encoder that rewrites a bound unit", formatDefects{stripBinding: true}, fileDefects{keepBinding: true},
			"the UP file of format memory.json: invalid provider protocol exchange: migration format: unit 1 of the split of an encoded body differs from the unit it encodes"},
		{"a FILE unit that counts the renders", formatDefects{}, fileDefects{countRenders: true},
			"a second call returned another reply to the same request"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(memoryDefects{}).fileServer(&memoryFormats{defects: test.formats}, test.file))

			report, err := conformance.Check(c.Context(), formatConfig(target))

			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, []string{"migrations.file-units"}, qt.Commentf("%v", report.Err()))
			c.Assert(fmt.Sprint(report.Err()), qt.Contains, "the FILE form of call render-create: "+test.want)
		})
	}
}

// A provider outside the SDK can answer a FILE render for a host that did not
// list render.file-units, which the SDK's server would refuse.
func TestCheck_FileUnits_WireFailurePath(t *testing.T) {
	c := qt.New(t)
	target := conformance.Wire(fileWireTarget(c, newMemoryProvider(memoryDefects{})))

	report, err := conformance.Check(c.Context(), formatConfig(target))

	c.Assert(err, qt.IsNil)
	c.Assert(failed(report), qt.DeepEquals, []string{"migrations.file-units"}, qt.Commentf("%v", report.Err()))
	c.Assert(fmt.Sprint(report.Err()), qt.Matches,
		`(?s).*the FILE form of call render-create: Render answered under .+ a request that uses an addition the host did not list.*`)
}

// A provider that does not list the feature has nothing for the check, even
// with a migration format and a configured Render call.
func TestCheck_FileUnits_NotApplicable(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).formatServer(&memoryFormats{}))

	report, err := conformance.Check(c.Context(), formatConfig(target))

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(statuses(report)["migrations.file-units"], qt.Equals, conformance.NotApplicable)
}
