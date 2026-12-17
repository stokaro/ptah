package conformance_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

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
}

// fileRenderer renders as the memory provider does, and binds each unit it
// renders outside the FILE form to its planned table.
type fileRenderer struct {
	*memoryProvider
	defects fileDefects
}

func (f fileRenderer) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	file := request.GetForm() == protocol.RenderRequest_FILE
	if file && f.defects.refuseFile {
		return &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: request.GetChanges()[0].GetId(), Reason: protocol.RenderRefusal_NO_FILE_FORM,
			Message: "the change holds only on the planned table"}}, nil
	}
	result, err := f.memoryProvider.Render(ctx, request)
	if err != nil || file && !f.defects.keepBinding {
		return result, err
	}
	for _, unit := range result.GetUnits() {
		unit.Body = &protocol.Unit_Sql{Sql: unit.GetSql() + memoryBinding}
	}
	return result, nil
}

// fileServer is formatServer with render.file-units on the provider and its
// engine, rendered by a fileRenderer.
func (m *memoryProvider) fileServer(formats *memoryFormats, defects fileDefects) runtime.Server {
	server := m.formatServer(formats)
	server.Description.Features = append(server.Description.Features, provider.RenderFileUnitsFeature)
	server.Description.Engines[0].Features = append(server.Description.Engines[0].Features, provider.RenderFileUnitsFeature)
	server.Renderer = fileRenderer{memoryProvider: m, defects: defects}
	return server
}

// A FILE render whose units a file holds passes, and so does one that
// refuses a change by name.
func TestCheck_FileUnits_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		defects fileDefects
	}{
		{"units without the binding", fileDefects{}},
		{"a refusal of a change", fileDefects{refuseFile: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(memoryDefects{}).fileServer(&memoryFormats{}, test.defects))

			report, err := conformance.Check(c.Context(), formatConfig(target))

			c.Assert(err, qt.IsNil)
			c.Assert(report.Err(), qt.IsNil)
			c.Assert(statuses(report)["migrations.file-units"], qt.Equals, conformance.Passed)
			c.Assert(statuses(report)["calls.render-create"], qt.Equals, conformance.Passed)
			c.Assert(statuses(report)["live.changes.notes"], qt.Equals, conformance.Passed)
		})
	}
}

// Each row breaks the FILE form in one way: a unit the format cannot hold,
// and an encoder that rewrites a unit so that its split differs.
func TestCheck_FileUnits_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		formats formatDefects
		file    fileDefects
		want    string
	}{
		{"a FILE unit that keeps its binding", formatDefects{}, fileDefects{keepBinding: true},
			`EncodeMigration refused the FILE units, at unit "create": the unit is bound to the table it was planned against`},
		{"an encoder that rewrites a bound unit", formatDefects{stripBinding: true}, fileDefects{keepBinding: true},
			"invalid provider protocol exchange: migration format: unit 1 of the split of an encoded body differs from the unit it encodes"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(memoryDefects{}).fileServer(&memoryFormats{defects: test.formats}, test.file))

			report, err := conformance.Check(c.Context(), formatConfig(target))

			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, []string{"migrations.file-units"}, qt.Commentf("%v", report.Err()))
			c.Assert(fmt.Sprint(report.Err()), qt.Contains, "the FILE form of call render-create: the UP file of format memory.json: "+test.want)
		})
	}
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
