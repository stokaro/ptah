package conformance_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// exercised returns the result of the check of what a run put to use.
func exercised(c *qt.C, report *conformance.Report) conformance.Result {
	c.Helper()
	c.Assert(report.Err(), qt.IsNil)
	for _, result := range report.Results {
		if result.ID == "services.exercised" {
			return result
		}
	}
	c.Fatal("the report has no services.exercised result")
	return conformance.Result{}
}

// A service that received an empty request alone is named with the RPCs the
// run left out, and a feature that is a field of other messages when no
// message used it. A service the run checked is not.
func TestCheck_NamesWhatTheRunDidNotExercise(t *testing.T) {
	c := qt.New(t)
	server := newMemoryProvider(memoryDefects{}).server()
	server.Description.Features = append(server.Description.Features, provider.StatementTimeoutFeature)
	config := memoryConfig(conformance.InProcess(server), "unexercised")
	config.Live.Calls = []conformance.LiveCall{{Name: "seed-tables", Request: func(session *protocol.Session) proto.Message {
		return &protocol.ListSeedTablesRequest{SessionId: session.GetId()}
	}}}

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(exercised(c, report), qt.DeepEquals, conformance.Result{ID: "services.exercised", Status: conformance.NotApplicable, Detail: "" +
		"data.seeds: ApplySeed, RecordSeed, ReadSeedLedger received no request but an empty one\n" +
		"schema.common-objects: PrepareCommonObjects received no request but an empty one\n" +
		"values.normalize: NormalizeValues received no request but an empty one\n" +
		"no request or reply used units.statement-timeout; only the description and its negotiation were checked\n" +
		"no message shows whether the engine does what schema.common-table-identity.v1 says"})
}

// A feature a request uses by a field or a value of its own, as
// render.file-units is used by the FILE form, counts as used although no
// target_features names it.
func TestCheck_AFeatureUsedByAFieldIsExercised(t *testing.T) {
	c := qt.New(t)
	server := newMemoryProvider(memoryDefects{}).fileServer(&memoryFormats{}, fileDefects{})
	c.Assert(server.Description.Features, qt.Contains, provider.RenderFileUnitsFeature)
	config := memoryConfig(conformance.InProcess(server), "file")

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(statuses(report)["migrations.file-units"], qt.Equals, conformance.Passed)
	c.Assert(exercised(c, report).Detail, qt.Not(qt.Contains), provider.RenderFileUnitsFeature)
}

// The checks that name a session the provider never opened do not exercise a
// service: an offline run leaves the session-bound services out.
func TestCheck_AnOfflineRunLeavesTheSessionServicesOut(t *testing.T) {
	c := qt.New(t)
	config := memoryConfig(conformance.InProcess(newMemoryProvider(memoryDefects{}).server()), "offline")
	config.Live = nil

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(exercised(c, report).Detail, qt.Contains, "sessions.locks: TryLock, CheckLock, ReleaseLock received no request but an empty one\n")
	c.Assert(exercised(c, report).Detail, qt.Contains, "units.execute: Execute received no request but an empty one\n")
	c.Assert(exercised(c, report).Detail, qt.Not(qt.Contains), "schema.render")
}

// A run that exercised everything the provider offers passes the check.
func TestCheck_EverythingExercised_HappyPath(t *testing.T) {
	c := qt.New(t)
	memory := newMemoryProvider(memoryDefects{})
	description := memoryDescription()
	description.Features = []string{provider.RenderFeature}
	engine := description.Engines[0]
	engine.Features, engine.CommonObjects, engine.EnumColumns, engine.ReleaseLines = nil, nil, nil, nil
	config := memoryConfig(conformance.InProcess(runtime.Server{Description: description, Sessions: memory, Renderer: memory}), "whole")
	config.RequiredFeatures, config.Live = nil, nil

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(exercised(c, report), qt.DeepEquals, conformance.Result{ID: "services.exercised", Status: conformance.Passed})
}
