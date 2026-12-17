package conformance_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// formatDefects are the ways the memory provider's migration format can break
// the contract.
type formatDefects struct {
	// encodeCounts writes how many files the process encoded into each body.
	encodeCounts bool
	// splitInvents splits every body into one unit more than it holds.
	splitInvents bool
	// splitDrops splits every body into no unit.
	splitDrops bool
	// refuseEmpty refuses a file of no units.
	refuseEmpty bool
	// stripBinding writes a unit bound to its planned table without the
	// binding, where a correct encoder refuses the unit.
	stripBinding bool
}

// memoryFile is the memory engine's own migration file: the units of one
// direction, each in the Protobuf JSON mapping.
type memoryFile struct {
	Direction string            `json:"direction"`
	Encoded   int64             `json:"encoded,omitempty"`
	Units     []json.RawMessage `json:"units"`
}

// memoryFormats splits and encodes the memory engine's files, and keeps no
// revision history: a history call is refused. A VACUUM runs outside a
// migration file, so a file that holds one is refused, and so is a unit bound
// to the table it was planned against, which the FILE form leaves out.
type memoryFormats struct {
	defects  formatDefects
	encoding atomic.Int64
}

func (f *memoryFormats) EncodeMigration(_ context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	if f.defects.refuseEmpty && len(request.GetUnits()) == 0 {
		return &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{Reason: "a file runs at least one unit"}}, nil
	}
	for _, unit := range request.GetUnits() {
		if strings.HasPrefix(unit.GetSql(), "VACUUM") {
			return &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: unit.GetChangeId(), Reason: "a VACUUM runs outside a migration file"}}, nil
		}
		if strings.Contains(unit.GetSql(), memoryBinding) && !f.defects.stripBinding {
			return &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: unit.GetChangeId(),
				Reason: "the unit is bound to the table it was planned against"}}, nil
		}
	}
	file := memoryFile{Direction: request.GetDirection().String(), Units: make([]json.RawMessage, 0)}
	if f.defects.encodeCounts {
		file.Encoded = f.encoding.Add(1)
	}
	for _, unit := range request.GetUnits() {
		if f.defects.stripBinding {
			unit = &protocol.Unit{ChangeId: unit.GetChangeId(), Body: &protocol.Unit_Sql{Sql: strings.TrimSuffix(unit.GetSql(), memoryBinding)}}
		}
		encoded, err := protojson.Marshal(unit)
		if err != nil {
			return nil, err
		}
		file.Units = append(file.Units, encoded)
	}
	body, err := json.Marshal(file)
	if err != nil {
		return nil, err
	}
	return &protocol.EncodedMigration{Body: string(body)}, nil
}

func (f *memoryFormats) SplitMigration(_ context.Context, request *protocol.SplitMigrationRequest) (*protocol.MigrationSplit, error) {
	var file memoryFile
	if err := json.Unmarshal([]byte(request.GetBody()), &file); err != nil {
		return &protocol.MigrationSplit{Refusal: &protocol.SplitRefusal{End: uint32(len(request.GetBody())), Reason: "the body is not a memory migration file"}}, nil // #nosec G115 -- a body of the memory engine is a few hundred bytes
	}
	if f.defects.splitInvents {
		file.Units = append(file.Units, json.RawMessage(`{"changeId":"invented","sql":"SELECT 1"}`))
	}
	if f.defects.splitDrops {
		file.Units = nil
	}
	result := &protocol.MigrationSplit{}
	for _, raw := range file.Units {
		unit := &protocol.Unit{}
		if err := protojson.Unmarshal(raw, unit); err != nil {
			return nil, err
		}
		result.Units = append(result.Units, &protocol.MigrationUnit{Sql: unit.GetSql(), Native: unit.GetNative(), Source: string(raw),
			Placement: protocol.MigrationUnit_WITH_CHECKPOINT})
	}
	return result, nil
}

func (*memoryFormats) ReadHistory(context.Context, *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	return nil, status.Error(codes.FailedPrecondition, "the memory engine keeps no history")
}

func (*memoryFormats) PrepareHistory(context.Context, *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	return nil, status.Error(codes.FailedPrecondition, "the memory engine keeps no history")
}

func (*memoryFormats) MutateHistory(context.Context, *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	return nil, status.Error(codes.FailedPrecondition, "the memory engine keeps no history")
}

// formatServer is the memory provider with migration files of its own format,
// memory.json, split and encoded by formats.
func (m *memoryProvider) formatServer(formats *memoryFormats) runtime.Server {
	server := m.server()
	features := []string{provider.HistoryFeature, provider.MigrationSplitFeature, provider.MigrationFormatFeature}
	server.Description.Features = append(server.Description.Features, features...)
	engine := server.Description.Engines[0]
	engine.Features = append(engine.Features, features...)
	engine.MigrationFormats = []*protocol.MigrationFormat{{Extension: "memory.json"}}
	server.History, server.MigrationSplits, server.MigrationEncoder = formats, formats, formats
	return server
}

// formatConfig is memoryConfig with configured calls that encode memory.json
// files: the notes table's creation, and a VACUUM the engine refuses to
// encode, which leaves no body to split back.
func formatConfig(target conformance.Target) conformance.Config {
	config := memoryConfig(target, "formats")
	encode := func(description, sql string) *protocol.EncodeMigrationRequest {
		return &protocol.EncodeMigrationRequest{Engine: memoryEngine, Format: "memory.json", Direction: protocol.EncodeMigrationRequest_UP, Description: description,
			Units: []*protocol.Unit{{ChangeId: "create", Body: &protocol.Unit_Sql{Sql: sql}}}}
	}
	config.Calls = append(config.Calls,
		conformance.Call{Name: "encode-notes", Request: encode("create notes", "CREATE TABLE notes (id INTEGER)")},
		conformance.Call{Name: "encode-vacuum", Request: encode("vacuum", "VACUUM")},
	)
	return config
}

func TestCheck_MigrationFormats_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := conformance.InProcess(newMemoryProvider(memoryDefects{}).formatServer(&memoryFormats{}))

	report, err := conformance.Check(c.Context(), formatConfig(target))

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	c.Assert(statuses(report)["migrations.formats"], qt.Equals, conformance.Passed)
	c.Assert(statuses(report)["calls.encode-notes"], qt.Equals, conformance.Passed)
	c.Assert(statuses(report)["calls.encode-vacuum"], qt.Equals, conformance.Passed)
}

// Each row breaks the memory engine's format in one way. The format check
// finds what a file of no units shows, and the configured call what a file
// of one unit shows.
func TestCheck_MigrationFormats_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		defects formatDefects
		failed  []string
		want    string
	}{
		{"a body that depends on more than its request", formatDefects{encodeCounts: true}, []string{"calls.encode-notes", "migrations.formats"},
			"a second call returned another reply to the same request"},
		{"a split that holds a unit the file does not", formatDefects{splitInvents: true}, []string{"calls.encode-notes", "migrations.formats"},
			"the request encodes 0 units and the split of its body holds 1 unit"},
		{"a split that drops the units of the file", formatDefects{splitDrops: true}, []string{"calls.encode-notes"},
			"the request encodes 1 unit and the split of its body holds 0 units"},
		{"a refusal of a file of no units", formatDefects{refuseEmpty: true}, []string{"migrations.formats"}, "EncodeMigration refused a file of no units"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := conformance.InProcess(newMemoryProvider(memoryDefects{}).formatServer(&memoryFormats{defects: test.defects}))

			report, err := conformance.Check(c.Context(), formatConfig(target))

			c.Assert(err, qt.IsNil)
			c.Assert(failed(report), qt.DeepEquals, test.failed, qt.Commentf("%v", report.Err()))
			c.Assert(fmt.Sprint(report.Err()), qt.Contains, test.want)
		})
	}
}
