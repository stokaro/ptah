package main

import (
	"fmt"
	"os"
	"strconv"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// readObjects are the retention objects a read holds with
// FIXTURE_READ_OBJECTS=1, each with the place of its Go directive. Their order
// is not the order of their places.
var readObjects = []struct {
	name      string
	seconds   uint64
	placement protocol.EncodedFragment_Placement
}{
	{name: "daily", seconds: 86400, placement: protocol.EncodedFragment_GO_AFTER_PRIVILEGES},
	{name: "hourly", seconds: 3600, placement: protocol.EncodedFragment_GO_AFTER_SCHEMAS},
}

func objectsRead() bool { return os.Getenv("FIXTURE_READ_OBJECTS") == "1" }

// readRetentionObjects adds readObjects to a read of database, each known
// completely.
func readRetentionObjects(snapshot *protocol.Schema, model *protocol.ValueModel, database string) {
	for _, object := range readObjects {
		owner := &protocol.Reference{Engine: "fixture", Database: database, Kind: retentionKind, Name: object.name}
		snapshot.NativeObjects = append(snapshot.NativeObjects, &protocol.Envelope{ProviderId: "example.org/fixture", Kind: retentionKind, SchemaVersion: model.GetSchemaVersion(),
			Encoding: model.GetEncoding(), DefinitionSha256: model.GetDefinitionSha256(), Owner: owner, Payload: fmt.Appendf(nil, `{"seconds":%d}`, object.seconds)})
		snapshot.Coverage.Subjects = append(snapshot.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: retentionKind, Subject: proto.CloneOf(owner),
			NormalizedSubject: proto.CloneOf(owner), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
	}
}

// objectDirective is the directive of a retention object.
func objectDirective() *protocol.GoSourceDirective {
	return &protocol.GoSourceDirective{Scope: protocol.GoSourceDirective_DOCUMENT, Directive: "ptah:fixture:retention-object", Selector: "retention-object",
		Attributes: []string{"name", "seconds"}, Models: []string{retentionKind}}
}

// encodeObject writes a retention object as its directive.
func encodeObject(id, value, name string, seconds uint64) *protocol.EncodedFragment {
	text := func(key, value string) *protocol.SourceEntry {
		return &protocol.SourceEntry{Key: key, Value: &protocol.SourceValue{Value: &protocol.SourceValue_Text{Text: value}}}
	}
	claim := objectDirective()
	return &protocol.EncodedFragment{ValueIds: []string{value}, Fragment: &protocol.SourceFragment{Id: id, GoDirective: claim, Selector: claim.GetSelector(),
		Content: &protocol.SourceFragment_Value{Value: &protocol.SourceValue{Value: &protocol.SourceValue_Mapping{Mapping: &protocol.SourceMapping{
			Entries: []*protocol.SourceEntry{text("name", name), text("seconds", strconv.FormatUint(seconds, 10))}}}}}}}
}

// placeObjects gives each encoded object its place in readObjects, for a host
// that reads places.
func placeObjects(encoded *protocol.EncodedSource) {
	for _, part := range encoded.GetFragments() {
		if part.GetFragment().GetGoDirective().GetScope() != protocol.GoSourceDirective_DOCUMENT {
			continue
		}
		name := part.GetFragment().GetValue().GetMapping().GetEntries()[0].GetValue().GetText()
		for _, object := range readObjects {
			if object.name == name {
				part.Placement = object.placement
			}
		}
	}
}
