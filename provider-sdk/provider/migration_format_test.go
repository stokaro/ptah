package provider_test

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

const formatBody = `{"units":[{"insert":"users"},{"create":"orders"}]}`

// formatDescription is splitDescription with the format fixture.json declared
// on its engine.
func formatDescription() *protocol.Description {
	d := splitDescription()
	d.Features = append(d.Features, provider.MigrationFormatFeature)
	d.Engines[0].Features = append(d.Engines[0].Features, provider.MigrationFormatFeature)
	d.Engines[0].MigrationFormats = []*protocol.MigrationFormat{{Extension: "fixture.json"}}
	return d
}

// nativeEnvelope is an operation of the fixture engine on one collection.
func nativeEnvelope(collection string) *protocol.Envelope {
	return &protocol.Envelope{ProviderId: "example.org/fixture", Kind: "example.org/fixture/collection", SchemaVersion: 1, Encoding: "json",
		Payload: []byte(`{"create":"` + collection + `"}`)}
}

// formatSplit splits formatBody into a SQL unit and a native unit.
func formatSplit() (*protocol.Description, *protocol.SplitMigrationRequest, *protocol.MigrationSplit) {
	d := formatDescription()
	request := &protocol.SplitMigrationRequest{Engine: "fixture", Body: formatBody, Format: "fixture.json"}
	result := &protocol.MigrationSplit{Units: []*protocol.MigrationUnit{
		{Sql: "INSERT INTO users VALUES (1)", Source: `{"insert":"users"}`, Placement: protocol.MigrationUnit_WITH_CHECKPOINT},
		{Native: nativeEnvelope("orders"), Source: `{"create":"orders"}`, Placement: protocol.MigrationUnit_OUTSIDE},
	}}
	return d, request, result
}

// formatEncoding encodes the units formatSplit returns.
func formatEncoding() (*protocol.Description, *protocol.EncodeMigrationRequest, *protocol.EncodedMigration) {
	d := formatDescription()
	request := &protocol.EncodeMigrationRequest{Engine: "fixture", Format: "fixture.json", Direction: protocol.EncodeMigrationRequest_UP, Description: "create_orders",
		Units: []*protocol.Unit{
			{ChangeId: "users", Body: &protocol.Unit_Sql{Sql: "INSERT INTO users VALUES (1)"}},
			{ChangeId: "orders", Body: &protocol.Unit_Native{Native: nativeEnvelope("orders")}},
		}}
	return d, request, &protocol.EncodedMigration{Body: formatBody}
}

func TestMigrationFormatDescription_HappyPath(t *testing.T) {
	for _, extension := range []string{"fixture.json", "json", "mongodb.v2.json", "x1", "hcl.json"} {
		t.Run(extension, func(t *testing.T) {
			c := qt.New(t)
			d := formatDescription()
			d.Engines[0].MigrationFormats = []*protocol.MigrationFormat{{Extension: extension}, {Extension: "bson"}}

			c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
		})
	}
}

func TestMigrationFormatDescription_FailurePath(t *testing.T) {
	invalid := "an extension is lower-case letters and digits in dotted segments, names no direction, ends in none of sql, yaml, yml and hcl, and is declared once"
	for _, test := range []struct {
		name   string
		want   string
		mutate func(*protocol.Description)
	}{
		{"the SQL form's extension", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "sql" }},
		{"an extension that ends in the SQL form's", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "fixture.sql" }},
		{"an extension that ends in yaml", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "fixture.yaml" }},
		{"the yml extension", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "yml" }},
		{"an extension that ends in hcl", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "test.hcl" }},
		{"an upper-case letter", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "fixture.JSON" }},
		{"an empty segment", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "fixture..json" }},
		{"a leading dot", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = ".json" }},
		{"a hyphen", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "fixture-v2.json" }},
		{"a segment that names a direction", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "down.json" }},
		{"an empty extension", invalid, func(d *protocol.Description) { d.Engines[0].MigrationFormats[0].Extension = "" }},
		{"an extension declared twice", invalid, func(d *protocol.Description) {
			d.Engines[0].MigrationFormats = append(d.Engines[0].MigrationFormats, &protocol.MigrationFormat{Extension: "fixture.json"})
		}},
		{"the feature without a format", "an engine declares formats exactly when it lists units.migration-format", func(d *protocol.Description) {
			d.Engines[0].MigrationFormats = nil
		}},
		{"a format without the feature", "an engine declares formats exactly when it lists units.migration-format", func(d *protocol.Description) {
			d.Engines[0].Features = slices.DeleteFunc(d.Engines[0].Features, func(f string) bool { return f == provider.MigrationFormatFeature })
		}},
		{"the engine's feature without its splits", "an engine's formats need the provider's units.migration-format and the engine's units.migration-split", func(d *protocol.Description) {
			d.Engines[0].Features = slices.DeleteFunc(d.Engines[0].Features, func(f string) bool { return f == provider.MigrationSplitFeature })
		}},
		{"the engine's feature without the provider's", "an engine's formats need the provider's units.migration-format and the engine's units.migration-split", func(d *protocol.Description) {
			d.Features = slices.DeleteFunc(d.Features, func(f string) bool { return f == provider.MigrationFormatFeature })
		}},
		{"the provider's feature without its splits", "units.migration-format requires units.migration-split", func(d *protocol.Description) {
			*d = *description()
			d.Features = append(d.Features, provider.MigrationFormatFeature)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d := formatDescription()
			test.mutate(d)

			err := provider.ValidateDescription(d, nil)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+regexp.QuoteMeta(test.want))
		})
	}
}

// A host that lists the feature without units.migration-split, or does not
// list it, receives no format and no feature, and a description the SDK
// accepts.
func TestMigrationFormatsAreTwoWay(t *testing.T) {
	both := []string{provider.MigrationSplitFeature, provider.MigrationFormatFeature}
	for _, test := range []struct {
		name     string
		host     []string
		formats  int
		features bool
	}{
		{"a host that lists both", both, 1, true},
		{"a host that lists the format alone", both[1:], 0, false},
		{"a host that lists the split alone", both[:1], 0, false},
		{"a host that lists neither", nil, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d := formatDescription()

			negotiated := provider.NegotiatedDescription(d, test.host)

			c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
			c.Assert(negotiated.Engines[0].MigrationFormats, qt.HasLen, test.formats)
			c.Assert(slices.Contains(negotiated.Features, provider.MigrationFormatFeature), qt.Equals, test.features)
			c.Assert(slices.Contains(negotiated.Engines[0].Features, provider.MigrationFormatFeature), qt.Equals, test.features)
			c.Assert(d.Engines[0].MigrationFormats, qt.HasLen, 1)
		})
	}
	c := qt.New(t)
	c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.MigrationFormatFeature)
}

func TestMigrationFormatSplit_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.MigrationSplit)
	}{
		{"a SQL unit and a native unit", func(*protocol.MigrationSplit) {}},
		{"a body with no unit", func(r *protocol.MigrationSplit) { r.Units = nil }},
		{"a refusal", func(r *protocol.MigrationSplit) {
			*r = protocol.MigrationSplit{Refusal: &protocol.SplitRefusal{Start: 1, End: 9, Reason: "the unit names no collection"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := formatSplit()
			test.mutate(result)

			c.Assert(provider.ValidateDescription(d, nil), qt.IsNil)
			c.Assert(provider.ValidateSplitMigrationRequest(d, request), qt.IsNil)
			c.Assert(provider.ValidateMigrationSplit(d, request, result), qt.IsNil)
		})
	}
}

// Each row starts from a valid request of the format and changes one thing.
func TestMigrationFormatSplitRequest_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.Description, *protocol.SplitMigrationRequest) *protocol.Description
		want   string
	}{
		{"a format the engine does not declare", func(d *protocol.Description, r *protocol.SplitMigrationRequest) *protocol.Description {
			r.Format = "fixture.bson"
			return d
		}, "the engine declares no such format"},
		{"the SQL form's extension", func(d *protocol.Description, r *protocol.SplitMigrationRequest) *protocol.Description {
			r.Format = "sql"
			return d
		}, "the engine declares no such format"},
		{"a host that did not list the feature", func(d *protocol.Description, _ *protocol.SplitMigrationRequest) *protocol.Description {
			return provider.NegotiatedDescription(d, []string{provider.MigrationSplitFeature})
		}, "the engine declares no such format"},
		{"a check assertion", func(d *protocol.Description, r *protocol.SplitMigrationRequest) *protocol.Description {
			r.Assertions = []string{"SELECT 1"}
			return d
		}, "a body of a declared format carries no check assertion"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := formatSplit()
			d = test.mutate(d, request)
			err := provider.ValidateSplitMigrationRequest(d, request)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
			err = provider.ValidateMigrationSplit(d, request, result)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
		})
	}
}

// Each row starts from a valid reply of the format and changes one thing.
func TestMigrationFormatSplit_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.SplitMigrationRequest, *protocol.MigrationSplit)
		want   string
	}{
		{"a unit with both bodies", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) { r.Units[1].Sql = "SELECT 1" },
			"a unit carries text or a native body, not both"},
		{"a unit with neither body", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) { r.Units[1].Native = nil },
			"a unit carries no text to execute"},
		{"a native unit in the SQL form", func(q *protocol.SplitMigrationRequest, _ *protocol.MigrationSplit) { q.Format = "" },
			"a unit of the SQL form carries no native body"},
		{"a native unit without a kind", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) { r.Units[1].Native.Kind = "" },
			"invalid native unit envelope"},
		{"a native unit without a schema version", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) {
			r.Units[1].Native.SchemaVersion = 0
		},
			"invalid native unit envelope"},
		{"a native unit with a context the host did not negotiate", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) {
			r.Units[1].Native.Context = &protocol.DatabaseContext{Database: "app", SourceDatabase: "app"}
			r.Units[1].Native.Owner = &protocol.Reference{Engine: "fixture", Kind: "collection", Name: "orders"}
		}, "native unit context was not negotiated for its engine"},
		{"a native unit without source", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) { r.Units[1].Source = "" },
			"a unit carries no source"},
		{"a native unit without placement", func(_ *protocol.SplitMigrationRequest, r *protocol.MigrationSplit) {
			r.Units[1].Placement = protocol.MigrationUnit_PLACEMENT_UNSPECIFIED
		}, "a unit needs a known placement"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := formatSplit()
			test.mutate(request, result)

			err := provider.ValidateMigrationSplit(d, request, result)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
		})
	}
}

func TestEncodedMigration_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.EncodeMigrationRequest, *protocol.EncodedMigration)
	}{
		{"units up", func(*protocol.EncodeMigrationRequest, *protocol.EncodedMigration) {}},
		{"no unit down, without a description", func(q *protocol.EncodeMigrationRequest, r *protocol.EncodedMigration) {
			q.Direction, q.Description, q.Units = protocol.EncodeMigrationRequest_DOWN, "", nil
			r.Body = `{"units":[]}`
		}},
		{"a refusal of a unit", func(_ *protocol.EncodeMigrationRequest, r *protocol.EncodedMigration) {
			*r = protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: "users", Reason: "the format holds no SQL"}}
		}},
		{"a refusal of the request", func(_ *protocol.EncodeMigrationRequest, r *protocol.EncodedMigration) {
			*r = protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{Reason: "the format holds no SQL"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := formatEncoding()
			test.mutate(request, result)
			before := proto.CloneOf(request)

			c.Assert(provider.ValidateEncodeMigrationRequest(d, request), qt.IsNil)
			c.Assert(provider.ValidateEncodedMigration(d, request, result), qt.IsNil)
			c.Assert(proto.Equal(before, request), qt.IsTrue)
		})
	}
}

// Each row starts from a valid request and changes one thing, which the
// request validator and the reply validator both refuse.
func TestEncodeMigrationRequest_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.Description, *protocol.EncodeMigrationRequest) *protocol.Description
		want   string
	}{
		{"no engine", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Engine = ""
			return d
		}, "the request names no engine"},
		{"a host that did not list the feature", func(d *protocol.Description, _ *protocol.EncodeMigrationRequest) *protocol.Description {
			return provider.NegotiatedDescription(d, []string{provider.MigrationSplitFeature})
		}, "the feature was not negotiated"},
		{"an engine the provider does not own", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Engine = "other"
			return d
		}, "value engine is not owned by this provider"},
		{"a format the engine does not declare", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Format = "fixture.bson"
			return d
		}, "the engine declares no such format"},
		{"the SQL form", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Format = ""
			return d
		}, "the engine declares no such format"},
		{"no direction", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Direction = protocol.EncodeMigrationRequest_DIRECTION_UNSPECIFIED
			return d
		}, "the request needs a known direction"},
		{"an unknown direction", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Direction = 7
			return d
		}, "the request needs a known direction"},
		{"a description on two lines", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Description = "create\norders"
			return d
		}, "a description is one line"},
		{"a unit without a change ID", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Units[0].ChangeId = ""
			return d
		}, "unit identity is missing"},
		{"an invalid native unit", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Units[1].GetNative().Encoding = ""
			return d
		}, "invalid native unit envelope"},
		{"two units of one change ID", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			r.Units[1].ChangeId = r.Units[0].ChangeId
			return d
		}, "two units have one change ID"},
		{"a native context the host did not negotiate", func(d *protocol.Description, r *protocol.EncodeMigrationRequest) *protocol.Description {
			native := r.Units[1].GetNative()
			native.Context = &protocol.DatabaseContext{Database: "app", SourceDatabase: "app"}
			native.Owner = &protocol.Reference{Engine: "fixture", Kind: "collection", Name: "orders"}
			return d
		}, "native unit context was not negotiated for its engine"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, result := formatEncoding()
			d = test.mutate(d, request)
			err := provider.ValidateEncodeMigrationRequest(d, request)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
			err = provider.ValidateEncodedMigration(d, request, result)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
		})
	}
}

// Each row starts from a valid reply and changes it.
func TestEncodedMigration_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		result *protocol.EncodedMigration
		want   string
	}{
		{"no reply", nil, "the reply is missing"},
		{"no body and no refusal", &protocol.EncodedMigration{}, "an encoded migration is a body of UTF-8 text"},
		{"a body that is not UTF-8", &protocol.EncodedMigration{Body: "\xff\xfe"}, "an encoded migration is a body of UTF-8 text"},
		{"a body beside a refusal", &protocol.EncodedMigration{Body: formatBody, Refusal: &protocol.MigrationEncodeRefusal{Reason: "no"}}, "a refused migration has no body"},
		{"a refusal of a unit the request does not hold", &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: "missing", Reason: "no"}},
			"a refusal names a unit the request does not hold"},
		{"a refusal without a reason", &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{}}, "a refusal needs its reason on one line"},
		{"a refusal on two lines", &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{Reason: "the format\nholds no SQL"}},
			"a refusal needs its reason on one line"},
		{"a refusal longer than a diagnostic", &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{Reason: strings.Repeat("x", 513)}},
			"a refusal needs its reason on one line"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d, request, _ := formatEncoding()

			err := provider.ValidateEncodedMigration(d, request, test.result)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
		})
	}
}

// The split of an encoded body holds the encoded units in order, whatever
// source and placement the split gives them.
func TestMigrationRoundTrip_HappyPath(t *testing.T) {
	c := qt.New(t)
	_, request, _ := formatEncoding()
	_, _, split := formatSplit()
	split.Units[0].Placement = protocol.MigrationUnit_OUTSIDE

	c.Assert(provider.ValidateMigrationRoundTrip(request, split), qt.IsNil)
	c.Assert(provider.ValidateMigrationRoundTrip(&protocol.EncodeMigrationRequest{}, &protocol.MigrationSplit{}), qt.IsNil)
}

func TestMigrationRoundTrip_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.MigrationSplit)
		want   string
	}{
		{"a refusal", func(r *protocol.MigrationSplit) {
			*r = protocol.MigrationSplit{Refusal: &protocol.SplitRefusal{Reason: "no"}}
		}, "the split refused the body its provider encoded"},
		{"a unit too few", func(r *protocol.MigrationSplit) { r.Units = r.Units[:1] }, "the request encodes 2 units and the split of its body holds 1 unit"},
		{"a unit too many", func(r *protocol.MigrationSplit) { r.Units = append(r.Units, proto.CloneOf(r.Units[0])) },
			"the request encodes 2 units and the split of its body holds 3 units"},
		{"the units in another order", func(r *protocol.MigrationSplit) { r.Units[0], r.Units[1] = r.Units[1], r.Units[0] },
			"unit 1 of the split of an encoded body differs from the unit it encodes"},
		{"another SQL text", func(r *protocol.MigrationSplit) { r.Units[0].Sql = "INSERT INTO users VALUES (2)" },
			"unit 1 of the split of an encoded body differs from the unit it encodes"},
		{"another native payload", func(r *protocol.MigrationSplit) { r.Units[1].Native.Payload = []byte(`{"create":"users"}`) },
			"unit 2 of the split of an encoded body differs from the unit it encodes"},
		{"a native unit split as SQL", func(r *protocol.MigrationSplit) { r.Units[1].Native, r.Units[1].Sql = nil, `{"create":"orders"}` },
			"unit 2 of the split of an encoded body differs from the unit it encodes"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, request, _ := formatEncoding()
			_, _, split := formatSplit()
			test.mutate(split)

			err := provider.ValidateMigrationRoundTrip(request, split)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, errorEndsWith(test.want))
		})
	}
}
