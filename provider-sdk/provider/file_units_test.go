package provider_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// fileDescription is commonDescription with a migration format of its own,
// fixture.json, and render.file-units on the provider and its engine.
func fileDescription() *protocol.Description {
	d := commonDescription()
	features := []string{provider.ExecuteFeature, provider.TransactionsFeature, provider.HistoryFeature, provider.MigrationSplitFeature,
		provider.MigrationFormatFeature, provider.RenderFileUnitsFeature}
	d.Features = append(d.Features, features...)
	d.Engines[0].Features = append(d.Engines[0].Features, features[1:]...)
	d.Engines[0].MigrationFormats = []*protocol.MigrationFormat{{Extension: "fixture.json"}}
	return d
}

// fileRows is dataDescription with render.file-units negotiated for the
// provider and its engine, so a row write in the FILE form is refused for
// the form itself rather than for a feature the description lacks.
func fileRows() *protocol.Description {
	d := dataDescription()
	engineFeatures := []string{provider.TransactionsFeature, provider.HistoryFeature, provider.MigrationSplitFeature, provider.MigrationFormatFeature,
		provider.RenderFileUnitsFeature}
	d.Features = append(d.Features, provider.RenderFeature, provider.ExecuteFeature)
	d.Features = append(d.Features, engineFeatures...)
	d.Engines[0].Features = append(d.Engines[0].Features, engineFeatures...)
	d.Engines[0].MigrationFormats = []*protocol.MigrationFormat{{Extension: "fixture.json"}}
	return d
}

// fileRender is commonRender in the FILE form. Its last unit is native, which
// the TEXT form refuses and a migration file of a declared format holds.
func fileRender() (*protocol.RenderRequest, *protocol.RenderResult) {
	_, request, result := commonRender()
	request.Form = protocol.RenderRequest_FILE
	result.Units[len(result.Units)-1].Body = &protocol.Unit_Native{Native: nativeEnvelope("comments")}
	return request, result
}

// fileRefusal refuses the comment change in the FILE form.
func fileRefusal() *protocol.RenderResult {
	return &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: "comment", Reason: protocol.RenderRefusal_NO_FILE_FORM,
		Message: "the comment is bound to the column's identity"}}
}

func TestFileUnits_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(provider.ValidateDescription(fileDescription(), nil), qt.IsNil)
	c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.RenderFileUnitsFeature)

	request, result := fileRender()
	before := proto.CloneOf(request)
	c.Assert(provider.ValidateRenderedBatch(fileDescription(), request, result), qt.IsNil)
	c.Assert(provider.ValidateRenderedBatch(fileDescription(), request, fileRefusal()), qt.IsNil)
	c.Assert(proto.Equal(before, request), qt.IsTrue)
}

func TestFileUnitsDescription_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		want   string
		mutate func(*protocol.Description)
	}{
		{"a provider without rendering", "render.file-units requires schema.render", func(d *protocol.Description) {
			d.Features = withoutFeature(d.Features, provider.RenderFeature)
		}},
		{"a provider without migration formats", "render.file-units requires units.migration-format", func(d *protocol.Description) {
			d.Features = withoutFeature(d.Features, provider.MigrationFormatFeature)
			d.Engines[0].Features = withoutFeature(d.Engines[0].Features, provider.MigrationFormatFeature)
			d.Engines[0].MigrationFormats = nil
		}},
		{"an engine without the provider's feature", "an engine's render.file-units needs the provider's and the engine's units.migration-format",
			func(d *protocol.Description) {
				d.Features = withoutFeature(d.Features, provider.RenderFileUnitsFeature)
			}},
		{"an engine without migration formats", "an engine's render.file-units needs the provider's and the engine's units.migration-format",
			func(d *protocol.Description) {
				d.Engines[0].Features = withoutFeature(d.Engines[0].Features, provider.MigrationFormatFeature)
				d.Engines[0].MigrationFormats = nil
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d := fileDescription()
			test.mutate(d)

			err := provider.ValidateDescription(d, nil)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+regexp.QuoteMeta(test.want))
		})
	}
}

// A host that lists every two-way feature receives the feature on the
// provider and its engine.
func TestFileUnitsNegotiation_HappyPath(t *testing.T) {
	c := qt.New(t)

	negotiated := provider.NegotiatedDescription(fileDescription(), provider.TwoWayFeatures())

	c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	c.Assert(negotiated.Features, qt.Contains, provider.RenderFileUnitsFeature)
	c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.RenderFileUnitsFeature)
}

// A host receives the feature only with the migration formats its units are
// written in: a host that lists it without units.migration-format or
// units.migration-split receives a description without it, which still
// validates.
func TestFileUnitsNegotiation_Removed(t *testing.T) {
	for _, test := range []struct {
		name string
		host []string
	}{
		{"a host that does not list the feature", withoutFeature(provider.TwoWayFeatures(), provider.RenderFileUnitsFeature)},
		{"a host without migration formats", withoutFeature(provider.TwoWayFeatures(), provider.MigrationFormatFeature)},
		{"a host without migration splits", withoutFeature(provider.TwoWayFeatures(), provider.MigrationSplitFeature)},
		{"a host that lists no two-way feature", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			negotiated := provider.NegotiatedDescription(fileDescription(), test.host)

			c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
			c.Assert(negotiated.Features, qt.Not(qt.Contains), provider.RenderFileUnitsFeature)
			c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.RenderFileUnitsFeature)
		})
	}
}

func TestFileUnitsRequest_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name        string
		description *protocol.Description
	}{
		{"a provider that does not list the feature", func() *protocol.Description {
			d := fileDescription()
			d.Features = withoutFeature(d.Features, provider.RenderFileUnitsFeature)
			d.Engines[0].Features = withoutFeature(d.Engines[0].Features, provider.RenderFileUnitsFeature)
			return d
		}()},
		{"an engine that does not list the feature", func() *protocol.Description {
			d := fileDescription()
			d.Engines[0].Features = withoutFeature(d.Engines[0].Features, provider.RenderFileUnitsFeature)
			return d
		}()},
		{"a host that did not list the feature", provider.NegotiatedDescription(fileDescription(),
			withoutFeature(provider.TwoWayFeatures(), provider.RenderFileUnitsFeature))},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request, _ := fileRender()

			err := provider.ValidateRenderRequest(test.description, request)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, `.*render\.file-units was not negotiated`)
		})
	}
}

// A row write has no FILE form, even where the engine renders FILE units.
func TestFileUnitsRowWrites_FailurePath(t *testing.T) {
	c := qt.New(t)
	c.Assert(provider.ValidateDescription(fileRows(), nil), qt.IsNil)
	request, _ := rowWritesExchange()
	request.Form = protocol.RenderRequest_FILE

	err := provider.ValidateRenderRowWritesRequest(fileRows(), request)

	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*a row write has no FILE form`)
}

func TestFileUnitsResult_FailurePath(t *testing.T) {
	refusalNeeds := "a file refusal needs a change of the request, NO_FILE_FORM and one line of text"
	for _, test := range []struct {
		name   string
		form   protocol.RenderRequest_Form
		want   string
		mutate func(*protocol.RenderResult) *protocol.RenderResult
	}{
		{"a refusal in the ANY form", protocol.RenderRequest_ANY, "incomplete render", func(*protocol.RenderResult) *protocol.RenderResult { return fileRefusal() }},
		{"a FILE refusal in the TEXT form", protocol.RenderRequest_TEXT, "a text refusal needs a change of the request, NO_TEXT_FORM and one line of text",
			func(*protocol.RenderResult) *protocol.RenderResult { return fileRefusal() }},
		{"a TEXT refusal in the FILE form", protocol.RenderRequest_FILE, refusalNeeds, func(*protocol.RenderResult) *protocol.RenderResult {
			refused := fileRefusal()
			refused.Refusal.Reason = protocol.RenderRefusal_NO_TEXT_FORM
			return refused
		}},
		{"a refusal beside units", protocol.RenderRequest_FILE, "a refused render exposes units", func(r *protocol.RenderResult) *protocol.RenderResult {
			r.Complete, r.Refusal = false, fileRefusal().Refusal
			return r
		}},
		{"a complete refusal", protocol.RenderRequest_FILE, "a refused render exposes units", func(*protocol.RenderResult) *protocol.RenderResult {
			refused := fileRefusal()
			refused.Complete = true
			return refused
		}},
		{"a refusal of a change the request lacks", protocol.RenderRequest_FILE, refusalNeeds, func(*protocol.RenderResult) *protocol.RenderResult {
			refused := fileRefusal()
			refused.Refusal.ChangeId = "other"
			return refused
		}},
		{"a refusal without a message", protocol.RenderRequest_FILE, refusalNeeds, func(*protocol.RenderResult) *protocol.RenderResult {
			refused := fileRefusal()
			refused.Refusal.Message = ""
			return refused
		}},
		{"a refusal of two lines", protocol.RenderRequest_FILE, refusalNeeds, func(*protocol.RenderResult) *protocol.RenderResult {
			refused := fileRefusal()
			refused.Refusal.Message = "bound\nto an identity"
			return refused
		}},
		{"a refusal beside complete units", protocol.RenderRequest_ANY, "a schema render refuses only in the TEXT and FILE forms",
			func(r *protocol.RenderResult) *protocol.RenderResult {
				r.Refusal = fileRefusal().Refusal
				return r
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			d := fileDescription()
			d.Features = append(d.Features, provider.TextUnitsFeature)
			d.Engines[0].Features = append(d.Engines[0].Features, provider.TextUnitsFeature)
			_, request, result := commonRender()
			request.Form = test.form

			err := provider.ValidateRenderedBatch(d, request, test.mutate(result))

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+regexp.QuoteMeta(test.want))
		})
	}
}
