package schemaserve

// White-box testing required: the page reaches an undecided object only when
// the database it compares against refuses a catalog read, which the e2e suite
// measures for the verbs that report one. observationOf grades the comparison
// and render draws it, so what the page says about a comparison is pinned here.

import (
	"html"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/internal/cli/internal/schemaops"
	"ptah.run/internal/schemascope"
	"ptah.run/migration/schemadiff"
)

// TestRender_NamesWhatTheComparisonCouldNotCheck holds the page to the rule the
// failure banner keeps: a view that could not look does not say the database
// matches. A withheld role is counted as a finding and listed with the reason
// the read gave (stokaro/ptah#3844).
func TestRender_NamesWhatTheComparisonCouldNotCheck(t *testing.T) {
	c := qt.New(t)
	withheld := coverage.Refused(coverage.Role)
	withheld.Name = "reporter"
	result := &schemaops.CompareResult{Diff: &difftypes.SchemaDiff{}, Undecided: schemadiff.Diagnostics{Common: []coverage.Object{withheld}}}
	s := &server{opts: Options{DatabaseURL: "mysql://app@db/app", Now: time.Now}}

	page := s.render(observationOf(result, time.Unix(0, 0)))

	c.Assert(page, qt.Not(qt.Contains), "The database matches the declared schema.")
	c.Assert(page, qt.Contains, `<td class="name">undecided</td><td>1</td>`)
	c.Assert(page, qt.Contains, `<h3>Undecided</h3>`)
	c.Assert(page, qt.Contains, `<td>role</td><td class="name">reporter</td>`+
		`<td>the database does not describe role objects because the read was refused`+
		` the catalog that would have listed them</td>`)
}

// TestRender_NamesWhatTheComparisonDidNotCover keeps the page from saying the
// database matches over an object nothing compares, which is not a finding.
func TestRender_NamesWhatTheComparisonDidNotCover(t *testing.T) {
	c := qt.New(t)
	result := &schemaops.CompareResult{Diff: &difftypes.SchemaDiff{}, Database: &catalog.Database{
		UnmodeledObjects: []catalog.UnmodeledObject{{Kind: "event", Name: "e_tick", Reason: "nothing compares it"}},
	}}
	s := &server{opts: Options{DatabaseURL: "mysql://app@db/app", Now: time.Now}}

	page := s.render(observationOf(result, time.Unix(0, 0)))

	c.Assert(page, qt.Not(qt.Contains), "The database matches the declared schema.")
	c.Assert(page, qt.Contains, "No difference found, but 1 event was not compared.")
	c.Assert(page, qt.Contains, `<h3>Not compared</h3>`)
	c.Assert(page, qt.Contains, `<td class="name">event &#34;e_tick&#34;</td><td>nothing compares it</td>`)
}

// A schema the desired schema does not mention is named with the sentence
// schema drift prints, so its removed tables do not read as a real removal.
func TestRender_NamesASchemaNobodyDescribed(t *testing.T) {
	c := qt.New(t)
	audit := schemascope.Undescribed{Schema: "audit", Tables: 1}
	result := &schemaops.CompareResult{Diff: &difftypes.SchemaDiff{}, Undescribed: []schemascope.Undescribed{audit}}
	s := &server{opts: Options{DatabaseURL: "postgres://app@db/app", Now: time.Now}}

	page := s.render(observationOf(result, time.Unix(0, 0)))

	c.Assert(page, qt.Contains, `<h3>Not in the desired schema</h3>`)
	c.Assert(html.UnescapeString(page), qt.Contains, audit.Warning()+".</div>")
}

// TestRender_SaysTheDatabaseMatchesWhenNothingWasWithheld is the control.
func TestRender_SaysTheDatabaseMatchesWhenNothingWasWithheld(t *testing.T) {
	c := qt.New(t)
	s := &server{opts: Options{DatabaseURL: "mysql://app@db/app", Now: time.Now}}

	page := s.render(observationOf(&schemaops.CompareResult{Diff: &difftypes.SchemaDiff{}}, time.Unix(0, 0)))

	c.Assert(page, qt.Contains, "The database matches the declared schema.")
	c.Assert(page, qt.Not(qt.Contains), "<h3>Undecided</h3>")
	c.Assert(page, qt.Not(qt.Contains), "<h3>Not compared</h3>")
	c.Assert(page, qt.Not(qt.Contains), "<h3>Not in the desired schema</h3>")
}
