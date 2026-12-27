package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestViewDefinitions_TheCheckOptionIsCompared covers the rule this comparison
// shares with the conversion and the removal carry.
//
// The catalog reports a word -- NONE, LOCAL, CASCADED, or a dialect equivalent
// -- and the model holds two bools, so the two have to be read by one rule or
// they answer differently the first time either learns something. That rule is
// sqlutil.CheckOptionRequestsCheck with sqlutil.CheckOptionIsLocal
// (stokaro/ptah#2315).
//
// The level is compared too. A LOCAL view checks a row against its own
// condition alone, so a declared CASCADED check option is a change from a held
// LOCAL one, and the other way round (stokaro/ptah#5647).
func TestViewDefinitions_TheCheckOptionIsCompared(t *testing.T) {
	tests := []struct {
		name       string
		withCheck  bool
		local      bool
		reported   string
		wantChange string
		why        string
	}{
		{
			name:       "a declared check option the server does not have",
			withCheck:  true,
			reported:   "NONE",
			wantChange: "NONE -> CASCADED",
			why:        "the view asks for WITH CHECK OPTION and does not have it",
		},
		{
			name:       "a check option the server has and the schema drops",
			reported:   "CASCADED",
			wantChange: "CASCADED -> NONE",
			why:        "the clause is on the server and the declaration stopped asking for it",
		},
		{
			name:       "an unknown word the server reports is a check option",
			reported:   "CASCADE",
			wantChange: "CASCADED -> NONE",
			why:        "a dialect equivalent is a clause the view has; reading it as none would hide the change",
		},
		{
			name:       "a held LOCAL check option the schema declares CASCADED",
			withCheck:  true,
			reported:   "LOCAL",
			wantChange: "LOCAL -> CASCADED",
			why:        "the declared view checks the conditions of the views it reads, and the held one does not",
		},
		{
			name:       "a held CASCADED check option the schema declares LOCAL",
			withCheck:  true,
			local:      true,
			reported:   "CASCADED",
			wantChange: "CASCADED -> LOCAL",
			why:        "the held view checks more than the declared one",
		},
		{
			name:       "a declared LOCAL check option the server does not have",
			withCheck:  true,
			local:      true,
			reported:   "NONE",
			wantChange: "NONE -> LOCAL",
			why:        "the view asks for WITH LOCAL CHECK OPTION and does not have it",
		},
		{
			name:     "agreement at the CASCADED level reports nothing",
			reported: "CASCADED", withCheck: true,
			why: "the control: a row that cannot fail proves the rows above are not always-true",
		},
		{
			name:     "agreement at the LOCAL level reports nothing, in any case",
			reported: "local", withCheck: true, local: true,
			why: "the control for the level rows",
		},
		{
			name:     "LOCAL without a check option is no check option",
			reported: "NONE", local: true,
			why: "LOCAL narrows a check option and declares none of its own",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			viewDiff := compare.ViewDefinitionsWithDialect(
				schemamodel.View{Name: "v", Body: "SELECT 1", WithCheck: test.withCheck, LocalCheck: test.local},
				catalog.View{Name: "v", Body: "SELECT 1", CheckOption: test.reported},
				"postgres",
			)

			c.Assert(viewDiff.Changes["with_check"], qt.Equals, test.wantChange,
				qt.Commentf("%s", test.why))
		})
	}
}

// TestViewDefinitions_ACheckOptionInTheQuery compares a declaration that states
// the clause at the end of its query, as an HCL document may, with a view whose
// option the catalog reports apart from the query.
func TestViewDefinitions_ACheckOptionInTheQuery(t *testing.T) {
	const query = "SELECT id FROM t WHERE id > 0"
	tests := []struct {
		name, body, reported string
		want                 map[string]string
	}{
		{name: "the held level", body: query + " WITH CHECK OPTION", reported: "CASCADED", want: make(map[string]string)},
		{name: "a semicolon behind it", body: query + " WITH CHECK OPTION;\n", reported: "CASCADED", want: make(map[string]string)},
		{name: "another level", body: query + " WITH LOCAL CHECK OPTION", reported: "CASCADED", want: map[string]string{"with_check": "CASCADED -> LOCAL"}},
		{name: "words in a string", body: "SELECT 'with check option' AS s FROM t", reported: "CASCADED",
			want: map[string]string{"body": query + " -> SELECT 'with check option' AS s FROM t", "with_check": "CASCADED -> NONE"}},
	}
	for _, test := range tests {
		for _, dialect := range []string{"oracle", "postgres", "mysql", "sqlserver"} {
			t.Run(test.name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)
				declared := schemamodel.View{Name: "v", Body: test.body}

				diff := compare.ViewDefinitionsWithDialect(declared, catalog.View{Name: "v", Body: query, CheckOption: test.reported}, dialect)

				c.Assert(diff.Changes, qt.DeepEquals, test.want)
				c.Assert(diff.Desired, qt.DeepEquals, declared)
			})
		}
	}
}

// TestViewDefinitions_AnOptionTheAuthorNamed compares views with an option
// whose constraint has a name, which a read of Oracle keeps in the query. A
// declaration without a name matches it, and one with another name does not.
func TestViewDefinitions_AnOptionTheAuthorNamed(t *testing.T) {
	const query = "SELECT id FROM t WHERE id > 0"
	tests := []struct {
		name     string
		declared schemamodel.View
		changed  bool
	}{
		{name: "apart from the query", declared: schemamodel.View{Name: "v", Body: query, WithCheck: true}},
		{name: "in the query", declared: schemamodel.View{Name: "v", Body: query + " WITH CHECK OPTION"}},
		{name: "the same name", declared: schemamodel.View{Name: "v", Body: query + " WITH CHECK OPTION CONSTRAINT V_CK"}},
		{name: "another name", declared: schemamodel.View{Name: "v", Body: query + " WITH CHECK OPTION CONSTRAINT V_CK2"}, changed: true},
		{name: "another query", declared: schemamodel.View{Name: "v", Body: "SELECT a FROM t", WithCheck: true}, changed: true},
		{name: "no option", declared: schemamodel.View{Name: "v", Body: query}, changed: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := catalog.View{Name: "v", Body: query + " WITH CHECK OPTION CONSTRAINT V_CK"}

			diff := compare.ViewDefinitionsWithDialect(test.declared, held, "oracle")

			c.Assert(len(diff.Changes) > 0, qt.Equals, test.changed, qt.Commentf("%v", diff.Changes))
			c.Assert(diff.PreviousBody, qt.Equals, held.Body)
		})
	}
}
