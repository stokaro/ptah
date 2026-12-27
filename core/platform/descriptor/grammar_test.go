package descriptor_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

// TestNewRegistry_Grammar_HappyPath pins that a grammar using every field,
// with every value each enumerated field may take, is accepted as given.
func TestNewRegistry_Grammar_HappyPath(t *testing.T) {
	c := qt.New(t)
	described := head("alpha")
	described.Grammar = descriptor.Grammar{
		Columns: descriptor.ColumnGrammar{
			TimestampLocalTimeZone: true,
			CurrentTimeKeywords:    true,
			NiladicFunctions:       []string{"SYSDATE", "USER"},
			BareWordRefusal:        "alpha refuses a bare word",
			EmptyCallFunctions:     []string{"SYSDATE"},
			EmptyCallRefusal:       "alpha refuses SYSDATE()",
			SequencePseudocolumns:  []string{"NEXTVAL"},
			NextValueClause:        "NEXT VALUE FOR",
			DefaultOperatorRefusal: "alpha takes an expression default only in parentheses",
			DefaultPredicates: descriptor.DefaultPredicates{
				Refusal:      "alpha reads no predicate in a default",
				DistinctFrom: true,
			},
			DefaultPipesRefusal: "alpha reads || by the session's SQL mode",
			SecondCheckRefusal:  "alpha takes one CHECK on a column",
			ReferencesRefusal:   "what alpha builds depends on its release",
			Constraint: descriptor.ColumnConstraint{
				Define: descriptor.ConstraintKindReferences,
				Modify: descriptor.ConstraintKindCheck,
			},
			ModifyRefusesReferences: true,
			TypeArgumentsAreTypes:   true,
			CaseDefaults:            true,
			IntervalDefaults:        true,
			WordCasts:               true,
			UnreadClauses:           []string{"SETTINGS", "STATISTICS"},
		},
		Constraints: descriptor.ConstraintGrammar{
			Enforcement: descriptor.Enforcement{Checks: true, ForeignKeys: true, Once: true},
			NotValid:    true,
			Match:       descriptor.Match{Clause: true, Partial: true},
			Deferral: descriptor.Deferral{
				KeyRefusal:           "alpha takes one only after a foreign key",
				LoneInitiallyRefusal: "alpha takes it only after DEFERRABLE",
			},
			SymbolOptional: true,
		},
		Keys: descriptor.KeyGrammar{
			IndexKeywords:            descriptor.IndexKeywordValues(),
			IndexKeywordsNeedColumns: true,
			Options:                  true,
			Visibility: descriptor.KeyVisibility{
				Refused: descriptor.KeyVisibilityClauses(),
				Refusal: "alpha has no visibility",
			},
			BareUniqueName:              true,
			ForeignKeyIndexName:         true,
			ForeignKeyIndexNameNamesKey: true,
			FunctionalParts:             true,
			RefusesNullsDistinct:        true,
		},
		Indexes: descriptor.IndexGrammar{
			TrailingVisibility: true,
			Alter:              descriptor.AlterIndexVisibility,
			DropNamesTable:     true,
			Storing:            true,
			Nonclustered:       true,
			KeyClauses:         true,
			KeySharding:        true,
		},
		AlterTable: descriptor.AlterTableGrammar{
			AddIndex:              true,
			RenameIndex:           true,
			Modify:                descriptor.ModifyOther,
			AlterColumnDefinition: true,
			ChecksCapabilities:    true,
			ColumnGuards:          true,
		},
		Statements: descriptor.StatementGrammar{
			UseSelectsDatabase: true,
			Extensions:         true,
			UserTypes:          true,
			GrantTargetLists:   true,
			RoleIfNotExists:    true,
		},
		Forms: descriptor.StatementForms{
			Drops:            []descriptor.Drop{{Kind: descriptor.DropKindView, IfExists: true, List: true, Behavior: true, Sync: true}},
			Operations:       []string{"TRUNCATE [TABLE] <names>"},
			UnreadStatements: []string{"REPLACE"},
			RenameTable:      true,
			PluralTables:     true,
			Carriers:         descriptor.Carriers(),
			OwnerTo:          []string{descriptor.OwnerKindSchema, descriptor.OwnerKindView},
			ManagedOwners:    []string{descriptor.OwnerKindView},
		},
		Routines: descriptor.RoutineGrammar{
			Body:                   descriptor.RoutineQuotedBody,
			TriggerConditions:      true,
			TriggerStatementBody:   true,
			TriggerNameSchema:      true,
			DefaultDoBlockLanguage: "plalpha",
		},
	}

	registry, err := descriptor.NewRegistry(described)

	c.Assert(err, qt.IsNil)
	got, found := registry.Lookup("alpha")
	c.Assert(found, qt.IsTrue)
	c.Assert(got.Grammar, qt.DeepEquals, described.Grammar)
}

// TestNewRegistry_BareWordExpressions_HappyPath pins the other rules for a
// bare word and a quoted name, which the grammar of the first test cannot
// state beside a refusal.
func TestNewRegistry_BareWordExpressions_HappyPath(t *testing.T) {
	c := qt.New(t)
	described := head("alpha")
	described.Grammar.Columns.BareWordExpressions = true
	strings := head("beta")
	strings.Grammar.Columns.QuotedNameStrings = true

	registry, err := descriptor.NewRegistry(described, strings)

	c.Assert(err, qt.IsNil)
	got, found := registry.Lookup("alpha")
	c.Assert(found, qt.IsTrue)
	c.Assert(got.Grammar.Columns.BareWordExpressions, qt.IsTrue)
	beta, found := registry.Lookup("beta")
	c.Assert(found, qt.IsTrue)
	c.Assert(beta.Grammar.Columns.QuotedNameStrings, qt.IsTrue)
}

// TestNewRegistry_TriggerGrammar_HappyPath pins that every trigger grammar is
// accepted, beside each routine grammar. A trigger grammar is stated apart
// from the WHEN and one-statement body that refine the shared order, which
// TestNewRegistry_Grammar_HappyPath states.
func TestNewRegistry_TriggerGrammar_HappyPath(t *testing.T) {
	for _, trigger := range descriptor.TriggerGrammars() {
		for _, body := range append(descriptor.RoutineGrammars(), "") {
			t.Run(fmt.Sprintf("%s with routine grammar %q", trigger, body), func(t *testing.T) {
				c := qt.New(t)
				described := head("alpha")
				described.Grammar.Routines = descriptor.RoutineGrammar{Body: body, Trigger: trigger}

				registry, err := descriptor.NewRegistry(described)

				c.Assert(err, qt.IsNil)
				got, found := registry.Lookup("alpha")
				c.Assert(found, qt.IsTrue)
				c.Assert(got.Grammar.Routines, qt.DeepEquals, described.Grammar.Routines)
			})
		}
	}
}

// TestNewRegistry_ExternalRoutineLanguages_HappyPath pins that the
// compound-statement routine grammar names languages other than SQL, which a
// registry keeps as stated.
func TestNewRegistry_ExternalRoutineLanguages_HappyPath(t *testing.T) {
	c := qt.New(t)
	described := head("alpha")
	described.Grammar.Routines = descriptor.RoutineGrammar{
		Body:              descriptor.RoutineCompoundStatement,
		ExternalLanguages: []string{"javascript", "wasm"},
	}

	registry, err := descriptor.NewRegistry(described)

	c.Assert(err, qt.IsNil)
	got, found := registry.Lookup("alpha")
	c.Assert(found, qt.IsTrue)
	c.Assert(got.Grammar.Routines.ExternalLanguages, qt.DeepEquals, []string{"javascript", "wasm"})
}

func TestNewRegistry_Grammar_FailurePath(t *testing.T) {
	with := func(change func(*descriptor.Grammar)) descriptor.Dialect {
		described := head("alpha")
		change(&described.Grammar)
		return described
	}
	tests := []struct {
		name    string
		dialect descriptor.Dialect
		wantErr string
	}{
		{
			name:    "a DROP kind no parser reads",
			dialect: with(func(g *descriptor.Grammar) { g.Forms.Drops = []descriptor.Drop{{Kind: "WIDGET"}} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: DROP kind "WIDGET" is not one of .*`,
		},
		{
			name: "a DROP kind stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Forms.Drops = []descriptor.Drop{{Kind: descriptor.DropKindView}, {Kind: descriptor.DropKindView}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: DROP kind "VIEW" is written twice`,
		},
		{
			name:    "a carrier no reader reads",
			dialect: with(func(g *descriptor.Grammar) { g.Forms.Carriers = []string{"call"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: carrier "call" is not one of .*`,
		},
		{
			name: "a carrier stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Forms.Carriers = []string{descriptor.CarrierCompound, descriptor.CarrierCompound}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: carrier "compound" is written twice`,
		},
		{
			name:    "an OWNER TO kind no parser reads",
			dialect: with(func(g *descriptor.Grammar) { g.Forms.OwnerTo = []string{"COLLATION"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: OWNER TO kind "COLLATION" is not one of .*`,
		},
		{
			name: "an OWNER TO kind stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Forms.OwnerTo = []string{descriptor.OwnerKindSchema, descriptor.OwnerKindSchema}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: OWNER TO kind "SCHEMA" is written twice`,
		},
		{
			name: "a managed owner kind the dialect does not read OWNER TO for",
			dialect: with(func(g *descriptor.Grammar) {
				g.Forms.OwnerTo = []string{descriptor.OwnerKindSchema}
				g.Forms.ManagedOwners = []string{descriptor.OwnerKindView}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: managed owner kind "VIEW" is not one of \["SCHEMA"\]`,
		},
		{
			name: "a managed owner kind stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Forms.OwnerTo = []string{descriptor.OwnerKindView}
				g.Forms.ManagedOwners = []string{descriptor.OwnerKindView, descriptor.OwnerKindView}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: managed owner kind "VIEW" is written twice`,
		},
		{
			name:    "a statement form a parser could not read",
			dialect: with(func(g *descriptor.Grammar) { g.Forms.Operations = []string{"LOCK {A B|A C}"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: statement form "LOCK \{A B\|A C\}": two alternatives open with A`,
		},
		{
			name:    "two forms of one statement",
			dialect: with(func(g *descriptor.Grammar) { g.Forms.Operations = []string{"LOCK <name>", "LOCK TABLE <name>"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: two statement forms open with LOCK`,
		},
		{
			name:    "a niladic function in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.NiladicFunctions = []string{"sysdate"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: niladic function "sysdate" is not one upper-case word`,
		},
		{
			name:    "a niladic function of two words",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.NiladicFunctions = []string{"SYS DATE"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: niladic function "SYS DATE" is not one upper-case word`,
		},
		{
			name:    "a niladic function stated twice",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.NiladicFunctions = []string{"USER", "USER"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: niladic function "USER" is written twice`,
		},
		{
			name:    "a sequence pseudocolumn in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.SequencePseudocolumns = []string{"nextval"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: sequence pseudocolumn "nextval" is not one upper-case word`,
		},
		{
			name:    "a sequence pseudocolumn stated twice",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.SequencePseudocolumns = []string{"NEXTVAL", "NEXTVAL"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: sequence pseudocolumn "NEXTVAL" is written twice`,
		},
		{
			name:    "an unread column clause in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.UnreadClauses = []string{"settings"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: unread column clause "settings" is not one upper-case word`,
		},
		{
			name:    "an unread column clause stated twice",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.UnreadClauses = []string{"SETTINGS", "SETTINGS"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: unread column clause "SETTINGS" is written twice`,
		},
		{
			name:    "a next value clause in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.NextValueClause = "next value for" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: next value clause word "next" is not one upper-case word`,
		},
		{
			name:    "a next value clause with two spaces",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.NextValueClause = "NEXT  VALUE FOR" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: next value clause "NEXT  VALUE FOR" is not words separated by one space`,
		},
		{
			name:    "a computed kind in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.ComputedKinds = []descriptor.ComputedKind{{Keyword: "alias"}} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: computed kind "alias" is not one upper-case word`,
		},
		{
			name: "a computed kind stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.ComputedKinds = []descriptor.ComputedKind{{Keyword: "ALIAS"}, {Keyword: "ALIAS", ExpressionOptional: true}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: computed kind "ALIAS" is written twice`,
		},
		{
			name: "a computed kind without a word",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.ComputedKinds = []descriptor.ComputedKind{{ExpressionOptional: true}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: computed kind "" is not one upper-case word`,
		},
		{
			name:    "a relative time literal in lower case",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.RelativeTimeLiterals = []string{"now"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: relative time literal "now" is not one upper-case word`,
		},
		{
			name:    "a relative time literal stated twice",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.RelativeTimeLiterals = []string{"NOW", "NOW"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: relative time literal "NOW" is written twice`,
		},
		{
			name:    "an empty call refusal without functions",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.EmptyCallRefusal = "alpha refuses SYSDATE()" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: empty call functions and an empty call refusal are set together`,
		},
		{
			name:    "empty call functions without a refusal",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.EmptyCallFunctions = []string{"SYSDATE"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: empty call functions and an empty call refusal are set together`,
		},
		{
			name: "an empty call function in lower case",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.EmptyCallFunctions = []string{"sysdate"}
				g.Columns.EmptyCallRefusal = "alpha refuses sysdate()"
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: empty call function "sysdate" is not one upper-case word`,
		},
		{
			name: "a quoted name string beside a bare word refusal",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.BareWordRefusal = "alpha refuses a bare word"
				g.Columns.QuotedNameStrings = true
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a quoted name is a string only where a bare word is one`,
		},
		{
			name: "a bare word both refused and an expression",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.BareWordRefusal = "alpha refuses a bare word"
				g.Columns.BareWordExpressions = true
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a bare word cannot be both an expression and refused`,
		},
		{
			name:    "an undeclared column constraint kind",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.Constraint.Define = "UNIQUE" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: column constraint kind "UNIQUE" is not one of .*`,
		},
		{
			name: "an undeclared column constraint kind in MODIFY",
			dialect: with(func(g *descriptor.Grammar) {
				g.Columns.Constraint = descriptor.ColumnConstraint{Define: "CHECK", Modify: "NOT NULL"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: column constraint kind "NOT NULL" in MODIFY is not one of .*`,
		},
		{
			name:    "a MODIFY kind without a column constraint kind",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.Constraint.Modify = "CHECK" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a MODIFY column constraint kind needs a column constraint kind`,
		},
		{
			name:    "IS DISTINCT FROM without a predicate refusal",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.DefaultPredicates.DistinctFrom = true }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default predicates that name the forms read need a refusal of the others`,
		},
		{
			name:    "a comparison without a predicate refusal",
			dialect: with(func(g *descriptor.Grammar) { g.Columns.DefaultPredicates.Comparison = true }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default predicates that name the forms read need a refusal of the others`,
		},
		{
			name:    "a MATCH PARTIAL without the clause",
			dialect: with(func(g *descriptor.Grammar) { g.Constraints.Match.Partial = true }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a MATCH type or refusal needs the MATCH clause`,
		},
		{
			name:    "a MATCH refusal without the clause",
			dialect: with(func(g *descriptor.Grammar) { g.Constraints.Match.Refusal = "alpha records NONE" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a MATCH type or refusal needs the MATCH clause`,
		},
		{
			name: "a MATCH PARTIAL both built and refused",
			dialect: with(func(g *descriptor.Grammar) {
				g.Constraints.Match = descriptor.Match{Clause: true, Partial: true, Refusal: "alpha records NONE"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: MATCH PARTIAL cannot be both built and refused`,
		},
		{
			name: "a deferral refusal beside a key refusal",
			dialect: with(func(g *descriptor.Grammar) {
				g.Constraints.Deferral = descriptor.Deferral{Refusal: "alpha has none", KeyRefusal: "alpha takes one after a key"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a deferral refusal leaves .*`,
		},
		{
			name: "a deferral refusal beside a lone INITIALLY refusal",
			dialect: with(func(g *descriptor.Grammar) {
				g.Constraints.Deferral = descriptor.Deferral{Refusal: "alpha has none", LoneInitiallyRefusal: "alpha needs DEFERRABLE"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a deferral refusal leaves .*`,
		},
		{
			name: "a kept CHECK deferral beside a refusal",
			dialect: with(func(g *descriptor.Grammar) {
				g.Constraints.Deferral = descriptor.Deferral{Refusal: "alpha has none", Checks: true}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a deferral clause after a CHECK cannot be both kept and refused`,
		},
		{
			name: "a kept CHECK deferral beside a key refusal",
			dialect: with(func(g *descriptor.Grammar) {
				g.Constraints.Deferral = descriptor.Deferral{KeyRefusal: "alpha takes one after a foreign key", Checks: true}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a deferral clause after a CHECK cannot be both kept and refused`,
		},
		{
			name:    "an undeclared index keyword",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.IndexKeywords = []string{"index"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: index keyword "index" is not one of .*`,
		},
		{
			name:    "an index keyword written twice",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.IndexKeywords = []string{"KEY", "INDEX", "KEY"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: index keyword "KEY" is written twice`,
		},
		{
			name:    "index keywords that need columns without a keyword",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.IndexKeywordsNeedColumns = true }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: index keywords that need columns name no index keyword`,
		},
		{
			name: "an undeclared visibility clause",
			dialect: with(func(g *descriptor.Grammar) {
				g.Keys.Visibility = descriptor.KeyVisibility{Refused: []string{"HIDDEN"}, Refusal: "alpha hides nothing"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: visibility clause "HIDDEN" is not one of .*`,
		},
		{
			name:    "a refused visibility clause without its refusal",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.Visibility.Refused = []string{"INVISIBLE"} }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a refused visibility clause and its refusal are set together`,
		},
		{
			name:    "a visibility refusal without a refused clause",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.Visibility.Refusal = "alpha hides nothing" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a refused visibility clause and its refusal are set together`,
		},
		{
			name:    "a foreign key index name that names the key where no such name is read",
			dialect: with(func(g *descriptor.Grammar) { g.Keys.ForeignKeyIndexNameNamesKey = true }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a foreign key index name that names the key ` +
				`is stated, and no foreign key index name is read`,
		},
		{
			name:    "an undeclared ALTER INDEX grammar",
			dialect: with(func(g *descriptor.Grammar) { g.Indexes.Alter = "set-tablespace" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: ALTER INDEX grammar "set-tablespace" is not one of .*`,
		},
		{
			name:    "an undeclared MODIFY grammar",
			dialect: with(func(g *descriptor.Grammar) { g.AlterTable.Modify = "replace" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: MODIFY grammar "replace" is not one of .*`,
		},
		{
			name:    "an undeclared routine body grammar",
			dialect: with(func(g *descriptor.Grammar) { g.Routines.Body = "plpgsql" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: routine body grammar "plpgsql" is not one of .*`,
		},
		{
			name: "a default DO-block language with a grammar that reads no DO block",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineTransactSQL, DefaultDoBlockLanguage: "plalpha"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default DO-block language "plalpha" is stated, ` +
				`and routine grammar "transact-sql" reads no DO block`,
		},
		{
			name:    "a default DO-block language with no routine grammar",
			dialect: with(func(g *descriptor.Grammar) { g.Routines.DefaultDoBlockLanguage = "plalpha" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default DO-block language "plalpha" is stated, ` +
				`and routine grammar "" reads no DO block`,
		},
		{
			name: "an upper-case default DO-block language",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineQuotedBody, DefaultDoBlockLanguage: "PLalpha"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default DO-block language "PLalpha" is not one lower-case word`,
		},
		{
			name: "a default DO-block language of two words",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineQuotedBody, DefaultDoBlockLanguage: "pl alpha"}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: default DO-block language "pl alpha" is not one lower-case word`,
		},
		{
			name: "an external routine language with a grammar that names none",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineQuotedBody, ExternalLanguages: []string{"javascript"}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: external routine languages \["javascript"\] are stated, ` +
				`and routine grammar "quoted-body" names no language`,
		},
		{
			name: "an upper-case external routine language",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineCompoundStatement, ExternalLanguages: []string{"JavaScript"}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: external routine language "JavaScript" is not one lower-case word`,
		},
		{
			name: "an empty external routine language",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineCompoundStatement, ExternalLanguages: []string{""}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: external routine language "" is not one lower-case word`,
		},
		{
			name: "SQL as an external routine language",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Body: descriptor.RoutineCompoundStatement, ExternalLanguages: []string{"sql"}}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: external routine language "sql" is stated, and every routine runs SQL`,
		},
		{
			name: "an external routine language stated twice",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{
					Body: descriptor.RoutineCompoundStatement, ExternalLanguages: []string{"javascript", "javascript"},
				}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: external routine language "javascript" is stated twice`,
		},
		{
			name:    "an undeclared trigger grammar",
			dialect: with(func(g *descriptor.Grammar) { g.Routines.Trigger = "standard" }),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: trigger grammar "standard" is not one of .*`,
		},
		{
			name: "trigger conditions with a trigger grammar that reads none",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Trigger: descriptor.TriggerTransactSQL, TriggerConditions: true}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: trigger conditions are stated, ` +
				`and trigger grammar "transact-sql" reads no WHEN or REFERENCING`,
		},
		{
			name: "a one-statement trigger body with a trigger grammar that reads its own",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Trigger: descriptor.TriggerTransactSQL, TriggerStatementBody: true}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a one-statement trigger body is stated, ` +
				`and trigger grammar "transact-sql" reads its own body`,
		},
		{
			name: "a schema on a trigger's name with a trigger grammar that reads its own name",
			dialect: with(func(g *descriptor.Grammar) {
				g.Routines = descriptor.RoutineGrammar{Trigger: descriptor.TriggerTransactSQL, TriggerNameSchema: true}
			}),
			wantErr: `invalid dialect descriptor: dialect "alpha": grammar: a schema on a trigger's name is stated, ` +
				`and trigger grammar "transact-sql" reads its own name`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			registry, err := descriptor.NewRegistry(test.dialect)

			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(registry, qt.IsNil)
		})
	}
}
