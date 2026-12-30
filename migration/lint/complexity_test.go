package lint_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// plpgsql is a PL/pgSQL function f declaring params, whose body is the
// statements of its outer block.
func plpgsql(params, statements string) string {
	return "CREATE OR REPLACE FUNCTION f(" + params + ") RETURNS int LANGUAGE plpgsql AS $$\nBEGIN\n" + statements + "\nEND;\n$$;\n"
}

// Bodies by their control-flow complexity: one path, then each one more.
const (
	oneCondition    = "IF a THEN\n  RETURN 1;\nEND IF;\nRETURN 0;"
	twoConditions   = "IF a THEN\n  RETURN 1;\nELSIF b THEN\n  RETURN 2;\nEND IF;\nRETURN 0;"
	threeConditions = "IF a THEN\n  RETURN 1;\nELSIF b THEN\n  RETURN 2;\nELSIF c THEN\n  RETURN 3;\nEND IF;\nRETURN 0;"
)

// versions is a directory of Atlas-format migrations, version n holding the
// n-th SQL text.
func versions(sqls ...string) fstest.MapFS {
	fsys := fstest.MapFS{}
	for i, sql := range sqls {
		fsys[fmt.Sprintf("%d_v.sql", i+1)] = &fstest.MapFile{Data: []byte(sql)}
	}
	return fsys
}

// complexityRules are the rules a complexity section runs, in rule order.
var complexityRules = []string{"complexity/control-flow", "complexity/nesting-depth", "complexity/statement-count",
	"complexity/parameter-count", "coverage/unmeasured-routine"}

// complexityFindings renders the findings of the complexity rules and of
// coverage/unmeasured-routine as `file:line rule: message`.
func complexityFindings(findings []lint.Finding) []string {
	rendered := make([]string, 0)
	for _, finding := range findings {
		if slices.Contains(complexityRules, finding.Rule) {
			rendered = append(rendered, fmt.Sprintf("%s:%d %s: %s", finding.File, finding.Line, finding.Rule, finding.Message))
		}
	}
	return rendered
}

// complexityRun analyzes the last version of fsys under limits.
func complexityRun(c *qt.C, fsys fstest.MapFS, dialect string, limits *lint.ComplexityConfig) []string {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat:  migrationfile.DirFormatAtlas,
		Dialect:    dialect,
		Complexity: limits,
		Selection:  lint.VersionSelection{Versions: []int64{int64(len(fsys))}, Restricted: true},
	})
	c.Assert(err, qt.IsNil)
	return complexityFindings(analysis.Findings())
}

// A routine the directory defines for the first time is reported when a
// measure is above its limit, and not at the limit. A routine an earlier
// version defined is reported only when a measure above its limit grew; one
// that stayed as complex, or became simpler, is not.
func TestAnalyzeFS_ComplexityComparesWithThePreviousDefinition(t *testing.T) {
	controlFlow := &lint.ComplexityConfig{ControlFlow: new(2)}
	for _, test := range []struct {
		name string
		fsys fstest.MapFS
		want []string
	}{
		{name: "a new routine at the limit", fsys: versions(plpgsql("", oneCondition)), want: make([]string, 0)},
		{name: "a new routine one above the limit", fsys: versions(plpgsql("", twoConditions)), want: []string{
			"1_v.sql:1 complexity/control-flow: function f has control-flow complexity 3, above the limit of 2; no earlier migration defines the routine",
		}},
		{name: "an increased violation", fsys: versions(plpgsql("", twoConditions), plpgsql("", threeConditions)), want: []string{
			"2_v.sql:1 complexity/control-flow: function f has control-flow complexity 4, above the limit of 2; its previous definition in 1_v.sql had 3",
		}},
		{name: "an unchanged violation", fsys: versions(plpgsql("", twoConditions), plpgsql("", twoConditions+"\n-- reworded")), want: make([]string, 0)},
		{name: "a reduced violation", fsys: versions(plpgsql("", threeConditions), plpgsql("", twoConditions)), want: make([]string, 0)},
		{name: "a routine that grew from under the limit to over it", fsys: versions(plpgsql("", oneCondition), plpgsql("", twoConditions)), want: []string{
			"2_v.sql:1 complexity/control-flow: function f has control-flow complexity 3, above the limit of 2; its previous definition in 1_v.sql had 2",
		}},
		{name: "another routine of the same name and other arguments is new", fsys: versions(plpgsql("", threeConditions), plpgsql("a int", twoConditions)),
			want: []string{
				"2_v.sql:1 complexity/control-flow: function f has control-flow complexity 3, above the limit of 2; no earlier migration defines the routine",
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(complexityRun(c, test.fsys, "postgres", controlFlow), qt.DeepEquals, test.want)
		})
	}
}

// Each measure counts what it says, and only that: a comment, a string and the
// text of a dynamic statement are no control flow, and a block only groups.
func TestAnalyzeFS_ComplexityMeasures(t *testing.T) {
	for _, test := range []struct {
		name   string
		sql    string
		limits lint.ComplexityConfig
		want   []string
	}{
		{name: "IF, ELSIF, CASE WHEN, a loop and exception handlers each open a path",
			sql: plpgsql("", "IF a THEN\n  PERFORM 1;\nELSIF b THEN\n  PERFORM 2;\nEND IF;\nCASE x WHEN 1 THEN PERFORM 3; WHEN 2 THEN PERFORM 4; END CASE;\n"+
				"FOR i IN 1..3 LOOP\n  PERFORM i;\nEND LOOP;\nRETURN 0;\nEXCEPTION\n  WHEN unique_violation THEN RETURN 1;\n  WHEN others THEN RETURN 2;"),
			limits: lint.ComplexityConfig{ControlFlow: new(7)},
			want: []string{
				"1_v.sql:1 complexity/control-flow: function f has control-flow complexity 8, above the limit of 7; no earlier migration defines the routine",
			}},
		{name: "IF and LOOP in a comment and in a string are not control flow",
			sql:    plpgsql("", "-- IF a THEN LOOP\n/* ELSIF b THEN */\nRAISE NOTICE 'IF a THEN LOOP END LOOP; END IF';\nRETURN 0;"),
			limits: lint.ComplexityConfig{ControlFlow: new(1), NestingDepth: new(0)},
			want:   make([]string, 0)},
		{name: "a dynamic statement's text is not control flow",
			sql:    plpgsql("", "EXECUTE 'DO $x$ BEGIN IF a THEN LOOP EXIT; END LOOP; END IF; END $x$';\nRETURN 0;"),
			limits: lint.ComplexityConfig{ControlFlow: new(1), NestingDepth: new(0)},
			want:   make([]string, 0)},
		{name: "a loop inside an IF inside a loop",
			sql:    plpgsql("", "LOOP\n  IF a THEN\n    WHILE b LOOP\n      PERFORM 1;\n    END LOOP;\n  END IF;\n  EXIT;\nEND LOOP;\nRETURN 0;"),
			limits: lint.ComplexityConfig{NestingDepth: new(2)},
			want: []string{
				"1_v.sql:1 complexity/nesting-depth: function f has nesting depth 3, above the limit of 2; no earlier migration defines the routine",
			}},
		{name: "a nested block adds no depth",
			sql:    plpgsql("", "BEGIN\n  BEGIN\n    IF a THEN\n      PERFORM 1;\n    END IF;\n  END;\nEND;\nRETURN 0;"),
			limits: lint.ComplexityConfig{NestingDepth: new(1)},
			want:   make([]string, 0)},
		{name: "statements count wherever they are nested",
			sql:    plpgsql("", "PERFORM 1;\nIF a THEN\n  PERFORM 2;\n  PERFORM 3;\nEND IF;\nRETURN 0;"),
			limits: lint.ComplexityConfig{StatementCount: new(4)},
			want: []string{
				"1_v.sql:1 complexity/statement-count: function f has statement count 5, above the limit of 4; no earlier migration defines the routine",
			}},
		{name: "statements at the limit",
			sql:    plpgsql("", "PERFORM 1;\nIF a THEN\n  PERFORM 2;\n  PERFORM 3;\nEND IF;\nRETURN 0;"),
			limits: lint.ComplexityConfig{StatementCount: new(5)},
			want:   make([]string, 0)},
		{name: "parameters, a comma inside a type modifier separating none",
			sql:    plpgsql("a int, b numeric(10, 2), c text", "RETURN 0;"),
			limits: lint.ComplexityConfig{ParameterCount: new(2)},
			want: []string{
				"1_v.sql:1 complexity/parameter-count: function f has parameter count 3, above the limit of 2; no earlier migration defines the routine",
			}},
		{name: "parameters at the limit",
			sql:    plpgsql("a int, b numeric(10, 2), c text", "RETURN 0;"),
			limits: lint.ComplexityConfig{ParameterCount: new(3)},
			want:   make([]string, 0)},
		{name: "a measure without a limit is not checked",
			sql:    plpgsql("a int, b int, c int", threeConditions),
			limits: lint.ComplexityConfig{StatementCount: new(100)},
			want:   make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(complexityRun(c, versions(test.sql), "postgres", &test.limits), qt.DeepEquals, test.want)
		})
	}
}

// A body the measures cannot read in full is reported as unmeasured, never as
// a body of no complexity: a language Ptah does not split, a control statement
// it could not split, a statement the parser could not read, and a trigger
// whose body is written inside CREATE TRIGGER. A compound body without control
// flow is split in full and measured.
func TestAnalyzeFS_ComplexityReportsWhatItCannotMeasure(t *testing.T) {
	limits := &lint.ComplexityConfig{ControlFlow: new(1), StatementCount: new(1)}
	for _, test := range []struct {
		name    string
		sql     string
		dialect string
		want    []string
	}{
		{name: "a SQL-language function", dialect: "postgres",
			sql: "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
			want: []string{
				"1_v.sql:1 coverage/unmeasured-routine: function f: routine body not measured: Ptah does not split the language the body is written in " +
					"into statements (LANGUAGE sql), so no complexity limit was checked and a clean result says nothing about it",
			}},
		{name: "an IF with an empty branch", dialect: "postgres",
			sql: plpgsql("", "IF a THEN\nEND IF;\nRETURN 0;"),
			want: []string{
				"1_v.sql:1 coverage/unmeasured-routine: function f: routine body not measured: Ptah could not split the if statement the body holds, " +
					"so no complexity limit was checked and a clean result says nothing about it",
			}},
		{name: "a MySQL procedure with a branch", dialect: "mysql",
			sql: "CREATE PROCEDURE p() BEGIN IF 1 THEN SELECT 1; END IF; END;\n",
			want: []string{
				"1_v.sql:1 coverage/unmeasured-routine: procedure p: routine body not measured: Ptah could not split the if statement the body holds, " +
					"so no complexity limit was checked and a clean result says nothing about it",
			}},
		{name: "a MySQL procedure without a branch is measured", dialect: "mysql",
			sql: "CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END;\n",
			want: []string{
				"1_v.sql:1 complexity/statement-count: procedure p has statement count 2, above the limit of 1; no earlier migration defines the routine",
			}},
		{name: "a MySQL trigger body", dialect: "mysql",
			sql: "CREATE TRIGGER app.audit BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END;\n",
			want: []string{
				"1_v.sql:1 coverage/unmeasured-routine: trigger app.audit: routine body not measured: a trigger body written inside CREATE TRIGGER is not measured, " +
					"so no complexity limit was checked and a clean result says nothing about it",
			}},
		{name: "a PostgreSQL trigger runs a function", dialect: "postgres",
			sql:  "CREATE TRIGGER audit BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n",
			want: make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(complexityRun(c, versions(test.sql), test.dialect, limits), qt.DeepEquals, test.want)
		})
	}
}

// Without a complexity section nothing is measured or reported, not even a
// routine nothing could measure, and nothing is named as an unmet input.
func TestAnalyzeFS_WithoutComplexityLimitsNothingIsReported(t *testing.T) {
	for _, dialect := range []string{"postgres", ""} {
		t.Run("dialect "+dialect, func(t *testing.T) {
			c := qt.New(t)
			fsys := versions(plpgsql("a int, b int, c int", threeConditions), "CREATE FUNCTION g() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n")

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: dialect})

			c.Assert(err, qt.IsNil)
			c.Assert(complexityFindings(analysis.Findings()), qt.DeepEquals, make([]string, 0))
			c.Assert(complexityUnmet(analysis.UnmetInputs()), qt.DeepEquals, make([]string, 0))
		})
	}
}

// A run that names no dialect cannot read a body, so with limits set every
// complexity rule is named as missing the routine body, rather than reporting
// a clean run.
func TestAnalyzeFS_ComplexityWithoutADialectIsUnmet(t *testing.T) {
	c := qt.New(t)

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), versions(plpgsql("", threeConditions)), lint.Options{
		DirFormat:  migrationfile.DirFormatAtlas,
		Complexity: &lint.ComplexityConfig{ControlFlow: new(1)},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(complexityFindings(analysis.Findings()), qt.DeepEquals, make([]string, 0))
	c.Assert(complexityUnmet(analysis.UnmetInputs()), qt.DeepEquals, []string{
		"complexity/control-flow", "complexity/nesting-depth", "complexity/statement-count", "complexity/parameter-count", "coverage/unmeasured-routine",
	})
}

// complexityUnmet lists the complexity rules an analysis named as missing an
// input.
func complexityUnmet(unmet []lint.UnmetInput) []string {
	rules := make([]string, 0)
	for _, input := range unmet {
		if slices.Contains(complexityRules, input.Rule) {
			rules = append(rules, input.Rule)
		}
	}
	return rules
}

// The severity policy decides the level of a complexity finding, as it decides
// every other rule's.
func TestAnalyzeFS_ComplexitySeverityFollowsThePolicy(t *testing.T) {
	c := qt.New(t)

	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), versions(plpgsql("", twoConditions)), lint.Options{
		DirFormat:   migrationfile.DirFormatAtlas,
		Dialect:     "postgres",
		Complexity:  &lint.ComplexityConfig{ControlFlow: new(2)},
		RuleConfigs: map[string]lint.RuleConfig{"complexity/control-flow": {Severity: lint.SeverityError}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(ruleSeverities(findings, "complexity/control-flow"), qt.DeepEquals, []lint.Severity{lint.SeverityError})
}

// ruleSeverities lists the severities of a rule's findings, in order.
func ruleSeverities(findings []lint.Finding, rule string) []lint.Severity {
	severities := make([]lint.Severity, 0)
	for _, finding := range findings {
		if finding.Rule == rule {
			severities = append(severities, finding.Severity)
		}
	}
	return severities
}

// A complexity section that sets no limit, or a limit below its measure's
// smallest value, is refused where the policy is read and where a run starts.
func TestComplexityConfig_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		policy  string
		limits  lint.ComplexityConfig
		wantErr string
	}{
		{name: "no limit", policy: "complexity: {}\n", limits: lint.ComplexityConfig{},
			wantErr: `.*complexity: no limit is set, so the section would check nothing`},
		{name: "a negative limit", policy: "complexity:\n  nesting-depth: -1\n", limits: lint.ComplexityConfig{NestingDepth: new(-1)},
			wantErr: `.*complexity.nesting-depth: the limit -1 is below 0, the smallest value the measure takes`},
		{name: "a control-flow limit of zero", policy: "complexity:\n  control-flow: 0\n", limits: lint.ComplexityConfig{ControlFlow: new(0)},
			wantErr: `.*complexity.control-flow: the limit 0 is below 1, the smallest value the measure takes`},
	} {
		t.Run(test.name+" in the policy file", func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{lint.ConfigFileName: &fstest.MapFile{Data: []byte(test.policy)}}

			cfg, err := lint.LoadConfigFS(builtintest.Runtime(), fsys, lint.ConfigFileName)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(cfg, qt.IsNil)
		})
		t.Run(test.name+" in the options", func(t *testing.T) {
			c := qt.New(t)

			err := lint.ValidateOptions(builtintest.Runtime(), lint.Options{Complexity: &test.limits})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// The policy file spells every limit under `complexity`.
func TestComplexityConfig_HappyPath(t *testing.T) {
	c := qt.New(t)
	policy := "complexity:\n  control-flow: 10\n  nesting-depth: 3\n  statement-count: 40\n  parameter-count: 6\n"

	cfg, err := lint.LoadConfigFS(builtintest.Runtime(), fstest.MapFS{lint.ConfigFileName: &fstest.MapFile{Data: []byte(policy)}}, lint.ConfigFileName)

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Complexity, qt.DeepEquals, &lint.ComplexityConfig{
		ControlFlow: new(10), NestingDepth: new(3), StatementCount: new(40), ParameterCount: new(6),
	})
}

func TestRoutineSpellingPreservesComplexityHistory(t *testing.T) {
	for _, tc := range []struct{ first, next string }{
		{"a int", "a int DEFAULT 1"}, {"a int", "a integer"}, {"a int", "IN a int"}, {"a int, b int", "a int,b int"},
	} {
		t.Run(tc.next, func(t *testing.T) {
			c := qt.New(t)
			before := plpgsql(tc.first, twoConditions)
			after := strings.Replace(plpgsql(tc.next, twoConditions), "FUNCTION f(", "FUNCTION public.f(", 1)
			c.Assert(complexityRun(c, versions(before, after), "postgres", &lint.ComplexityConfig{ControlFlow: new(2)}), qt.HasLen, 0)
		})
	}
}

func TestRoutineHeadersForComplexity(t *testing.T) {
	for _, tc := range []struct{ dialect, sql string }{
		{"postgres", "CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.a:=1; NEW.b:=2; RETURN NEW; END $$;"},
		{"sqlserver", "CREATE OR ALTER PROCEDURE p AS BEGIN SELECT 1; SELECT 2; SELECT 3; END;"},
		{"sqlserver", "ALTER PROCEDURE p AS BEGIN SELECT 1; SELECT 2; SELECT 3; END;"},
		{"mysql", "CREATE DEFINER=`root`@`localhost` PROCEDURE p() BEGIN SELECT 1; SELECT 2; SELECT 3; END;"},
		{"mariadb", "CREATE OR REPLACE DEFINER=`root`@`localhost` PROCEDURE p() BEGIN SELECT 1; SELECT 2; SELECT 3; END;"},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			c := qt.New(t)
			findings := complexityRun(c, versions(tc.sql), tc.dialect, &lint.ComplexityConfig{StatementCount: new(1)})
			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0], qt.Contains, "complexity/statement-count")
		})
	}
}

func TestTriggerColumnHasNoRoutineBody(t *testing.T) {
	c := qt.New(t)
	c.Assert(complexityRun(c, versions("CREATE TABLE audit (id int, trigger text);"), "postgres", &lint.ComplexityConfig{StatementCount: new(1)}), qt.HasLen, 0)
}
