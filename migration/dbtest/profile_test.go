package dbtest_test

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/dbtest"
)

// markedCase is a case whose second step is the change a profile measures.
func markedCase() dbtest.Case {
	return dbtest.Case{Name: "marked", Steps: []dbtest.Step{
		{Exec: "CREATE TABLE t (id INTEGER)"},
		{Exec: "ALTER TABLE t ADD COLUMN x INTEGER", Profile: true},
	}}
}

// TestRunMigrationTest_Profile_FailurePath pins every refusal a profiled run
// answers before it connects to anything. Each is a run that would otherwise
// have executed without measuring.
func TestRunMigrationTest_Profile_FailurePath(t *testing.T) {
	unmarked := dbtest.Case{Name: "unmarked", Steps: []dbtest.Step{{Exec: "SELECT 1"}}}
	skipped := markedCase()
	skipped.Skip = true
	tests := []struct {
		name    string
		dbURL   string
		cases   []dbtest.Case
		profile dbtest.ProfileOptions
		wantErr string
	}{
		{
			name: "the ephemeral SQLite default", cases: []dbtest.Case{markedCase()},
			wantErr: `cannot profile this run: profiling needs a PostgreSQL server to create each case's database on, ` +
				`and the default ephemeral test database is SQLite`,
		},
		{
			name: "a SQLite URL", dbURL: "sqlite:///tmp/never-created.db", cases: []dbtest.Case{markedCase()},
			wantErr: `cannot profile this run: profiling measures PostgreSQL only, and the test database is sqlite`,
		},
		{
			name: "a MySQL URL", dbURL: "mysql://root@localhost:1/db", cases: []dbtest.Case{markedCase()},
			wantErr: `cannot profile this run: profiling measures PostgreSQL only, and the test database is mysql`,
		},
		{
			name: "an engine Ptah does not know", dbURL: "redshift://user:secret@localhost:1/db", cases: []dbtest.Case{markedCase()},
			wantErr: `cannot profile this run: profiling measures PostgreSQL only, and the test database URL ` +
				`redshift://user:\*\*\*@localhost:1/db names no engine Ptah knows`,
		},
		{
			name: "no marked step", dbURL: "postgres://localhost:1/db", cases: []dbtest.Case{unmarked},
			wantErr: `cannot profile this run: no selected case marks a step with profile: true, so nothing would be measured`,
		},
		{
			name: "the only marked case is skipped", dbURL: "postgres://localhost:1/db", cases: []dbtest.Case{skipped},
			wantErr: `cannot profile this run: no selected case marks a step with profile: true, so nothing would be measured`,
		},
		{
			name: "a negative interval", dbURL: "postgres://localhost:1/db", cases: []dbtest.Case{markedCase()},
			profile: dbtest.ProfileOptions{Interval: -1},
			wantErr: `cannot profile this run: the sampling interval -1ns is negative`,
		},
		{
			name: "an unknown metric", dbURL: "postgres://localhost:1/db", cases: []dbtest.Case{markedCase()},
			profile: dbtest.ProfileOptions{Require: []dbtest.ProfileMetric{"wal"}},
			wantErr: `cannot profile this run: unknown metric "wal": want locks, rewrites, storage, sizes`,
		},
		{
			name: "a negative growth limit", dbURL: "postgres://localhost:1/db", cases: []dbtest.Case{markedCase()},
			profile: dbtest.ProfileOptions{Limits: dbtest.ProfileLimits{MaxGrowthBytes: new(int64(-1))}},
			wantErr: `cannot profile this run: the growth limit -1 is negative`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
				Runtime: must.Must(builtin.New()),
				DBURL:   test.dbURL,
				Cases:   test.cases,
				Profile: &test.profile,
			})

			c.Assert(err, qt.ErrorIs, dbtest.ErrProfileRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(report, qt.IsNil)
		})
	}
}

// TestRunSchemaTest_Profile_FailurePath is the schema runner's copy of the
// refusal: both runners take the option, and a runner that forgot the check
// would run unmeasured.
func TestRunSchemaTest_Profile_FailurePath(t *testing.T) {
	c := qt.New(t)

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{
		Runtime: must.Must(builtin.New()),
		Cases:   []dbtest.Case{markedCase()},
		Profile: &dbtest.ProfileOptions{},
	})

	c.Assert(err, qt.ErrorIs, dbtest.ErrProfileRefused)
	c.Assert(report, qt.IsNil)
}

// TestParseCases_ProfileMarker_FailurePath pins the steps a profile cannot
// measure.
func TestParseCases_ProfileMarker_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "a cleanup step",
			yaml: `cases:
  - name: c
    steps:
      - exec: SELECT 1
    cleanup:
      - exec: SELECT 1
        profile: true
`,
			wantErr: `case 1: test case "c", cleanup step 1: profile marks a change to measure, ` +
				`and a cleanup step undoes the case rather than making one`,
		},
		{
			name: "a log step",
			yaml: `cases:
  - name: c
    steps:
      - log: hello
        profile: true
`,
			wantErr: `case 1: test case "c", step 1: profile marks a change to measure, and a log step reaches no database`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cases, err := dbtest.ParseCases([]byte(test.yaml))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(cases, qt.IsNil)
		})
	}
}

// TestRunMigrationTest_AnUnprofiledRunIgnoresTheMarker pins that the marker
// alone changes nothing: a run without the option renders the same report,
// byte for byte, whether or not a step is marked.
func TestRunMigrationTest_AnUnprofiledRunIgnoresTheMarker(t *testing.T) {
	c := qt.New(t)
	unmarked := markedCase()
	unmarked.Steps[1].Profile = false

	marked := renderAll(c, markedCase())
	plain := renderAll(c, unmarked)

	c.Assert(marked, qt.DeepEquals, plain)
	c.Assert(marked["json"], qt.Not(qt.Contains), `"profile`)
	c.Assert(marked["html"], qt.Not(qt.Contains), `class="profile"`)
	c.Assert(marked["html"], qt.Not(qt.Contains), `.profile {`)
}

func renderAll(c *qt.C, testCase dbtest.Case) map[string]string {
	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		Cases:   []dbtest.Case{testCase},
	})
	c.Assert(err, qt.IsNil)
	rendered := make(map[string]string)
	for _, format := range []string{"text", "json", "html"} {
		rendered[format] = must.Must(report.Render(format))
	}
	return rendered
}

// profiledReport is a report carrying a profile, built directly so the
// renderers can be read without a server.
func profiledReport() *dbtest.Report {
	return &dbtest.Report{Cases: []dbtest.CaseResult{{
		Name:          "widen",
		Steps:         []dbtest.StepResult{{Name: "change", Passed: true, Detail: "migrated to 2"}},
		ProfileFailed: true,
		Profile: &dbtest.CaseProfile{
			Environment: dbtest.ProfileEnvironment{
				Engine: "postgres", ServerVersion: "18.1", IntervalNS: 10_000_000,
				Settings: map[string]string{"work_mem": "4MB"},
			},
			Preparation: dbtest.ProfilePreparation{
				Baseline:       "1",
				TablesState:    dbtest.MetricMeasured,
				Tables:         []dbtest.TableFingerprint{{Table: "public.orders", Rows: 100, Fingerprint: "00ff"}},
				ExcludedTables: []string{"public.schema_migrations", "public.schema_migrations_log"},
			},
			Steps: []dbtest.StepProfile{{
				Index: 2, Name: "change", Kind: "migrate_to", Outcome: "passed", ElapsedNS: 1_500_000_000,
				Locks: dbtest.LockProfile{State: dbtest.MetricMeasured, Samples: new(150), FailedSamples: new(0), Locks: []dbtest.ObservedLock{{
					PID: 7, LockType: "relation", Relation: "public.orders", Mode: "AccessExclusiveLock", Granted: true,
					Samples: 140, AtLeastNS: 1_400_000_000, BlocksWrites: true, Preexisting: true,
					SeenDuring: []string{"0002_widen.up.sql#1"},
				}}},
				Rewrites: dbtest.RewriteProfile{State: dbtest.MetricUnavailable, Reason: "needs a superuser"},
				Storage: dbtest.StorageProfile{State: dbtest.MetricMeasured,
					Changed: []string{"public.orders", "public.orders_pkey (index)"}},
				Sizes: dbtest.SizeProfile{State: dbtest.MetricMeasured, BeforeBytes: new(int64(1 << 20)),
					AfterBytes: new(int64(2 << 20)), GrowthBytes: new(int64(1 << 20)), Tables: make([]dbtest.TableSize, 0)},
			}},
			Violations: []dbtest.ProfileViolation{{Step: `step 2 "change"`, Rule: "require rewrites",
				Cause: "rewrites is unavailable: needs a superuser"}},
		},
	}}}
}

// TestReport_Profile_HappyPath reads the same profile in every format. The
// formats render one set of facts, so each carries the unavailable state with
// its reason, the open upper bound and the violation.
func TestReport_Profile_HappyPath(t *testing.T) {
	tests := []struct {
		format string
		want   []string
	}{
		{format: "text", want: []string{
			"FAIL  case \"widen\"",
			"rewrites: unavailable (needs a superuser)",
			"not fingerprinted, revision history: public.schema_migrations, public.schema_migrations_log",
			"AccessExclusiveLock on public.orders held by pid 7, 140 sample(s), at least 1.4s, upper bound open",
			"stored growth +1.0 MiB (not peak)",
			"storage: measured, new storage for public.orders, public.orders_pkey (index)",
			`LIMIT    step 2 "change": require rewrites -- rewrites is unavailable: needs a superuser`,
		}},
		{format: "json", want: []string{
			`"profile_failed": true`,
			`"excluded_tables": [`,
			`"state": "unavailable"`,
			`"at_least_ns": 1400000000`,
			`"rule": "require rewrites"`,
		}},
		{format: "html", want: []string{
			`class="profile"`,
			"not fingerprinted, revision history: public.schema_migrations, public.schema_migrations_log",
			"rewrites: unavailable",
			"at least 1.4s, upper bound open",
			"storage: measured, new storage for public.orders, public.orders_pkey (index)",
			"locks: measured, 150 sample(s)",
			"LIMIT step 2 &#34;change&#34;: require rewrites",
		}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)

			rendered, err := profiledReport().Render(test.format)

			c.Assert(err, qt.IsNil)
			for _, want := range test.want {
				c.Assert(rendered, qt.Contains, want)
			}
		})
	}
}

// unmeasuredAndMeasuredReport carries two profiled steps: in the first no
// metric measured anything, and in the second every metric measured zero.
func unmeasuredAndMeasuredReport() *dbtest.Report {
	unmeasured := dbtest.StepProfile{
		Index: 2, Kind: "exec", Outcome: "passed",
		Locks:    dbtest.LockProfile{State: dbtest.MetricFailed, Reason: "every one of 3 samples failed: x"},
		Rewrites: dbtest.RewriteProfile{State: dbtest.MetricUnavailable, Reason: "needs a superuser"},
		Storage:  dbtest.StorageProfile{State: dbtest.MetricFailed, Reason: "x"},
		Sizes:    dbtest.SizeProfile{State: dbtest.MetricFailed, Reason: "x"},
	}
	measured := dbtest.StepProfile{
		Index: 3, Kind: "exec", Outcome: "passed",
		Locks:    dbtest.LockProfile{State: dbtest.MetricMeasured, Samples: new(3), FailedSamples: new(0)},
		Rewrites: dbtest.RewriteProfile{State: dbtest.MetricMeasured, Count: new(int64(0))},
		Storage:  dbtest.StorageProfile{State: dbtest.MetricMeasured},
		Sizes: dbtest.SizeProfile{State: dbtest.MetricMeasured,
			BeforeBytes: new(int64(0)), AfterBytes: new(int64(0)), GrowthBytes: new(int64(0))},
	}
	return &dbtest.Report{Cases: []dbtest.CaseResult{{
		Name: "zeros", Passed: true,
		Profile: &dbtest.CaseProfile{Steps: []dbtest.StepProfile{unmeasured, measured}},
	}}}
}

// TestReport_JSONCarriesNoUnmeasuredZero reads the keys each metric writes. A
// metric that measured nothing writes its state and reason and no count, so a
// reader of the JSON cannot take it for a measured zero; a metric that
// measured zero writes the zero.
func TestReport_JSONCarriesNoUnmeasuredZero(t *testing.T) {
	tests := []struct {
		name   string
		step   int
		metric string
		want   []string
	}{
		{name: "failed locks", step: 0, metric: "locks", want: []string{"reason", "state"}},
		{name: "unavailable rewrites", step: 0, metric: "rewrites", want: []string{"reason", "state"}},
		{name: "failed storage", step: 0, metric: "storage", want: []string{"reason", "state"}},
		{name: "failed sizes", step: 0, metric: "sizes", want: []string{"reason", "state"}},
		{name: "measured locks", step: 1, metric: "locks", want: []string{"failed_samples", "samples", "state"}},
		{name: "measured rewrites", step: 1, metric: "rewrites", want: []string{"count", "state"}},
		{name: "measured storage", step: 1, metric: "storage", want: []string{"state"}},
		{name: "measured sizes", step: 1, metric: "sizes",
			want: []string{"after_bytes", "before_bytes", "growth_bytes", "state"}},
	}
	rendered, err := unmeasuredAndMeasuredReport().JSON()
	var document struct {
		Cases []struct {
			Profile struct {
				Steps []map[string]json.RawMessage `json:"steps"`
			} `json:"profile"`
		} `json:"cases"`
	}
	decodeErr := json.Unmarshal([]byte(rendered), &document)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(err, qt.IsNil)
			c.Assert(decodeErr, qt.IsNil)

			var metric map[string]any
			c.Assert(json.Unmarshal(document.Cases[0].Profile.Steps[test.step][test.metric], &metric), qt.IsNil)
			keys := slices.Sorted(maps.Keys(metric))

			c.Assert(keys, qt.DeepEquals, test.want)
		})
	}
}
