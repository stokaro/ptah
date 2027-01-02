package dbtest_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/dbtest"
)

// profiledSteps parses one migrate case with the given top-level blocks and
// body.
func profiledSteps(c *qt.C, blocks, body string) []dbtest.Step {
	c.Helper()
	cases, err := dbtest.ParseAtlasTestCases(
		[]byte(blocks+"\ntest \"migrate\" \"case\" {\n"+body+"\n}\n"), "m.test.hcl", dbtest.AtlasTestKindMigrate)
	c.Assert(err, qt.IsNil)
	c.Assert(cases, qt.HasLen, 1)
	return cases[0].Steps
}

// The three steps an Atlas file can mark for profiling keep what they do.
func TestParseAtlasTestCases_Profile_HappyPath(t *testing.T) {
	tests := []struct {
		name, body string
		want       dbtest.Step
	}{
		{"a marked exec", `exec {
			sql     = "SELECT 1"
			profile = true
		}`, dbtest.Step{Exec: "SELECT 1", Profile: true, ProfileLimits: &dbtest.ProfileLimits{}}},
		{"a marked catch", `catch {
			sql     = "SELECT 1"
			profile = true
		}`, dbtest.Step{Assert: &dbtest.Assertion{Query: "SELECT 1", ExpectAnyError: true}, Profile: true, ProfileLimits: &dbtest.ProfileLimits{}}},
		{"a marked migrate", `migrate {
			to      = "2"
			profile = true
		}`, dbtest.Step{MigrateTo: "2", Profile: true, ProfileLimits: &dbtest.ProfileLimits{}}},
		{"profile = false asks for nothing", `migrate {
			to      = "2"
			profile = false
		}`, dbtest.Step{MigrateTo: "2"}},
		{"an expectation measures its step", `migrate {
			to = "2"
			expect "profile" {
				metric "db.table.rewrites" {
					eq = 0
				}
				metric "db.lock.time" {
					le = "5s"
				}
			}
		}`, dbtest.Step{MigrateTo: "2", ProfileLimits: &dbtest.ProfileLimits{FailOnRewrite: true, MaxBlocking: new(5 * time.Second)}}},
		{"a bound on write-blocking locks", `exec {
			sql = "SELECT 1"
			expect "profile" {
				metric "db.lock.time" {
					blocks = WRITES
					eq     = 0
				}
			}
		}`, dbtest.Step{Exec: "SELECT 1", ProfileLimits: &dbtest.ProfileLimits{MaxBlocking: new(time.Duration(0))}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(profiledSteps(c, "", tt.body), qt.DeepEquals, []dbtest.Step{tt.want})
		})
	}
}

// A step adds its own bounds to the sets it uses, and the lower bound holds.
func TestParseAtlasTestCases_ExpectationSets(t *testing.T) {
	c := qt.New(t)
	steps := profiledSteps(c, `
variable "slowest" {
	default = "3s"
}
expect "profile" "online" {
	metric "db.table.rewrites" {
		le = 0
	}
	metric "db.lock.time" {
		le = "5s"
	}
}
expect "profile" "quick" {
	metric "db.lock.time" {
		le = var.slowest
	}
}`, `
migrate {
	to = "2"
	expect "profile" {
		use = [expect.profile.online, expect.profile.quick]
		metric "db.lock.time" {
			le = "4s"
		}
	}
}
exec {
	sql = "SELECT 1"
	expect "profile" {
		use = expect.profile.online
	}
}`)

	c.Assert(steps[0].ProfileLimits, qt.DeepEquals, &dbtest.ProfileLimits{FailOnRewrite: true, MaxBlocking: new(3 * time.Second)})
	c.Assert(steps[1].ProfileLimits, qt.DeepEquals, &dbtest.ProfileLimits{FailOnRewrite: true, MaxBlocking: new(5 * time.Second)})
}

// A bound Ptah cannot check is refused by name, because a bound nothing checks
// passes on every run.
func TestParseAtlasTestCases_Profile_FailurePath(t *testing.T) {
	expect := func(metric string) string {
		return "migrate {\n to = \"2\"\n expect \"profile\" {\n" + metric + "\n }\n}"
	}
	tests := []struct{ name, blocks, body, want string }{
		{"another metric", "", expect(`metric "db.log.written" { le = "1GB" }`),
			`m.test.hcl:6: Ptah has no limit for metric "db.log.written": want "db.lock.time" or "db.table.rewrites"`},
		{"a workload metric", "", expect(`metric "db.workload.errors" { eq = 0 }`),
			`.*no limit for metric "db.workload.errors".*`},
		{"a label on rewrites", "", expect("metric \"db.table.rewrites\" {\n eq = 0\n table = \"orders\"\n}"),
			`.*cannot check metric "db.table.rewrites" with "table": want eq, le, lt`},
		{"some rewrites", "", expect(`metric "db.table.rewrites" { le = 1 }`),
			`.*only require that no table is rewritten: write eq = 0`},
		{"a lock mode", "", expect("metric \"db.lock.time\" {\n le = \"1s\"\n mode = \"ShareLock\"\n}"),
			`.*cannot check metric "db.lock.time" with "mode": want le, eq, blocks`},
		{"locks that block reads alone", "", expect("metric \"db.lock.time\" {\n le = \"1s\"\n blocks = READS\n}"),
			`.*not blocks = READS alone.*`},
		{"a lock time from below", "", expect(`metric "db.lock.time" { eq = "1s" }`), `.*a lock time is bounded from above.*`},
		{"a duration without a unit", "", expect(`metric "db.lock.time" { le = 5 }`), `.*le must be a duration with a unit, such as "5s"`},
		{"a label and no bound", "", expect(`metric "db.lock.time" { blocks = WRITES }`), `.*metric "db.lock.time" sets no bound.*`},
		{"no metric", "", expect(""), `.*an .expect. needs at least one .metric., of its own or from .use.`},
		{"another block in an expectation", "", expect("workload {}"), `.*unsupported block "workload" inside .expect.: want .metric.`},
		{"an unknown set", "", expect("use = [expect.profile.online]"), `.*no .expect "profile" "online". block is declared in this file`},
		{"a reference to another kind", "", expect("use = [dataset.synthetic.online]"), `.*use must name a block of this file as expect.profile.<name>`},
		{"a set declared twice", "expect \"profile\" \"a\" {\n metric \"db.table.rewrites\" {\n eq = 0\n }\n}\nexpect \"profile\" \"a\" {\n metric \"db.table.rewrites\" {\n eq = 0\n }\n}", `migrate { to = "2" }`,
			`.*.expect "profile" "a". is declared twice`},
		{"another kind of expectation", "expect \"rows\" \"a\" {}", `migrate { to = "2" }`, `.*needs two labels, "profile" and its name.*`},
		{"an expectation on a step that is not measured", "",
			"migrate {\n to = \"2\"\n profile = false\n expect \"profile\" {\n metric \"db.table.rewrites\" {\n eq = 0\n }\n }\n}",
			`.*a step with profile = false is not measured, and cannot have an .expect. block`},
		{"a mark that is not a boolean", "", "migrate {\n to = \"2\"\n profile = \"yes\"\n}", `.*.profile. must be a boolean, got string`},
		{"a step that takes no mark", "", "log {\n message = \"m\"\n profile = true\n}", `.*.log. does not take \[profile\].*`},
		{"a step that takes no expectation", "", "log {\n message = \"m\"\n expect \"profile\" {}\n}", `.*unsupported block "expect" inside "log"`},
		{"a workload", "", "migrate {\n to = \"2\"\n workload {}\n}", `.*unsupported block "workload" inside "migrate"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases, err := dbtest.ParseAtlasTestCases(
				[]byte(tt.blocks+"\ntest \"migrate\" \"case\" {\n"+tt.body+"\n}\n"), "m.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(cases, qt.IsNil)
		})
	}
}

// Plan and script cases are not profiled, and the refusal comes from every verb
// that reads the file.
func TestParseAtlasTestCases_ProfileInAnotherKind_FailurePath(t *testing.T) {
	tests := []struct{ name, step, want string }{
		{"a mark", "exec {\n sql = \"SELECT 1\"\n profile = true\n}", `.*a .test "plan". case is not profiled, and its steps do not take .profile.`},
		{"an expectation", "exec {\n sql = \"SELECT 1\"\n expect \"profile\" {\n metric \"db.table.rewrites\" {\n eq = 0\n }\n }\n}",
			`.*a .test "plan". case is not profiled, and its steps do not take .expect.`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := dbtest.ParseAtlasTestCases(
				[]byte("test \"plan\" \"case\" {\n"+tt.step+"\n}\n"), "m.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

// A step that carries limits is measured on every run. A run that cannot measure
// it is refused, also when nobody asked for a profile.
func TestRunMigrationTest_LimitsNeedAServerThatMeasures_FailurePath(t *testing.T) {
	c := qt.New(t)
	report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c),
		Cases: []dbtest.Case{{Name: "limited", Steps: []dbtest.Step{
			{Exec: "SELECT 1", ProfileLimits: &dbtest.ProfileLimits{FailOnRewrite: true}},
		}}}})
	c.Assert(err, qt.ErrorIs, dbtest.ErrProfileRefused)
	c.Assert(report, qt.IsNil)
}

// The mark alone keeps its contract: a run without a profile ignores it.
func TestRunMigrationTest_AMarkAloneIsNotMeasured(t *testing.T) {
	c := qt.New(t)
	report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c),
		Cases: []dbtest.Case{{Name: "marked", Steps: []dbtest.Step{{Exec: "SELECT 1", Profile: true}}}}})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse)
	c.Assert(report.Cases[0].Profile, qt.IsNil)
}

func TestParseCases_ProfileLimits(t *testing.T) {
	c := qt.New(t)
	cases, err := dbtest.ParseCases([]byte(`cases:
  - name: limited
    steps:
      - migrate_to: latest
        profile_limits: {max_blocking: 250ms, fail_on_rewrite: true, fail_on_storage_change: true, max_growth_bytes: 4096}
      - exec: SELECT 1
        profile_limits: {}
`))
	c.Assert(err, qt.IsNil)
	c.Assert(cases[0].Steps[0].ProfileLimits, qt.DeepEquals, &dbtest.ProfileLimits{
		MaxBlocking: new(250 * time.Millisecond), FailOnRewrite: true, FailOnStorageChange: true, MaxGrowthBytes: new(int64(4096)),
	})
	c.Assert(cases[0].Steps[1].ProfileLimits, qt.DeepEquals, &dbtest.ProfileLimits{})
}

func TestParseCases_ProfileLimits_FailurePath(t *testing.T) {
	tests := []struct{ name, step, want string }{
		{"a negative limit", "{exec: SELECT 1, profile_limits: {max_blocking: -1s}}", ".*profile_limits: the blocking limit -1s is negative"},
		{"an unknown limit", "{exec: SELECT 1, profile_limits: {max_locks: 1}}", "(?s).*field max_locks not found.*"},
		{"a log step", "{log: here, profile_limits: {fail_on_rewrite: true}}", ".*a log step reaches no database"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := dbtest.ParseCases([]byte("cases:\n  - name: limited\n    steps:\n      - " + tt.step + "\n"))
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}
