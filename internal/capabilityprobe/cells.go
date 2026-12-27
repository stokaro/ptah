package capabilityprobe

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/capabilityline"
)

// Refinement records whether a probe observation can be attributed to one
// matrix cell, and why. It is declared here as data rather than read back from
// capability.VersionResolution, because that struct cannot tell the mechanisms
// apart:
//
//   - a banner-matched dialect reports VersionSpecific=true without a version
//     ever being parsed, so it is indistinguishable from a successful ladder
//     match;
//   - a dialect with no ladder reports VersionSpecific=false, which is exactly
//     what an unparseable banner on a laddered dialect reports.
//
// Deriving undecidability from the returned struct would therefore record a
// banner-only CockroachDB line as an agreeing version-specific match and a
// cleanly-parsed SQL Server as an unreadable banner.
type Refinement string

const (
	// RefinedByVersion: the dialect has a version ladder and the parsed
	// version selects which arm of it answers. Only these lines can be
	// measured per line, because only here does the version change the answer.
	RefinedByVersion Refinement = "version-ladder"

	// RefinedByMeasuredLine: the resolver still reaches the preset through an
	// engine banner, but this specific matrix line is backed by a live
	// measurement of that release line. Sibling lines that share the banner
	// preset stay RefinedByBanner until they are measured themselves.
	RefinedByMeasuredLine Refinement = "measured-release-line"

	// RefinedByBanner: the preset is selected by a substring of the banner
	// before any version is parsed, so every release of the engine receives
	// the same set and no observation can be attributed to one line rather
	// than another.
	RefinedByBanner Refinement = "banner-substring"

	// NotRefined: the version is parsed and then discarded; the dialect
	// default is returned for every release.
	NotRefined Refinement = "dialect-default"
)

// Cell is one release line the capability matrix covers.
//
// Cells is the ONLY place a line is declared. Adding a release line is one
// literal below and no code change anywhere else: the probe reads the line to
// match a live server, the preset to compare against, and the refinement to
// decide whether an observation can be attributed to this line at all.
type Cell struct {
	// Dialect is the normalized platform dialect this line belongs to.
	Dialect string

	// Line is the release line in the numbering the CORRECTED version parse
	// produces (see version.go), not the vendor's marketing name. A server
	// matches when its parsed version begins with these components, so "17"
	// matches every PostgreSQL 17.x and "10.11" matches only MariaDB 10.11.x.
	Line string

	// Label is the line's human name where it differs from Line, for example
	// "SQL Server 2025" for line "17.0". Empty means Line reads well enough.
	Label string

	// Preset is the capability preset this line claims, or nil when Ptah has
	// no measured preset for the line yet.
	//
	// A nil Preset is the declared gap that issue #916 is about, and it is
	// what makes "adding a cell and adding a preset entry are the same
	// change" enforceable: the probe refuses to report success against a
	// server on a nil-preset line, naming the line instead. Filling this in
	// is what promotes a line to measured.
	Preset func() capability.Capabilities

	// PresetName names Preset for the report. It is written out rather than
	// recovered by comparing sets, because MySQLLegacy and MariaDBLegacy are
	// byte-identical and a set comparison would label MariaDB rows MySQL.
	PresetName string

	// Refinement says how the preset is reached. RefinedByBanner and
	// NotRefined make every capability row on this line UNDECIDABLE: the
	// observation is still taken and printed, but it cannot be credited to
	// this line rather than to the line's siblings, which receive the
	// identical set. RefinedByMeasuredLine records the direct live evidence
	// that makes one otherwise banner-selected line attributable.
	Refinement Refinement

	// Support is what Ptah promises about this line, in the vocabulary
	// [capability.SupportLevel] defines. It answers a different question from
	// Refinement: Refinement says how a capability preset is REACHED, Support
	// says how much testing stands behind it, and the two are independent —
	// ClickHouse 26.7 is best-effort and still reached by version.
	//
	// [capability.BestEffort] is reachable two ways, and they mean the same
	// thing from opposite directions: declared here for a line this repository
	// covers but does not exercise, and resolved at runtime for a server whose
	// version falls on no line at all. Either way nothing measured it, and
	// either way nothing refuses it.
	//
	// [capability.KnownIncompatible] is declarable and no line carries it,
	// because no concrete technical incompatibility has been found — an
	// upstream end-of-life date is explicitly not one.
	//
	// The census in cells_test.go requires a valid level on every cell AND
	// checks it against what actually runs, so a line added without a level
	// fails the build rather than reading as certified, and a line claiming
	// certified that no job exercises fails too.
	Support capability.SupportLevel

	// Image reproduces the line locally, empty when there is no container for
	// it. When ResolveNewestPatch is true, its tag is a release-line selector
	// rather than a registry tag: the CI driver resolves the newest concrete
	// patch before invoking Docker.
	Image string

	// Unprobed declares a line this repository keeps describing and stops
	// exercising, carrying the reason. A cell with a reason here is skipped
	// however complete the rest of its declaration is, and keeps its Image so
	// the container the line ran on is still recorded.
	//
	// It exists because "no container is declared for this line" and "the
	// container is declared and deliberately not started" read identically
	// once the Image is deleted, and they are opposite claims to a reader of
	// the support matrix. Upstream end of life is the usual case: the vendor
	// stops patching a line, Ptah stops spending a probe job on it, and the
	// line keeps working on a best-effort basis. A line the vendor still
	// supports can also be declared best-effort by decision, for a release kind
	// with a short support window, and the reason says so. Either way what
	// Ptah promises drops; nothing refuses a server.
	//
	// A line with a reason here therefore declares [capability.BestEffort].
	// The census in cells_test.go holds that in both directions, because a
	// level claiming testing that nothing exercises is the defect the
	// vocabulary exists to prevent.
	Unprobed string

	// ResolveNewestPatch selects registries that do not publish a floating tag
	// for a release line. The current implementation supports Docker Hub and
	// requires Image's tag to equal Line, so the declaration cannot quietly
	// freeze one patch while claiming that it follows the line.
	ResolveNewestPatch bool

	// Understates names capability keys whose preset deliberately claims less
	// than the server does, with the reason, so a measured difference reads as
	// a decision rather than a defect.
	//
	// The declaration is honored in one direction only: the probe still fails
	// on a preset that claims MORE than the server does, whatever is written
	// here. Understating costs a capability; overstating costs correctness.
	Understates map[capability.Capability]string

	// CompiledIn declares a line whose engine ships inside Ptah, so no
	// container starts it and none is missing.
	//
	// It exists because "no image" and "no image needed" read identically in a
	// declaration and mean opposite things to a reader of the support matrix.
	// SQLite is the only such line: the engine is the amalgamation pinned in
	// go.mod, the probe opens an in-memory database, and a cell that reported
	// a missing container would be naming a gap nobody can close.
	CompiledIn bool

	// Provision names the repository action under .github/actions that starts
	// this line's server, for an image a plain docker run cannot start. Empty
	// means the cell's own docker run arguments start it.
	//
	// The Oracle 19c image is the case: it is pulled after a registry login,
	// and it creates its database on the first start, which takes 12 to 14
	// minutes, so the action restores a cached database directory instead and
	// sets the passwords again. Image still names the image, so the line is
	// reproducible by hand, and the cell's docker run arguments still start it,
	// slowly, for someone who holds a login.
	Provision string

	// Note records why a line is shaped the way it is: a missing preset, a
	// missing server, a version axis that does not exist.
	Note string
}

// Match reports whether a parsed server version falls on this cell's line.
// The comparison is component-wise on the dotted line, so "17" accepts every
// 17.x and "10.11" accepts only 10.11.x.
func (c Cell) Match(v Version) bool {
	want := strings.Split(c.Line, ".")
	got := v.Components()
	if len(want) > len(got) {
		return false
	}
	for i, component := range want {
		if got[i] != component {
			return false
		}
	}
	return true
}

// Measured reports whether the line claims a capability preset at all.
func (c Cell) Measured() bool {
	return c.Preset != nil
}

// String renders the cell as "dialect line" plus its label.
func (c Cell) String() string {
	if c.Label == "" {
		return c.Dialect + " " + c.Line
	}
	return fmt.Sprintf("%s %s (%s)", c.Dialect, c.Line, c.Label)
}

// Cells is the capability matrix: every release line Ptah covers, in one
// place. Release strings shared with the version resolver are named once in
// internal/capabilityline and referenced here; this slice remains the only
// declaration of which lines are matrix cells.
//
// The lines are the vendor-supported ones, checked against the vendors on
// 2026-08-09, plus any line whose preset Ptah still ships — a preset with no
// cell is a claim nothing in this repository can measure — plus any line this
// repository's own docker-compose.yaml or integration workflow starts. That
// last source is not decoration: a container CI runs and the matrix does not
// declare is a server whose preset nothing here can describe, and cells_test.go
// derives the check from those two files rather than from a list somebody has
// to remember to edit.
//
// Five presets still have no cell, and each absence is deliberate:
//
//   - MySQLLegacy, MySQL8016 and MySQL8019 describe the MySQL 8.0 line, which
//     left vendor support on 2026-04-30 and is not one line in any case: the
//     three presets split it at 8.0.16 and 8.0.19, so a single "8.0" cell
//     could not name one preset. Giving them cells means three cells keyed on
//     the patch component, which the Line matcher already supports.
//   - MariaDBLegacy describes MariaDB before 10.2, whose newest release left
//     support in 2022.
//
// MariaDB 10.6 left community support on 2026-07-06 and is absent for that
// reason alone.
//
// A nil Preset is a line the matrix wants and Ptah has not measured. Those are
// the cells PRs bumping a container tag are waiting on, and probing a server
// on one of them fails rather than reporting a green row against a preset
// chosen by saturation.
//
// # Assigning Support
//
// The rubric has two inputs and no calendar arithmetic of its own:
//
//  1. does anything in this repository's continuous integration exercise the
//     line, and
//  2. does the vendor still support it.
//
// Both yes is [capability.Certified]. Exercised but upstream end-of-life is
// [capability.LegacyTested] — kept on purpose as a regression sentinel, and
// saying so is the difference between a deliberate choice and an oversight
// nobody noticed. Not exercised is [capability.BestEffort], whatever the
// vendor says, because certification is a claim about testing and an untested
// line has none to make.
//
// Input 1 is not a synonym for "has a matrix cell", which is why the levels
// below are not uniform per engine. Three mechanisms exercise a line:
//
//  1. the capability probe the tiered workflows fan out over;
//  2. the integration suite, counting both the services
//     .github/workflows/go-integration-tests.yml declares and the databases
//     its steps start with `docker run` — CockroachDB and YugabyteDB are
//     reachable only the second way;
//  3. the engine compiled into the binary under test, which is SQLite and
//     nothing else: it needs no container, so every `go test ./...` run
//     exercises it. That is why sqlite-3 is certified with no image and no
//     service anywhere.
//
// Which cells each mechanism reaches is derived by
// TestCells_CertificationMatchesWhatContinuousIntegrationRuns. Keep no census
// in this comment: a launch recipe can change the answer without touching this
// declaration, which is exactly how the documentation acquired a stale list.
// Calling an unexercised line certified remains the false claim this vocabulary
// exists to make impossible.
//
// The upstream half was checked against the vendors on 2026-08-16, and each
// verdict is recorded where it is not the obvious one. What that check may NOT
// do is remove a line: an upstream end-of-life date moves a cell from certified
// to legacy-tested and nothing else. Ptah does not refuse a server because its
// vendor stopped shipping patches, and no code in this repository reads Support
// to decide whether an operation may proceed.
//
// Refreshing the upstream half is a scheduled reading of the vendor pages named
// in the comments below, not a computation: several vendors publish a duration
// ("supported for a year after release", "three latest stable releases")
// rather than a date, so a line's status can change without any date passing.
var Cells = []Cell{
	// PostgreSQL: five supported majors (postgresql.org/support/versioning,
	// read 2026-08-09 — 18.4, 17.10, 16.14, 15.18, 14.23; the project does not
	// use the term LTS). The 15 and 16 membership grammars differ. 14 has its own
	// preset because UNIQUE ... NULLS [NOT] DISTINCT arrived in 15.
	//
	// Re-read 2026-11-20: 19 was released on 2026-11-19, the Supported column
	// reads Yes for 19, 18, 17, 16 and 15, and 14's final release was
	// 2026-11-12.
	{
		Dialect: platform.Postgres, Line: "19",
		Preset: capability.Postgres18, PresetName: "Postgres18",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "postgres:19",
		Note: "PostgreSQL 19 was released on 2026-11-19, and the integration suite runs it: the " +
			"suite follows the newest line, and 18 and older stay certified through the probe. " +
			"Measured on 19.0 against Postgres18 by probe run 44785250174: 155 rows, 131 agreements, " +
			"0 disagreements, and the cell's floor of 131 met, so the line has no preset of its own",
	},
	{
		Dialect: platform.Postgres, Line: "18",
		Preset: capability.Postgres18, PresetName: "Postgres18",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "postgres:18",
		Note: "measured live on PostgreSQL 18.4 in capability-matrix run 32948628838: 52 rows, of " +
			"which 45 agree, 6 are undecidable and one disagreed with Postgres17 -- " +
			"named_not_null_constraints, which the server does and 17 does not. Postgres18 is " +
			"Postgres17 plus that key, so the line now agrees on every decided row",
	},
	{
		Dialect: platform.Postgres, Line: "17",
		Preset: capability.Postgres17, PresetName: "Postgres17",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "postgres:17",
	},
	{
		Dialect: platform.Postgres, Line: "16",
		Preset: capability.Postgres16, PresetName: "Postgres16",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "postgres:16",
	},
	{
		Dialect: platform.Postgres, Line: "15",
		Preset: capability.Postgres15, PresetName: "Postgres15",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "postgres:15",
	},
	{
		Dialect: platform.Postgres, Line: "14",
		Preset: capability.Postgres14, PresetName: "Postgres14",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "postgres:14",
		Unprobed: "upstream support ended on 2026-11-12 (endoflife.date/postgresql)",
		Note: "upstream support ended 2026-11-12, and the integration suite starts PostgreSQL 19 " +
			"rather than this line, so it declares best-effort and no probe job is spent on it. The " +
			"preset stands on the last live measurement, taken on 14.24 by probe run 43210830235: " +
			"149 rows, 127 agreements, 0 disagreements, and the cell's floor of 127 met against " +
			"Postgres14. The line took Postgres16 until the probe measured " +
			"unique_nulls_distinct_clause: the clause arrived in PostgreSQL 15, so 14 answered " +
			"`preset says true, server does false` and has a preset of its own that differs from " +
			"Postgres16 in that one key (stokaro/ptah#2820). A server on this line is operated " +
			"exactly as any other, and what it loses is the guarantee -- nothing here measures it " +
			"against the code as that moves",
	},
	{
		Dialect: platform.Postgres, Line: "13",
		Preset: capability.Postgres13, PresetName: "Postgres13",
		Refinement: RefinedByVersion, Support: capability.LegacyTested, Image: "postgres:13",
		Note: "past its final vendor release (2025-11-13, Supported=No on " +
			"postgresql.org/support/versioning), and kept because Ptah still ships a Postgres13 preset " +
			"and a preset with no cell is a claim nothing can measure. PostgreSQL 12 is outside " +
			"the measurement matrix and has its own conservative fallback preset",
	},

	// MySQL: the two LTS lines (endoflife.date/api/mysql.json, read
	// 2026-08-09 — 9.7 latest 9.7.2 EOL 2034-04-21, 8.4 latest 8.4.11 EOL
	// 2032-04-30; both flagged LTS), plus the innovation line this repository
	// starts.
	//
	// Re-read 2026-08-16 against the vendor rather than the aggregator:
	// Oracle's Lifetime Support chart carries MySQL Database rows for 8.4
	// (Premier Apr 2029, Extended Apr 2032) and 9.7 (Premier Apr 2031,
	// Extended Apr 2034), and none for 26.7. That absence is the versioning
	// change, not a gap: MySQL moved to calendar versioning after 9.7, and
	// dev.mysql.com's release documentation states that innovation releases
	// are "supported until the next Innovation release" while an LTS series
	// follows the Lifetime Support Policy. All three lines are supported today
	// and 26.7 is the one whose window closes without a published date.
	//
	// Re-read 2026-10-27: endoflife.date reports 26.7 past end of life on
	// 2026-10-20, the day 26.10 was released.
	//
	// Re-read 2026-11-02: 26.10 is supported (latest 26.10.0, not LTS), and the
	// integration suite and docker-compose.yaml start it in place of 26.7. An
	// innovation line is supported only until the next one, so the suite
	// follows the innovation track rather than settling on 9.7: it is the
	// suite's only MySQL server, and the newest one is where a server change
	// first shows. 9.7 and 8.4 stay certified through the probe. 26.7 keeps its
	// cell at best-effort: nothing here starts it.
	//
	// The suite follows the innovation track until the next LTS line, 28.4,
	// and then settles on it. Until then each innovation release is a bump by
	// hand, because eol-check only lowers the old line's level: a cell and a
	// capabilityline constant for the new line, the images in the integration
	// workflow, docker-compose.yaml and the integration tests that start MySQL
	// themselves, the saturation rows, a /capability-matrix run that measures
	// the line, and capability-status.md rewritten with capmatrix status from
	// a run over every runnable cell.
	{
		Dialect: platform.MySQL, Line: capabilityline.MySQL2610,
		Preset: capability.MySQL84, PresetName: "MySQL84",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mysql:26.10",
		Note: "certified because .github/workflows/go-integration-tests.yml starts this server, which " +
			"is what the level asserts. Measured on 26.10.0 by probe run 41387220652: 147 rows, 97 " +
			"agreements, 0 disagreements, and this cell's floor of 97 met, which is what says MySQL84 " +
			"is right for 26.10 rather than assumed. capabilityline names 26.10 as the newest measured " +
			"line on the strength of that measurement",
	},
	{
		Dialect: platform.MySQL, Line: capabilityline.MySQL267,
		Preset: capability.MySQL84, PresetName: "MySQL84",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "mysql:26.7",
		Unprobed: "upstream support ended on 2026-10-20 (endoflife.date/mysql)",
		Note: "upstream support ended 2026-10-20, and the integration suite starts 26.10 rather than " +
			"this line, so it declares best-effort and no probe job is spent on it. The preset stands " +
			"on the last live measurement, taken on MySQL 26.7.0 in capability-matrix run 31615442780: " +
			"all 24 observable rows agree with MySQL84. A server on this line is operated exactly as " +
			"any other, and what it loses is the guarantee -- nothing here measures it against the code " +
			"as that moves",
	},
	{
		Dialect: platform.MySQL, Line: capabilityline.MySQL9,
		Preset: capability.MySQL84, PresetName: "MySQL84",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mysql:9.7",
	},
	{
		Dialect: platform.MySQL, Line: capabilityline.MySQL8,
		Preset: capability.MySQL84, PresetName: "MySQL84",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mysql:8.4",
	},

	// MariaDB: the maintained LTS lines (mariadb.org/about/maintenance-policy,
	// read 2026-08-09 — 11.8 EOL 2028-06-04, 11.4 EOL 2029-05-29, 10.11 EOL
	// 2028-02-16) plus 12.3, which the vendor KB names as the latest
	// long-term stable series.
	//
	// Re-read 2026-08-16: the maintenance table gives community end dates
	// 12.3 → 2029-06-12, 11.8 → 2028-06-04, 11.4 → 2029-05-29 and
	// 10.11 → 2028-02-16, so all four stay certified. Two cautions for whoever
	// refreshes this. MariaDB's own downloads REST API reports 11.8's EOL as
	// 2030-02-13, disagreeing with the maintenance table it agrees with on
	// every other line; and the policy's footnote keeps critical and security
	// SOURCE releases flowing for two years past the binary period, so a line
	// dropping off the table is not a line that stopped receiving fixes.
	{
		Dialect: platform.MariaDB, Line: capabilityline.MariaDB12,
		Preset: capability.MariaDB1011, PresetName: "MariaDB1011",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mariadb:12.3",
		Note: "measured live on MariaDB 12.3.2 in capability-matrix run 31615442780: all 23 observable " +
			"rows agree with MariaDB1011; role_management and sequences remain deliberately undecidable",
	},
	{
		Dialect: platform.MariaDB, Line: capabilityline.MariaDB11LTS,
		Preset: capability.MariaDB1011, PresetName: "MariaDB1011",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mariadb:11.8",
	},
	{
		Dialect: platform.MariaDB, Line: capabilityline.MariaDB114,
		Preset: capability.MariaDB1011, PresetName: "MariaDB1011",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mariadb:11.4",
	},
	{
		Dialect: platform.MariaDB, Line: capabilityline.MariaDB10,
		Preset: capability.MariaDB1011, PresetName: "MariaDB1011",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mariadb:10.11",
	},

	// ClickHouse has a ladder of three steps: CHECK GRANT and the workload
	// entities arrived in 24.11, 25.10 is the first release that evaluates the
	// null-safe comparison in a table's stored expressions, and 26.11 the
	// first that keeps a quoted not quoted in a stored definition. 24.10
	// receives ClickHouse24, 25.8 ClickHouse2411, every line from 26.3 to
	// 26.10 ClickHouse2510, and 26.11 and 26.12 ClickHouse2611.
	//
	// The vendor states a duration rather than a date (docs: three latest
	// stable releases are supported; LTS releases are supported for a year
	// after release), and the enumerated instance is the supported-versions
	// table in the ClickHouse repository's SECURITY.md. Read 2026-08-16 it
	// marks 26.7, 26.3 and 25.8 supported and every 24.* release unsupported,
	// which is the whole of the certified/legacy-tested split below. Because
	// the rule is a rolling window, a line leaves support when three newer
	// stable lines exist rather than on any date this comment could name.
	//
	// 26.12 is newer than that reading and is the line the integration workflow
	// starts. 26.11, 26.10 and 26.8 keep their cells and the probe fan-out runs
	// them. 26.9 and 26.7 keep their cells as best-effort, and 26.7 is the line the
	// ClickHouse dialect's behavior is recorded against --
	// engine/builtin/internal/dialects/clickhouse pins statement-level findings
	// to a live 26.7.3.19 throughout.
	{
		Dialect: platform.ClickHouse, Line: "26.12",
		Preset: capability.ClickHouse2611, PresetName: "ClickHouse2611",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "clickhouse/clickhouse-server:26.12",
		Note: "certified because .github/workflows/go-integration-tests.yml starts this server, which " +
			"is what the level asserts. Measured on 26.12.4.14 against ClickHouse2611: 167 rows, 107 " +
			"agreements, 0 disagreements, and this cell's floor of 107 met, which is what says the arm " +
			"the ClickHouse ladder gives every line from 26.11 is right for 26.12 rather than assumed. " +
			"capabilityline names 26.12 as the newest measured line on the strength of that measurement",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.11",
		Preset: capability.ClickHouse2611, PresetName: "ClickHouse2611",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "clickhouse/clickhouse-server:26.11",
		Note: "certified because the probe fan-out runs this line. Measured on 26.11.9.22 against " +
			"ClickHouse2611: 166 rows, 107 agreements, 0 disagreements, and this cell's floor of 107 met. " +
			"ClickHouse2611 differs from ClickHouse2510 in stored_quoted_not and refresh_dependency_database: 26.11.9 keeps `not` " +
			"quoted in a sorting key it reads back, where 26.10.23 stores the bare word and fails SHOW " +
			"CREATE TABLE",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.10",
		Preset: capability.ClickHouse2510, PresetName: "ClickHouse2510",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "clickhouse/clickhouse-server:26.10",
		Note: "certified because the probe fan-out runs this line. Measured on 26.10.3.7 against " +
			"ClickHouse2411: 149 rows, 99 agreements, 0 disagreements, and this cell's floor of 99 met. " +
			"ClickHouse2510 differs from that preset in stored_null_safe_comparison alone, which the " +
			"probe asks this line by creating a table that stores <=> and inserting a row",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.9",
		Preset: capability.ClickHouse2510, PresetName: "ClickHouse2510",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "clickhouse/clickhouse-server:26.9",
		Unprobed: "upstream support ended on 2026-12-19 (endoflife.date/clickhouse)",
		Note: "upstream support ended 2026-12-19, and the integration suite starts 26.12 and 24.10 " +
			"rather than this line, so it declares best-effort and no probe job is spent on it. The " +
			"preset stands on the last live measurement, taken on 26.9.59.12 by probe run 51178610133: " +
			"167 rows, 107 agreements, 0 disagreements, and the cell's floor of 107 met against " +
			"ClickHouse2510. A server on this line is operated exactly as any other, and what it loses " +
			"is the guarantee -- nothing here measures it against the code as that moves",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.8",
		Preset: capability.ClickHouse2510, PresetName: "ClickHouse2510",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "clickhouse/clickhouse-server:26.8",
		Note: "certified because the probe fan-out runs this line. Measured on 26.8.2.7 against " +
			"ClickHouse2411: 54 rows, 34 agreements, 0 disagreements, and this cell's floor of 34 met " +
			"(stokaro/ptah#2802). ClickHouse2510 differs from that preset in stored_null_safe_comparison " +
			"alone, which the probe asks this line by creating a table that stores <=> and inserting a row",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.7",
		Preset: capability.ClickHouse2510, PresetName: "ClickHouse2510",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "clickhouse/clickhouse-server:26.7",
		Unprobed: "upstream support ended on 2026-10-24 (endoflife.date/clickhouse)",
		Note: "upstream support ended 2026-10-24, and the integration suite starts 26.12 and 24.10 " +
			"rather than this line, so it declares best-effort and no probe job is spent on it. The " +
			"preset stands on the last live measurement, taken on 26.7.38.18 by probe run 41297894105: " +
			"147 rows, 97 agreements, 0 disagreements, and the cell's floor of 97 met against " +
			"ClickHouse2411. ClickHouse2510 differs from that preset in stored_null_safe_comparison " +
			"alone, which releases from 25.10 measure true. A server on this line is operated exactly " +
			"as any other, and what it loses is the guarantee -- nothing here measures it against the " +
			"code as that moves",
	},
	{
		Dialect: platform.ClickHouse, Line: "26.3",
		Preset: capability.ClickHouse2510, PresetName: "ClickHouse2510",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "clickhouse/clickhouse-server:26.3",
		Note: "a supported LTS line, which a probe job runs on the launch recipe's own docker arguments " +
			"(stokaro/ptah#916). Measured live against ClickHouse2411: 30 decided rows, zero mismatches. " +
			"ClickHouse2510 differs from that preset in stored_null_safe_comparison alone, and 26.3 " +
			"creates, fills and reads a table that stores <=>",
	},
	{
		Dialect: platform.ClickHouse, Line: "25.8",
		Preset: capability.ClickHouse2411, PresetName: "ClickHouse2411",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "clickhouse/clickhouse-server:25.8",
		Unprobed: "upstream support ended on 2026-08-29 (endoflife.date/clickhouse)",
		Note: "the shortest LTS window of the ClickHouse lines, and the first to close: upstream " +
			"support ended 2026-08-29, so the line declares best-effort and no probe job is spent " +
			"on it. The preset stands on the last live measurement, taken on the launch recipe's " +
			"own docker arguments (stokaro/ptah#916): 30 decided rows, zero mismatches against " +
			"ClickHouse2411. 25.8.33 accepts a table that stores <=> and refuses every row, so the " +
			"line stays below the 25.10 step. A server on this line is operated exactly as any other, " +
			"and what it loses is the guarantee -- nothing here measures it against the code as that moves",
	},
	{
		Dialect: platform.ClickHouse, Line: "24.10",
		Preset: capability.ClickHouse24, PresetName: "ClickHouse24",
		Refinement: RefinedByVersion, Support: capability.LegacyTested, Image: "clickhouse/clickhouse-server:24.10",
		Note: "SECURITY.md marks every 24.* release unsupported, and the line is kept " +
			"because it is the second ClickHouse service .github/workflows/go-integration-tests.yml " +
			"starts and the line the ClickHouse24 preset is named after; a live " +
			"clickhouse/clickhouse-server:24.10 reports 24.10.4.191",
	},

	// SQL Server lines are numbered by product version here, not by the
	// marketing year: the year is what the shared parseVersion reads out of
	// @@VERSION, and reading "2025" as a major version is the defect
	// version.go corrects.
	//
	// Microsoft Lifecycle, read 2026-08-16: 2025 (17.0) and 2022 (16.0) are in
	// mainstream support (ending 2031-01-06 and 2028-01-11), and 2019 (15.0)
	// is in extended support until 2030-01-08. Extended support is still
	// vendor support, so 15.0 is certified rather than legacy-tested — the
	// distinction this file draws is supported-or-not, not which phase.
	//
	// All three lines carry one preset, and the resolver still reads the
	// version: the three servers answered the probe's statement table
	// identically, so the ladder exists to say which line an observation was
	// taken on rather than to hand the lines different sets. MySQL 8.4, 9.7 and
	// 26.7 share MySQL84 the same way.
	{
		Dialect: platform.SQLServer, Line: "17.0", Label: "SQL Server 2025",
		Preset: capability.SQLServer2022, PresetName: "SQLServer2022",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mcr.microsoft.com/mssql/server:2025-latest",
		Note: "exercised twice: go-integration-tests.yml starts this image for the SQL Server scenarios, " +
			"and the capability probe has a SQL Server statement table. Measured live on 17.0.4075.5: 55 " +
			"rows, of which 48 agree, 0 disagree and 7 are undecidable. Two answers are worth the reading -- " +
			"CONSTRAINT ... NOT NULL is accepted and the name reaches no catalog, which is the PostgreSQL 17 " +
			"shape on a second engine, and DROP ... IF EXISTS is accepted while CREATE ... IF NOT EXISTS is " +
			"not T-SQL, so the two halves of object_existence_guards come apart (stokaro/ptah#3190)",
	},
	{
		Dialect: platform.SQLServer, Line: "16.0", Label: "SQL Server 2022",
		Preset: capability.SQLServer2022, PresetName: "SQLServer2022",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mcr.microsoft.com/mssql/server:2022-latest",
		Note: "in mainstream support until 2028-01-11, and exercised by the capability probe, which starts " +
			"this image and runs the SQL Server statement table against it. Measured live on 16.0.4275.2: " +
			"55 rows, 48 agreements, 0 disagreements, and every statement answered as 17.0.4075.5 answered " +
			"it (stokaro/ptah#3190)",
	},
	{
		Dialect: platform.SQLServer, Line: "15.0", Label: "SQL Server 2019",
		Preset: capability.SQLServer2022, PresetName: "SQLServer2022",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "mcr.microsoft.com/mssql/server:2019-latest",
		Note: "in extended support until 2030-01-08, and exercised by the capability probe on its own " +
			"server. Measured live on 15.0.4490.9: 55 rows, 48 agreements, 0 disagreements, and every " +
			"statement answered as 17.0.4075.5 answered it, which is what lets the oldest supported line " +
			"carry the same preset as the newest (stokaro/ptah#3190)",
	},

	// Oracle resolves through a version ladder of two steps. Every line below
	// was measured directly, statement by statement, against the image named
	// here. Of Oracle Database's releases, Ptah tests only the long-term ones,
	// 23 and 19c. Each starts its own server in the capability probe on every
	// run of the tiered workflows, and the tagged integration contour runs
	// against both: the 23 image on every shard (stokaro/ptah#1875), and 19c on
	// a leg of its own that runs the tests asking for an Oracle server
	// (stokaro/ptah#6609). The 21 line is an Innovation Release, so no job is
	// spent on it and it declares best-effort; its preset stands on the
	// measurement its note names.
	{
		Dialect: platform.Oracle, Line: "23",
		Preset: capability.Oracle23, PresetName: "Oracle23",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "gvenzl/oracle-free:slim",
		// Nothing is understated on this line any more. Four keys were, each a
		// renderer that had not been written rather than a statement the server
		// refuses (stokaro/ptah#1875). role_management and domain_types left the
		// list in stokaro/ptah#1920, and functions and procedures left it in the
		// same issue: the renderer emits CREATE OR REPLACE FUNCTION and
		// PROCEDURE, and the reader reads ALL_PROCEDURES, ALL_ARGUMENTS and
		// ALL_SOURCE, so both presets now say true for all four.
		Note: "exercised by the tagged integration contour, which starts this image and runs the " +
			"declaration-convergence round trip against it. Measured live on 23.26.2.0.0: every IF [NOT] EXISTS guard accepted -- and shown to be a " +
			"guard rather than a discarded clause, because the unguarded control answered ORA-00955 -- " +
			"CREATE DOMAIN usable as a column type and enforcing its own NOT NULL, and a CREATE TABLE " +
			"surviving ROLLBACK",
	},
	{
		Dialect: platform.Oracle, Line: "21",
		Preset: capability.Oracle21, PresetName: "Oracle21",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "gvenzl/oracle-xe:21-slim",
		Unprobed: "an Oracle Innovation Release, not a long-term release, with no extended support (stokaro/ptah#6600)",
		// Nothing is understated here either. CREATE DOMAIN is ORA-00901 on
		// this line, so that preset's false is a measurement rather than an
		// understatement, and the routine keys are true on both lines: the
		// header, ALL_PROCEDURES, ALL_ARGUMENTS and ALL_SOURCE answered
		// identically on 21.3.0.0.0 and on 23.26.2.0.0.
		Note: "an Innovation Release with no extended support, so it declares best-effort and no probe " +
			"job is spent on it. The preset stands on the last live measurement, taken on 21.3.0.0.0 by " +
			"probe run 44785250174: 155 rows, 114 agreements, 0 disagreements, and the cell's floor of 114 " +
			"met against Oracle21. Every IF [NOT] EXISTS guard is refused -- ORA-00922, ORA-00969 and " +
			"ORA-00933 -- while a bare CREATE TABLE in the same session is accepted, and there is no " +
			"BOOLEAN and no VECTOR type, both ORA-00902",
	},

	{
		Dialect: platform.Oracle, Line: "19", Label: "Oracle 19c",
		Preset: capability.Oracle19, PresetName: "Oracle19",
		Refinement: RefinedByVersion, Support: capability.Certified,
		Image:     "container-registry.oracle.com/database/enterprise:19.3.0.0",
		Provision: "oracle-19c-database",
		Note: "in premier support until 2029-12-31 and extended support until 2032-12-31. The only " +
			"19c image is Oracle's Enterprise Edition image behind a registry login, so the probe " +
			"and the integration leg start it through the oracle-19c-database action, which " +
			"restores a cached database directory. Measured on 19.3.0.0.0 by probe run 48062741454: " +
			"163 rows, 118 agreements, 0 disagreements, and the cell's floor of 118 met against " +
			"Oracle19. domain_types, drop_index_if_exists, object_existence_guards, " +
			"catalog_vector_info and catalog_schema_privileges agree at false, as Oracle21 declares " +
			"them. 19c also lacks the JSON column type 21 added, which no key carries (stokaro/ptah#6609)",
	},

	// CockroachDB resolves through a version ladder and both YugabyteDB lines
	// still reach their preset through a banner substring. Every line below is
	// backed by a direct live measurement, which makes the YugabyteDB
	// observations attributable despite that resolver mechanism.
	//
	// Vendor support, read 2026-08-16. CockroachDB's release-support policy
	// puts v26.2 in Maintenance Support to 2027-04-27 and v25.4 to 2027-05-03
	// on its LTS track; note the vendor's own releases index still lists lines
	// the policy page has already retired, so the policy page is the one to
	// read. YugabyteDB's release table gives 2026.1 (STS) maintenance to
	// 2027-06-29 and 2025.2 (LTS) to 2027-12-11 — the newer line is the
	// shorter track, so "newer" is not "supported longer" here.
	{
		Dialect: platform.CockroachDB, Line: capabilityline.CockroachDB264,
		Preset: capability.CockroachDB264, PresetName: "CockroachDB264",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "cockroachdb/cockroach:v26.4.3",
		Note: "measured live on CockroachDB CCL v26.4.3 in capability-matrix run 49950971939: " +
			"136 decidable rows agree with CockroachDB263, with 31 rows undecidable and no disagreements; " +
			"indexed_column_conversion, the one key that tells the two presets apart, was measured on 2026-12-26",
	},
	{
		Dialect: platform.CockroachDB, Line: capabilityline.CockroachDB263,
		Preset: capability.CockroachDB263, PresetName: "CockroachDB263",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "cockroachdb/cockroach:latest-v26.3",
		Note: "measured live on CockroachDB CCL v26.3.0: the first line that carries CREATE DOMAIN " +
			"(cockroachdb/cockroach#27796), so domain_types is true here and false on every line below " +
			"it; range_types stays false because cockroachdb/cockroach#27791 is still open",
	},
	{
		Dialect: platform.CockroachDB, Line: capabilityline.CockroachDB26,
		Preset: capability.CockroachDB26, PresetName: "CockroachDB26",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "cockroachdb/cockroach:latest-v26.2",
		Note: "measured live on CockroachDB CCL v26.2.5: role_management, row_level_security, " +
			"and sequences agree with CockroachDB26 after issue #1376; create_index_concurrently " +
			"remains false because the keyword is accepted inside a transaction",
	},
	{
		Dialect: platform.CockroachDB, Line: capabilityline.CockroachDB25,
		Preset: capability.CockroachDB25, PresetName: "CockroachDB25",
		Refinement: RefinedByVersion, Support: capability.Certified, Image: "cockroachdb/cockroach:latest-v25.4",
		Note: "measured live on CockroachDB CCL v25.4.5 in capability-matrix run 31615442780: " +
			"create_or_replace_trigger and drop_constraint_generic are unsupported on this line; " +
			"guarded DROP CONSTRAINT is therefore undecidable and the other 22 rows agree with CockroachDB25",
	},
	{
		Dialect: platform.YugabyteDB, Line: "2026.1",
		Preset: capability.YugabyteDB25, PresetName: "YugabyteDB25",
		Refinement: RefinedByMeasuredLine, Support: capability.Certified, Image: "yugabytedb/yugabyte:2026.1", ResolveNewestPatch: true,
		Note: "measured live on YugabyteDB 2026.1.0.0-b118: advisory_locks, " +
			"create_index_concurrently, and row_level_security agree with YugabyteDB25 after issue #1376; " +
			"drop_index_concurrently remains false because the server refuses that spelling. Probed again on " +
			"2026.1.2.0-b137 on 2026-09-26: 69 rows, 62 agree, 7 undecidable, none disagrees. Docker Hub " +
			"publishes no floating 2026.1 tag, so the CI driver resolves the newest numeric patch tag",
	},
	{
		Dialect: platform.YugabyteDB, Line: "2025.2",
		Preset: capability.YugabyteDB25, PresetName: "YugabyteDB25",
		Refinement: RefinedByMeasuredLine, Support: capability.Certified, Image: "yugabytedb/yugabyte:2025.2", ResolveNewestPatch: true,
		Note: "measured live on YugabyteDB v2025.2.5.2-b0 in capability-matrix run 31627407769, " +
			"job 94218797895: all 25 rows match YugabyteDB25 with zero mismatches. Docker Hub has no " +
			"floating line tag, so the CI driver resolves the newest numeric patch",
	},
	{
		Dialect: platform.YugabyteDB, Line: capabilityline.YugabyteDB2024,
		Preset: capability.YugabyteDB24, PresetName: "YugabyteDB24",
		Refinement: RefinedByVersion, Support: capability.BestEffort, Image: "yugabytedb/yugabyte:2024.2", ResolveNewestPatch: true,
		Unprobed: "upstream support ended on 2026-12-09 (docs.yugabyte.com/stable/releases/ybdb-releases)",
		Note: "the line below YugabyteDB's PostgreSQL 11 to 15 engine swap, which is what makes the " +
			"dialect's ladder one step long. Measured live on 2024.2.4.0-b89 and on 2024.2.10.0-b62, " +
			"which is the patch the CI driver resolves today, against 2025.1.0.0-b168 " +
			"and 2026.1.0.0-b118: `SELECT pg_advisory_lock(1)` answers `advisory locks are not yet " +
			"implemented` (SQLSTATE 0A000) here and succeeds on both newer lines, and " +
			"`CREATE OR REPLACE TRIGGER` is `syntax error at or near \"TRIGGER\"` here because the " +
			"spelling arrived in PostgreSQL 14. Every other registered key answers identically on all " +
			"three (stokaro/ptah#916). Docker Hub has no floating line tag, so the CI driver resolves " +
			"the newest numeric patch",
	},

	// SQLite is not a server line. Its version is whatever the driver pinned
	// in go.mod compiles in, so the cell matches any 3.x and the "line" is a
	// dependency bump rather than a release a vendor supports.
	//
	// The refinement is the ladder's, not the container's: the resolver reads
	// the version and picks SQLite324 below the 3.25 column rename step,
	// SQLite325 before the 3.26 foreign key rename step, SQLite352 below the
	// 3.53 NOT NULL step and SQLite3 above it.
	{
		Dialect: platform.SQLite, Line: "3",
		Preset: capability.SQLite3, PresetName: "SQLite3",
		Refinement: RefinedByVersion,
		Support:    capability.Certified,
		CompiledIn: true,
		Note: "no container, and none is missing: the engine is the modernc.org/sqlite amalgamation " +
			"pinned in go.mod, and the capability probe reaches it through an in-memory database. " +
			"Measured on 3.53.4: ALTER TABLE ... DROP CONSTRAINT removes a CHECK and is refused for a " +
			"UNIQUE, and a column declared XML accepts any text at all, so neither key can be decided " +
			"by whether a statement was accepted (stokaro/ptah#3191)",
	},
}

// PresetsWithoutCell names every capability preset Ptah ships that no cell
// claims, and why that absence is deliberate.
//
// It exists because the five absences above are otherwise indistinguishable
// from an oversight, and stokaro/ptah#1341 asks that a preset with no cell fail
// the build. Written as data rather than prose, the claim is checkable in both
// directions: a preset that loses its cell has to be added here with a reason,
// and an entry here that a cell does claim, or that names a preset the
// capability package no longer ships, fails too.
var PresetsWithoutCell = map[string]string{
	"Postgres12": "the release is outside upstream support and has no measured cell; the fallback disables " +
		"ALTER COLUMN DROP EXPRESSION, which the PostgreSQL 13 release notes identify as new",
	"CockroachDB23": "is the conservative historical preset below the maintained 25.x and 26.x lines; " +
		"the matrix tests the vendor-supported lines through CockroachDB25 and CockroachDB26",
	"MySQLLegacy": "describes MySQL before 8.0.13, which left vendor support on 2026-04-30; the 8.0 line " +
		"is six presets split at 8.0.13, 8.0.16, 8.0.19, 8.0.20 and 8.0.29, so no single 8.0 cell could name one of them",
	"MySQL8013": "describes MySQL 8.0.13 to 8.0.15, inside the out-of-support 8.0 line. The split is where " +
		"information_schema.VIEW_TABLE_USAGE arrived, which is below the 8.0.16 CHECK-enforcement step rather " +
		"than at its edge (stokaro/ptah#916)",
	"MySQL8016": "describes MySQL 8.0.16 to 8.0.18, inside the out-of-support 8.0 line",
	"MySQL8019": "describes MySQL 8.0.19, inside the out-of-support 8.0 line",
	"MySQL8020": "describes MySQL 8.0.20 to 8.0.28, inside the out-of-support 8.0 line. The split is where the " +
		"global SHOW_ROUTINE privilege arrived (stokaro/ptah#916)",
	"MySQL8029": "describes MySQL 8.0.29 to 8.1, inside the out-of-support 8.0 line and the 8.1 innovation " +
		"release. The split is where a column placed before existing ones became an instant change: measured, " +
		"8.0.28 refuses ADD COLUMN ... FIRST with ALGORITHM=INSTANT and 8.0.29 accepts it",
	"MySQL82": "describes MySQL 8.2 and 8.3, innovation releases out of support. The split is where a routine " +
		"written in JavaScript is stored: measured, 8.1.0 refuses CREATE FUNCTION ... LANGUAGE JAVASCRIPT with " +
		"Error 6001 and 8.2.0 stores it",
	"SQLite324": "describes SQLite below 3.25, which has no ALTER TABLE ... RENAME COLUMN. The engine " +
		"Ptah links is pinned far above that floor, so no cell can name this preset: it exists for an " +
		"offline render pinned with --server-version at an older consumer (stokaro/ptah#916)",
	"SQLite325": "describes SQLite 3.25, where a table rename with foreign-key enforcement off leaves references " +
		"to the original name. Ptah's linked engine is much newer, so this preset is only for pinned offline renders",
	"SQLite352": "describes SQLite 3.26 through 3.52, which has no ALTER TABLE ... ALTER COLUMN ... SET NOT " +
		"NULL or DROP NOT NULL. The engine Ptah links is pinned above that step, so no cell can name this " +
		"preset: it exists for an offline render pinned with --server-version at an older consumer",
	"MariaDB102": "describes MariaDB 10.2 and 10.3, whose newest release left support in 2023. The split is " +
		"where a column placed before existing ones became an instant change: measured, 10.3.39 refuses ADD " +
		"COLUMN ... FIRST with ALGORITHM=INSTANT and 10.4.34 accepts it",
	"MariaDBLegacy": "describes MariaDB before 10.2, whose newest release left support in 2022; it is the " +
		"conservative floor ForServerVersion assigns to such a server rather than a line anybody runs",
}

// CellFor returns the matrix cell a live server falls on.
//
// A server with no cell is a failure and not a default: it is a release line
// the matrix does not cover, which is precisely the missing-cell signal issue
// #916 asks for. Returning some neighboring cell would report a green matrix
// for a line nobody declared.
func CellFor(dialect string, v Version) (Cell, bool) {
	normalized := platform.NormalizeDialect(dialect)
	for _, cell := range Cells {
		if cell.Dialect == normalized && cell.Match(v) {
			return cell, true
		}
	}
	return Cell{}, false
}
