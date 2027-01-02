//go:build integration

package migrateapply_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasreference"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A team that moves from the community binary to Ptah, or back, points the
// next program at the database the last one migrated. Both have to continue
// one atlas_schema_revisions table through the plain URL an operator hands
// them. Two engine properties decide that, and only a server shows them:
//
//   - On PostgreSQL the community binary keeps its table in a schema named
//     atlas_schema_revisions. A run that kept it in the connection's schema
//     would read the other's database as never migrated.
//   - On MySQL and MariaDB the two programs create the table with different
//     column types, and the community binary's apply alters the table Ptah
//     created.

const (
	historyFirst  = "20260101000000"
	historySecond = "20260101000001"
	historyThird  = "20260101000002"
)

// historyEngine is a server both programs keep a revision table on.
type historyEngine struct {
	name   string
	engine dbtarget.Engine
	// revisions names the table as a statement on the connection reads it.
	revisions string
	// schema is the SQL for the schema that holds the table.
	schema string
	// columnType is the information_schema column that spells a column's type.
	columnType string
	// altered are the columns of the table Ptah created that the community
	// binary's apply gives another type, also when it has no file to run.
	altered []string
}

func historyEngines() []historyEngine {
	return append([]historyEngine{{
		name: "PostgreSQL", engine: dbtarget.PostgreSQL,
		revisions: "atlas_schema_revisions.atlas_schema_revisions",
		schema:    "'atlas_schema_revisions'", columnType: "udt_name",
	}}, mysqlHistoryEngines()...)
}

// mysqlHistoryEngines are the engines on which the two programs create the
// table with different column types.
func mysqlHistoryEngines() []historyEngine {
	return []historyEngine{
		{
			name: "MySQL", engine: dbtarget.MySQL,
			revisions: "atlas_schema_revisions",
			schema:    "DATABASE()", columnType: "column_type",
			altered: []string{"description", "type"},
		},
		{
			name: "MariaDB", engine: dbtarget.MariaDB,
			revisions: "atlas_schema_revisions",
			schema:    "DATABASE()", columnType: "column_type",
			altered: []string{"description", "type"},
		},
	}
}

// historyProgram is a program of Ptah that keeps an Atlas history. {dir} and
// {url} stand for the migration directory and the database.
type historyProgram struct {
	name   string
	target clirun.Target
	apply  []string
	status []string
	// pending and current are what status prints, with {version} for the
	// version the database is at, when one file waits and when none does.
	pending []string
	current []string
	// idle is what apply prints with no file to run.
	idle string
}

func historyPrograms() []historyProgram {
	native := func(verb string) []string {
		return []string{
			"migrations", verb, "--migrations-dir", "{dir}", "--dir-format", "atlas",
			"--revision-format", "atlas", "--db-url", "{url}",
		}
	}
	return []historyProgram{
		{
			name: "ptah", target: clirun.Ptah,
			apply:   native("up"),
			status:  append(native("status"), "--format=json"),
			pending: []string{`"current_version": {version}`, `"has_pending_changes": true`},
			current: []string{`"current_version": {version}`, `"pending_migrations": []`},
			idle:    "Pending migrations: 0",
		},
		{
			name: "ptah-compat", target: clirun.Compat,
			apply:   referenceApplyArgs,
			status:  referenceStatusArgs,
			pending: referencePending,
			current: referenceCurrent,
			idle:    referenceIdle,
		},
	}
}

// referenceIdle is what the community binary's apply prints with no file to
// run.
const referenceIdle = "No migration files to execute"

// The community binary's spelling of the two verbs, and what its status
// prints. ptah-compat shares both.
var (
	referenceApplyArgs  = []string{"migrate", "apply", "--dir", "file://{dir}", "--url", "{url}"}
	referenceStatusArgs = []string{"migrate", "status", "--dir", "file://{dir}", "--url", "{url}"}
	referencePending    = []string{"Migration Status: PENDING", "Current Version: {version}", "Pending Files:   1"}
	referenceCurrent    = []string{"Migration Status: OK", "Current Version: {version}", "Pending Files:   0"}
)

// historyRevision is a row of the revision table: the version, and the
// program that applied it.
type historyRevision struct {
	Version  string
	Operator string
}

// historyDatabase is a database of the test's own, with the address both
// programs take.
type historyDatabase struct {
	engine historyEngine
	conn   *dbschema.DatabaseConnection
	url    string
}

func newHistoryDatabase(c *qt.C, engine historyEngine) historyDatabase {
	c.Helper()
	address := dbtarget.Scratch(c, engine.engine)
	conn, err := dbschema.ConnectToDatabase(c.Context(), address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return historyDatabase{engine: engine, conn: conn, url: plainURL(c, address)}
}

// plainURL is address in the URL form the community binary reads. Only the
// MySQL family has another: user:password@tcp(host:port)/name.
func plainURL(c *qt.C, address string) string {
	c.Helper()
	if !strings.Contains(address, "@tcp(") {
		return address
	}
	parsed, err := atlasurl.ParseMySQLURL(address)
	c.Assert(err, qt.IsNil)
	return parsed.URL().String()
}

// revisions reads the table, in version order.
func (d historyDatabase) revisions(c *qt.C) []historyRevision {
	c.Helper()
	rows, err := d.conn.QueryContext(c.Context(),
		"SELECT version, operator_version FROM "+d.engine.revisions+" ORDER BY version")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var revisions []historyRevision
	for rows.Next() {
		var revision historyRevision
		c.Assert(rows.Scan(&revision.Version, &revision.Operator), qt.IsNil)
		revisions = append(revisions, revision)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return revisions
}

// columns reads the type of each column of the table.
func (d historyDatabase) columns(c *qt.C) map[string]string {
	c.Helper()
	rows, err := d.conn.QueryContext(c.Context(), "SELECT column_name, "+d.engine.columnType+
		" FROM information_schema.columns WHERE table_name = 'atlas_schema_revisions' AND table_schema = "+d.engine.schema)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	columns := make(map[string]string)
	for rows.Next() {
		var name, columnType string
		c.Assert(rows.Scan(&name, &columnType), qt.IsNil)
		columns[name] = columnType
	}
	c.Assert(rows.Err(), qt.IsNil)
	return columns
}

// changedColumns are the columns whose type differs, sorted.
func changedColumns(before, after map[string]string) []string {
	var changed []string
	for name, held := range before {
		if after[name] != held {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed
}

// fill puts the directory and the database into the arguments of a verb.
func (d historyDatabase) fill(args []string, dir string) []string {
	filled := make([]string, len(args))
	for i, arg := range args {
		filled[i] = strings.NewReplacer("{dir}", dir, "{url}", d.url).Replace(arg)
	}
	return filled
}

// run runs one verb of a program over the directory and the database, and
// checks that it ends with success and prints every wanted text.
func (d historyDatabase) run(c *qt.C, binary string, args []string, dir, version string, want ...string) {
	c.Helper()
	result := runCommand(c, binary, d.fill(args, dir)...)
	c.Assert(result.code, qt.Equals, 0, qt.Commentf("%s %v\n%s", binary, args, result.output))
	for _, text := range want {
		c.Assert(result.output, qt.Contains, strings.ReplaceAll(text, "{version}", version),
			qt.Commentf("%s %v", binary, args))
	}
}

// historyDirs writes the directory as it stands with one, two and three
// migrations. Each creates a table, so a program that missed the history and
// ran an applied file again would fail on the table it finds.
func historyDirs(c *qt.C, reference string) (first, second, third string) {
	c.Helper()
	files := make(map[string]string)
	dirs := make([]string, 0, 3)
	for _, version := range []string{historyFirst, historySecond, historyThird} {
		files[version+"_step.sql"] = "CREATE TABLE history_" + version + " (id integer PRIMARY KEY);\n"
		dirs = append(dirs, writeReferenceMigrationDir(c, reference, files))
	}
	return dirs[0], dirs[1], dirs[2]
}

// TestReferenceContinuesAPtahHistory is the move to the community binary and
// back. Ptah writes the first revision, the community binary reads it as
// applied and runs the second file alone, and Ptah then reads the table the
// community binary altered and runs the third file alone.
func TestReferenceContinuesAPtahHistory(t *testing.T) {
	reference := atlasreference.Require(t)
	for _, engine := range historyEngines() {
		for _, program := range historyPrograms() {
			t.Run(engine.name+"/"+program.name, func(t *testing.T) {
				c := qt.New(t)
				ptah := clirun.Build(c, program.target)
				first, second, third := historyDirs(c, reference)
				db := newHistoryDatabase(c, engine)

				db.run(c, ptah, program.apply, first, historyFirst)
				created := db.columns(c)

				db.run(c, reference, referenceApplyArgs, first, historyFirst, referenceIdle)
				c.Assert(changedColumns(created, db.columns(c)), qt.DeepEquals, engine.altered)
				db.run(c, reference, referenceStatusArgs, second, historyFirst, referencePending...)
				db.run(c, reference, referenceApplyArgs, second, historySecond, "(1 migrations in total)")
				db.run(c, reference, referenceStatusArgs, second, historySecond, referenceCurrent...)

				db.run(c, ptah, program.status, third, historySecond, program.pending...)
				db.run(c, ptah, program.apply, third, historyThird)
				db.run(c, ptah, program.status, third, historyThird, program.current...)

				c.Assert(db.revisions(c), qt.DeepEquals, []historyRevision{
					{Version: historyFirst, Operator: "Ptah"},
					{Version: historySecond, Operator: atlasreference.OperatorVersion},
					{Version: historyThird, Operator: "Ptah"},
				})
			})
		}
	}
}

// TestPtahContinuesAReferenceHistory is the move to Ptah and back. The
// community binary writes the first revision, Ptah reads it as applied and
// runs the second file alone, and the community binary then does the same with
// the third.
func TestPtahContinuesAReferenceHistory(t *testing.T) {
	reference := atlasreference.Require(t)
	for _, engine := range historyEngines() {
		for _, program := range historyPrograms() {
			t.Run(engine.name+"/"+program.name, func(t *testing.T) {
				c := qt.New(t)
				ptah := clirun.Build(c, program.target)
				first, second, third := historyDirs(c, reference)
				db := newHistoryDatabase(c, engine)

				db.run(c, reference, referenceApplyArgs, first, historyFirst)

				db.run(c, ptah, program.apply, first, historyFirst, program.idle)
				db.run(c, ptah, program.status, second, historyFirst, program.pending...)
				db.run(c, ptah, program.apply, second, historySecond)
				db.run(c, ptah, program.status, second, historySecond, program.current...)

				db.run(c, reference, referenceStatusArgs, third, historySecond, referencePending...)
				db.run(c, reference, referenceApplyArgs, third, historyThird, "(1 migrations in total)")
				db.run(c, reference, referenceStatusArgs, third, historyThird, referenceCurrent...)

				c.Assert(db.revisions(c), qt.DeepEquals, []historyRevision{
					{Version: historyFirst, Operator: atlasreference.OperatorVersion},
					{Version: historySecond, Operator: "Ptah"},
					{Version: historyThird, Operator: atlasreference.OperatorVersion},
				})
			})
		}
	}
}

// partialHistoryBody fails at its second statement while another table holds
// that name.
const partialHistoryBody = partialProgressBody + `
CREATE TABLE third_success (id INTEGER PRIMARY KEY);
`

// TestReferencePartialHistoryResumes lets one program fail halfway through a
// file under --tx-mode none and the other finish it, on the engines where the
// two programs give the revision table different column types. The row names
// the statement that failed and the hash of the one that ran, which the other
// program reads to start after it: a reader that started again would fail on
// the table the first statement created.
func TestReferencePartialHistoryResumes(t *testing.T) {
	reference := atlasreference.Require(t)
	compat := clirun.Build(qt.New(t), clirun.Compat)
	tests := []struct {
		name            string
		writer          string
		reader          string
		wantInterrupted string
		wantFinished    string
	}{
		{
			name:            "ptah-compat to Atlas",
			writer:          compat,
			reader:          reference,
			wantInterrupted: "Ptah",
			wantFinished:    atlasreference.OperatorVersion,
		},
		{
			name:            "Atlas to ptah-compat",
			writer:          reference,
			reader:          compat,
			wantInterrupted: atlasreference.OperatorVersion,
			wantFinished:    "Ptah",
		},
	}
	for _, engine := range mysqlHistoryEngines() {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				dir := writeReferenceMigrationDir(c, reference, map[string]string{
					partialProgressVersion + "_three.sql": partialHistoryBody,
				})
				db := newHistoryDatabase(c, engine)
				db.exec(c, "CREATE TABLE second_success (id INTEGER PRIMARY KEY)")
				apply := append(slices.Clone(referenceApplyArgs), "--tx-mode", "none", "--allow-dirty")

				failed := runCommand(c, test.writer, db.fill(apply, dir)...)
				c.Assert(failed.code, qt.Equals, 1, qt.Commentf("writer output: %s", failed.output))
				interrupted := db.progress(c, partialProgressVersion)
				c.Assert(interrupted.applied, qt.Equals, 1)
				c.Assert(interrupted.total, qt.Equals, 3)
				c.Assert(interrupted.failure, qt.Not(qt.Equals), "")
				c.Assert(interrupted.failureStatement, qt.Contains, "CREATE TABLE second_success")
				c.Assert(interrupted.partialHashes, qt.Equals, `["`+partialProgressHash+`"]`)
				c.Assert(interrupted.operatorVersion, qt.Equals, test.wantInterrupted)

				db.exec(c, "DROP TABLE second_success")
				db.run(c, test.reader, apply, dir, partialProgressVersion)

				c.Assert(db.progress(c, partialProgressVersion), qt.Equals, partialProgressState{
					applied: 3, total: 3, partialHashes: "null", operatorVersion: test.wantFinished,
				})
				db.exec(c, "INSERT INTO third_success VALUES (1)")
			})
		}
	}
}

// exec runs one statement.
func (d historyDatabase) exec(c *qt.C, statement string) {
	c.Helper()
	_, err := d.conn.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil)
}

// progress reads how far the revision got.
func (d historyDatabase) progress(c *qt.C, version string) partialProgressState {
	c.Helper()
	var state partialProgressState
	err := d.conn.QueryRowContext(c.Context(), `
SELECT applied, total, COALESCE(error, ''), COALESCE(error_stmt, ''),
       COALESCE(CAST(partial_hashes AS CHAR), ''), operator_version
FROM `+d.engine.revisions+` WHERE version = ?`, version).Scan(
		&state.applied, &state.total, &state.failure, &state.failureStatement,
		&state.partialHashes, &state.operatorVersion,
	)
	c.Assert(err, qt.IsNil)
	return state
}
