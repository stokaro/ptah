package atlasschema_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/migrator"
)

// connectPlanSQLite opens a SQLite database file for plan tests and closes it
// with the test.
func connectPlanSQLite(c *qt.C, dbPath string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

func writePlanDesiredSchema(c *qt.C, dir, sql string) string {
	c.Helper()
	path := filepath.Join(dir, "desired.sql")
	c.Assert(os.WriteFile(path, []byte(sql), 0o600), qt.IsNil)
	return "file://" + path
}

func TestPreparePlanFileComputesFingerprintedPlan(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "plan.db"))
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll,
		`CREATE TABLE users (id INTEGER PRIMARY KEY);`), qt.IsNil)
	desired := writePlanDesiredSchema(c, dir,
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.FormatVersion, qt.Equals, atlasschema.PlanFormatVersion)
	c.Assert(plan.Dialect, qt.Equals, "sqlite")
	c.Assert(plan.HasChanges(), qt.IsTrue)
	c.Assert(plan.Name, qt.Matches, `plan_[0-9a-f]{12}`)
	c.Assert(plan.FromFingerprint, qt.Matches, `sha256:[0-9a-f]{64}`)
	c.Assert(plan.ToFingerprint, qt.Matches, `sha256:[0-9a-f]{64}`)
	c.Assert(plan.Statements, qt.HasLen, 1)
	c.Assert(plan.SQL(), qt.Contains, `CREATE TABLE "orders"`)
}

func TestPreparePlanFileSyncedSchemaHasNoChanges(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "synced.db"))
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll,
		`CREATE TABLE users (id INTEGER PRIMARY KEY);`), qt.IsNil)
	desired := writePlanDesiredSchema(c, dir, `CREATE TABLE users (id INTEGER PRIMARY KEY);`)

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsFalse)
}

func TestPreparePlanFileHonorsCustomNameAndDevURLDialect(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "named.db"))
	desired := writePlanDesiredSchema(c, dir, `CREATE TABLE users (id INTEGER PRIMARY KEY);`)

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		Name:    "my_plan",
		DevURL:  "sqlite://dev.db",
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Name, qt.Equals, "my_plan")

	_, err = atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		DevURL:  "postgres://localhost/dev",
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	// A dev database of another dialect cannot stand in for the plan target.
	c.Assert(err, qt.ErrorMatches, `--dev-url dialect "postgres" does not match --url dialect "sqlite"`)
}

// TestPreparePlanFileNamesTheContainerItDoesNotStart pins the half of --dev-url
// a saved plan cannot consume. stokaro/ptah#1635 found the flag accepted,
// dialect-checked and then read by nothing: a user passing
// `--dev-url docker://…` got no container, no error and no sentence saying so.
//
// A saved plan reads local desired-state files, so there is nothing to replay
// and a container would do nothing. What changed is that the run says it.
//
// The rows here are the silent ones. The warning needs a docker URL whose
// engine speaks the target's dialect, and no engine Ptah starts speaks SQLite,
// so its row is TestPreparePlanFileNamesTheContainerItDoesNotStartLive.
func TestPreparePlanFileNamesTheContainerItDoesNotStart(t *testing.T) {
	tests := []struct {
		name        string
		devURL      string
		wantWarning string
	}{
		{
			name:   "an ordinary dev URL says nothing, having nothing to explain",
			devURL: "sqlite://dev.db",
		},
		{
			name: "no dev URL says nothing",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			conn := connectPlanSQLite(c, filepath.Join(dir, "warned.db"))
			desired := writePlanDesiredSchema(c, dir, `CREATE TABLE users (id INTEGER PRIMARY KEY);`)
			var diagnostics bytes.Buffer

			_, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
				DevURL:      test.devURL,
				ToURLs:      []string{desired},
				Diagnostics: &diagnostics,
				Runtime:     must.Must(builtin.New())})

			c.Assert(err, qt.IsNil)
			c.Assert(diagnostics.String(), qt.Contains, test.wantWarning)
			// The arithmetic half: qt.Contains with "" passes on any string, so
			// without this the two silent rows would assert nothing.
			c.Assert(diagnostics.Len() > 0, qt.Equals, test.wantWarning != "",
				qt.Commentf("diagnostics: %q", diagnostics.String()))
		})
	}
}

// TestPreparePlanFileRefusesADockerEngineItDoesNotStart pins the dialect check
// on a docker URL naming no engine Ptah starts: it is refused in the pinned
// community binary's words, as the provisioner refuses it
// (stokaro/ptah#4066).
func TestPreparePlanFileRefusesADockerEngineItDoesNotStart(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "refused.db"))
	desired := writePlanDesiredSchema(c, dir, `CREATE TABLE users (id INTEGER PRIMARY KEY);`)

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		DevURL:  "docker://sqlite/dev",
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.ErrorMatches, `unsupported docker image "sqlite"`)
	c.Assert(plan.Dialect, qt.Equals, "")
}

func TestPreparePlanFileRequiresConnection(t *testing.T) {
	c := qt.New(t)

	_, err := atlasschema.PreparePlanFile(context.Background(), nil, atlasschema.PlanFileOptions{
		ToURLs:  []string{"file://desired.sql"},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.ErrorMatches, `schema plan requires database connection`)
}

func TestVerifyPlanTargetDetectsDriftAndDialectMismatch(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "verify.db"))
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll,
		`CREATE TABLE users (id INTEGER PRIMARY KEY);`), qt.IsNil)
	desired := writePlanDesiredSchema(c, dir,
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n")
	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)

	c.Assert(targetErr(atlasschema.VerifyPlanTarget(t.Context(), conn, plan, must.Must(builtin.New()))), qt.IsNil)

	// A schema change after planning must be detected as a stale plan.
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll,
		`CREATE TABLE drifted (id INTEGER PRIMARY KEY);`), qt.IsNil)
	err = targetErr(atlasschema.VerifyPlanTarget(t.Context(), conn, plan, must.Must(builtin.New())))
	var stale *atlasschema.StalePlanError
	c.Assert(err, qt.ErrorAs, &stale)
	c.Assert(stale.PlanFingerprint, qt.Equals, plan.FromFingerprint)
	c.Assert(stale.DatabaseFingerprint, qt.Not(qt.Equals), plan.FromFingerprint)

	mismatched := plan
	mismatched.Dialect = "mysql"
	c.Assert(targetErr(atlasschema.VerifyPlanTarget(t.Context(), conn, mismatched, must.Must(builtin.New()))), qt.ErrorMatches,
		`plan file targets dialect "mysql", but the --url database dialect is "sqlite"`)
}

// TestVerifyPlanTargetAcceptsAnAliasOfTheConnectionsDialect pins that a plan
// file's dialect is compared as the dialect registry folds it: sqlite3,
// SQLITE and libsql name the engine a sqlite connection reaches.
func TestVerifyPlanTargetAcceptsAnAliasOfTheConnectionsDialect(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "alias.db"))
	desired := writePlanDesiredSchema(c, dir, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)

	for _, spelling := range []string{"sqlite3", " SQLITE ", "libsql"} {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			aliased := plan
			aliased.Dialect = spelling
			c.Assert(targetErr(atlasschema.VerifyPlanTarget(t.Context(), conn, aliased, must.Must(builtin.New()))), qt.IsNil)
		})
	}
}

func TestPlanFileMarshalReadRoundTrip(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "roundtrip.db"))
	desired := writePlanDesiredSchema(c, dir, `CREATE TABLE users (id INTEGER PRIMARY KEY);`)
	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)

	document, err := atlasschema.MarshalPlanFile(plan)
	c.Assert(err, qt.IsNil)
	path := filepath.Join(dir, "roundtrip.plan.json")
	c.Assert(os.WriteFile(path, document, 0o600), qt.IsNil)
	loaded, err := atlasschema.ReadPlanFile(path)

	c.Assert(err, qt.IsNil)
	// A statement's change name is a display projection the document does not
	// carry.
	for i := range plan.Statements {
		plan.Statements[i].Change = ""
	}
	c.Assert(loaded, qt.DeepEquals, plan)
}

// TestReadPlanFileCarriesSchemasBeyondURL pins that the schemas a plan recorded
// beyond its URL's scope survive the file. Verification reads them together with
// the URL's scope; a reader that dropped them would check a plan writing `extra`
// against the connected schema alone (stokaro/ptah#3285).
func TestReadPlanFileCarriesSchemasBeyondURL(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "beyond.plan.json")
	c.Assert(os.WriteFile(path, []byte(`{"format_version":1,"dialect":"postgres","from_fingerprint":"sha256:ab",`+
		`"schemas_beyond_url":["extra"],"statements":[{"sql":"CREATE TABLE extra.b (id integer)"}]}`), 0o600), qt.IsNil)

	plan, err := atlasschema.ReadPlanFile(path)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.SchemasBeyondURL, qt.DeepEquals, []string{"extra"})
}

// roundingPlan is a SQL Server plan that lowers the scale of prices.amount, with
// the rounding record given.
func roundingPlan(rounding string) string {
	return `{"format_version":1,"dialect":"sqlserver","from_fingerprint":"sha256:ab","roundings":[` + rounding + `],` +
		`"statements":[{"sql":"ALTER TABLE [prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL"}]}`
}

// TestReadPlanFileReadsARoundingItsStatementConverts reads the record a plan writes
// for a type change that keeps fewer digits after the point.
func TestReadPlanFileReadsARoundingItsStatementConverts(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "rounding.plan.json")
	contents := roundingPlan(`{"table":"prices","column":"amount","held_type":"DECIMAL(8,3)","declared_type":"DECIMAL(8,1)"}`)
	c.Assert(os.WriteFile(path, []byte(contents), 0o600), qt.IsNil)

	plan, err := atlasschema.ReadPlanFile(path)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Roundings, qt.DeepEquals, []atlasschema.PlanRounding{{
		Table: "prices", Column: "amount", HeldType: "DECIMAL(8,3)", DeclaredType: "DECIMAL(8,1)",
	}})
}

func TestReadPlanFileValidatesContract(t *testing.T) {
	dir := t.TempDir()

	tests := []struct {
		name     string
		contents string
		want     string
	}{
		{
			// The native reader is JSON-only, but an Atlas plan document is a
			// likely mistake and must say so instead of leaking a JSON
			// decoder complaint about the letter 'p'.
			name:     "atlas_hcl_plan_document",
			contents: "plan \"x\" {\n  from = \"a\"\n  to = \"b\"\n  migration = \"c;\"\n}\n",
			want:     `plan file .* is in the Atlas \.plan\.hcl format, which the native .ptah schema apply --plan. does not read; apply it with .ptah-compat schema apply --plan file://.*`,
		},
		{
			name:     "not_json_and_not_hcl",
			contents: "%%%",
			want:     `plan file .* is in the Atlas \.plan\.hcl format.*`,
		},
		{
			name:     "unknown_field",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[{"sql":"SELECT 1"}],"registry":"atlas"}`,
			want:     `parse plan file .*: json: unknown field "registry"`,
		},
		{
			name:     "wrong_version",
			contents: `{"format_version":2,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[{"sql":"SELECT 1"}]}`,
			want:     `invalid plan file .*: unsupported plan format_version 2 \(this Ptah build supports 1\)`,
		},
		{
			name:     "missing_dialect",
			contents: `{"format_version":1,"from_fingerprint":"sha256:ab","statements":[{"sql":"SELECT 1"}]}`,
			want:     `invalid plan file .*: plan dialect is required`,
		},
		{
			name:     "missing_fingerprint",
			contents: `{"format_version":1,"dialect":"sqlite","statements":[{"sql":"SELECT 1"}]}`,
			want:     `invalid plan file .*: plan from_fingerprint is required`,
		},
		{
			name:     "no_statements",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[]}`,
			want:     `invalid plan file .*: plan contains no statements or annotations`,
		},
		{
			name:     "empty_statement_sql",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[{"sql":"  "}]}`,
			want:     `invalid plan file .*: plan statement 1 has empty sql`,
		},
		{
			// A plan whose rows fingerprint names no row sets would verify
			// nothing about rows while claiming to (stokaro/ptah#3378).
			name: "rows_fingerprint_without_row_sets",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab",` +
				`"rows_fingerprint":"sha256:` + strings.Repeat("a", 64) + `","statements":[{"sql":"SELECT 1"}]}`,
			want: `invalid plan file .*: plan managed_rows and rows_fingerprint must be recorded together`,
		},
		{
			// A rounding the plan reads again names the column it reads.
			name:     "rounding_without_a_column",
			contents: roundingPlan(`{"table":"prices","column":" ","held_type":"DECIMAL(8,3)","declared_type":"DECIMAL(8,1)"}`),
			want:     `invalid plan file .*: plan rounding 1 is not a change the plan records: it names no table or column`,
		},
		{
			// The scan splices a record's types into SQL it runs before the
			// approval prompt, so a type outside the grammar is refused at decode.
			name: "rounding_with_sql_in_the_declared_type",
			contents: roundingPlan(`{"table":"prices","column":"amount","held_type":"DECIMAL(8,3)",` +
				`"declared_type":"DECIMAL(8,1)) THEN 1 END) FROM prices; CREATE TABLE pwned (i int); SELECT COUNT(CASE WHEN 1 <> CAST(1 AS int"}`),
			want: `invalid plan file .*: plan rounding 1 is not a change the plan records: the declared type is not a type spelling: .*`,
		},
		{
			name: "rounding_with_sql_in_the_held_type",
			contents: roundingPlan(`{"table":"prices","column":"amount","held_type":"DECIMAL(8,3)); CREATE TABLE pwned (i int); --",` +
				`"declared_type":"DECIMAL(8,1)"}`),
			want: `invalid plan file .*: plan rounding 1 is not a change the plan records: the held type is not a type spelling: .*`,
		},
		{
			name:     "rounding_that_keeps_every_digit",
			contents: roundingPlan(`{"table":"prices","column":"amount","held_type":"DECIMAL(8,1)","declared_type":"DECIMAL(8,3)"}`),
			want: `invalid plan file .*: plan rounding 1 is not a change the plan records: ` +
				`DECIMAL\(8,1\) under DECIMAL\(8,3\) is not a change that alters a stored value without an error`,
		},
		{
			name:     "rounding_of_a_column_no_statement_names",
			contents: roundingPlan(`{"table":"prices","column":"id","held_type":"DECIMAL(8,3)","declared_type":"DECIMAL(8,1)"}`),
			want: `invalid plan file .*: plan rounding 1 is not a change the plan records: ` +
				`no statement of the plan changes the type of column "id" of table "prices"`,
		},
		{
			name: "row_sets_without_rows_fingerprint",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab",` +
				`"managed_rows":[{"table":"regions","keys":["code"],"columns":["code","name"]}],"statements":[{"sql":"SELECT 1"}]}`,
			want: `invalid plan file .*: plan managed_rows and rows_fingerprint must be recorded together`,
		},
		{
			name: "rows_fingerprint_not_a_digest",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","rows_fingerprint":"abc",` +
				`"managed_rows":[{"table":"regions","keys":["code"],"columns":["code","name"]}],"statements":[{"sql":"SELECT 1"}]}`,
			want: `invalid plan file .*: plan rows_fingerprint is not a digest: .*`,
		},
		{
			name: "row_set_without_keys",
			contents: `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab",` +
				`"rows_fingerprint":"sha256:` + strings.Repeat("a", 64) + `",` +
				`"managed_rows":[{"table":"regions","keys":[],"columns":["code"]}],"statements":[{"sql":"SELECT 1"}]}`,
			want: `invalid plan file .*: plan managed_rows entry 1 names no key column`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(dir, tt.name+".plan.json")
			c.Assert(os.WriteFile(path, []byte(tt.contents), 0o600), qt.IsNil)

			_, err := atlasschema.ReadPlanFile(path)

			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

func TestReadPlanFileMissingFile(t *testing.T) {
	c := qt.New(t)

	_, err := atlasschema.ReadPlanFile(filepath.Join(t.TempDir(), "missing.plan.json"))

	c.Assert(err, qt.ErrorMatches, `read plan file: .*`)
}

func TestSchemaFingerprintIsDeterministicOverContent(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{{Name: "users"}},
	}

	first, err := atlasschema.SchemaFingerprint(t.Context(), schema, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	second, err := atlasschema.SchemaFingerprint(t.Context(), &catalog.Database{
		Tables: []catalog.Table{{Name: "users"}},
	}, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	changed, err := atlasschema.SchemaFingerprint(t.Context(), &catalog.Database{
		Tables: []catalog.Table{{Name: "orders"}},
	}, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)

	// Equal content yields equal fingerprints; different content differs.
	c.Assert(first, qt.Equals, second)
	c.Assert(first, qt.Matches, `sha256:[0-9a-f]{64}`)
	c.Assert(changed, qt.Not(qt.Equals), first)

	_, err = atlasschema.SchemaFingerprint(t.Context(), nil, must.Must(builtin.New()))
	c.Assert(err, qt.ErrorMatches, `schema fingerprint requires schema`)
}

// targetErr keeps the error of a plan's target verification, for a test that
// asserts only whether the target matched the plan.
func targetErr(_ atlasschema.PlanFile, err error) error {
	return err
}

func TestDecodePlanJSON_RejectsAmbiguousMembers(t *testing.T) {
	const prefix = `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[{"sql":"SELECT 1"}]`
	for _, tc := range []struct{ name, contents string }{
		{"duplicate", prefix + `,"statements":[{"sql":"SELECT 2"}]}`},
		{"case", prefix + `,"STATEMENTS":[{"sql":"SELECT 2"}]}`},
		{"unicode folding", prefix + `,"ſtatements":[{"sql":"SELECT 2"}]}`},
		{"nested duplicate", strings.Replace(prefix, `"sql"`, `"sql":"SELECT 2","sql"`, 1) + "}"},
		{"nested case", strings.Replace(prefix, `"sql"`, `"SQL"`, 1) + "}"},
		{"another document", prefix + "}{}"},
		{"trailing garbage", prefix + "} junk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			plan, digest, err := atlasschema.DecodePlanFile([]byte(tc.contents), "bad.plan.json")
			c.Assert(err, qt.ErrorMatches, "parse plan file bad.plan.json: .*")
			c.Assert(digest, qt.Equals, "")
			c.Assert(plan.Statements, qt.IsNil)
		})
	}
}

func TestDecodePlanJSON_LeadingByteOrderMark(t *testing.T) {
	c := qt.New(t)
	body := `{"format_version":1,"dialect":"sqlite","from_fingerprint":"sha256:ab","statements":[{"sql":"SELECT 1"}]}`
	plan, digest, err := atlasschema.DecodePlanFile([]byte("\ufeff"+body), "app.plan.json")
	c.Assert(err, qt.IsNil)
	c.Assert(plan.StatementSQL(), qt.DeepEquals, []string{"SELECT 1"})
	_, plain, err := atlasschema.DecodePlanFile([]byte(body), "app.plan.json")
	c.Assert(err, qt.IsNil)
	c.Assert(digest, qt.Not(qt.Equals), plain)
}
