package schemasource_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemasource"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// helperModes maps a mode name to the behavior the re-executed test binary
// performs when it stands in for an external schema program.
var helperModes = map[string]func(){
	"sql": func() {
		emitWidgetSQL()
		exitHelper(0)
	},
	"roundtrip-sql": func() {
		emitRoundTripSQL()
		exitHelper(0)
	},
	"yaml": func() {
		fmt.Fprint(os.Stdout, "tables:\n  widgets:\n    api_name: catalog_items\n    openapi_name: widget_documents\n    graphql_name: Widget\n    proto_name: widget_records\n    columns:\n      id: {type: INTEGER, primary: true}\n      name: {type: TEXT, not_null: true, api_name: label, openapi_name: display_name, graphql_name: displayName, proto_name: display_name, api_type: VARCHAR(255), api_expose: read}\n")
		exitHelper(0)
	},
	"hcl": func() {
		fmt.Fprint(os.Stdout, "table \"widgets\" {\n  api_name = \"catalog_items\"\n  openapi_name = \"widget_documents\"\n  graphql_name = \"Widget\"\n  proto_name = \"widget_records\"\n  column \"id\" {\n    type = int\n  }\n  column \"name\" {\n    type = text\n    null = false\n    api_name = \"label\"\n    openapi_name = \"display_name\"\n    graphql_name = \"displayName\"\n    proto_name = \"display_name\"\n    api_type = \"VARCHAR(255)\"\n    api_expose = \"read\"\n  }\n  primary_key {\n    columns = [column.id]\n  }\n}\n")
		exitHelper(0)
	},
	"badsql": func() {
		fmt.Fprint(os.Stdout, "CREATE TABLE widgets (id INTEGER\n")
		exitHelper(0)
	},
	"secret-badsql": func() {
		fmt.Fprint(os.Stdout, "CREATE SECRET object;\n")
		exitHelper(0)
	},
	"empty": func() {
		exitHelper(0)
	},
	"whitespace": func() {
		fmt.Fprint(os.Stdout, " \n\t")
		exitHelper(0)
	},
	"fail": func() {
		fmt.Fprintln(os.Stderr, "loader blew up")
		exitHelper(3)
	},
	"bare-fail": func() {
		fmt.Fprintf(os.Stderr, "denied for %s\n", os.Getenv("SCHEMASOURCE_BARE_VALUE"))
		exitHelper(3)
	},
	"bare-badsql": func() {
		fmt.Fprintf(os.Stdout, "CREATE %s object;\n", os.Getenv("SCHEMASOURCE_BARE_VALUE"))
		exitHelper(0)
	},
	"env-fail": func() {
		fmt.Fprintf(os.Stderr, "key %s pass %s store %s enc %s pw %s dir %s\n",
			os.Getenv("MODEL_API_KEY"), os.Getenv("DB_PASS"), os.Getenv("STORE_KEY"),
			os.Getenv("ENCRYPTION_KEY"), os.Getenv("APP_PASSWORD"), os.Getenv("LOADER_DIR"))
		exitHelper(3)
	},
	"secret-fail": func() {
		fmt.Fprintf(os.Stderr, "token=%s \x1b[31mfailed\r\n", os.Getenv("SCHEMA_TOKEN"))
		exitHelper(3)
	},
	"large-stderr-fail": func() {
		fmt.Fprintln(os.Stderr, "EARLY_DIAGNOSTIC")
		fmt.Fprint(os.Stderr, strings.Repeat("x", 70<<10))
		fmt.Fprintln(os.Stderr, "FINAL_DIAGNOSTIC")
		exitHelper(3)
	},
	"sleep": func() {
		time.Sleep(30 * time.Second)
		exitHelper(0)
	},
	"pwd": func() {
		currentDir, _ := os.Getwd()
		if currentDir != os.Getenv("SCHEMASOURCE_EXPECTED_PWD") ||
			os.Getenv("PWD") != os.Getenv("SCHEMASOURCE_EXPECTED_PWD") {
			fmt.Fprintf(os.Stderr, "cwd=%s PWD=%s", currentDir, os.Getenv("PWD"))
			exitHelper(4)
		}
		fmt.Fprint(os.Stdout, "CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n")
		exitHelper(0)
	},
	"orphan": func() {
		startSurvivor(os.Stdout, os.Stderr)
		time.Sleep(30 * time.Second)
		exitHelper(0)
	},
	"orphan-detached-sql": func() {
		startSurvivor(nil, nil)
		emitWidgetSQL()
		exitHelper(0)
	},
	"survivor": func() {
		lifeline, err := net.Dial("tcp", os.Getenv("SCHEMASOURCE_LIFELINE"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			exitHelper(7)
		}
		// The test never writes to the lifeline, so the read returns only
		// once the test has closed its end. Until then the survivor ends
		// only when something kills it.
		_, _ = lifeline.Read(make([]byte, 1))
		exitHelper(0)
	},
}

func exitHelper(code int) {
	os.Exit(code) //revive:disable-line:deep-exit subprocess fixture must terminate before the Go test runner writes to stdout
}

func emitWidgetSQL() {
	fmt.Fprint(os.Stdout, "CREATE TABLE widgets (\n  id INTEGER PRIMARY KEY,\n  name TEXT NOT NULL\n);\n")
}

func emitRoundTripSQL() {
	fmt.Fprint(os.Stdout, `CREATE TABLE "users" (
  "id" INTEGER PRIMARY KEY,
  "email" TEXT NOT NULL
);
CREATE UNIQUE INDEX "idx_users_email" ON "users" ("email");
CREATE TABLE "posts" (
  "id" INTEGER PRIMARY KEY,
  "user_id" INTEGER NOT NULL,
  "title" TEXT NOT NULL,
  CONSTRAINT "fk_posts_user" FOREIGN KEY ("user_id") REFERENCES "users" ("id") ON DELETE CASCADE
);
CREATE INDEX "idx_posts_user_id" ON "posts" ("user_id");
`)
}

// startSurvivor starts a descendant of this helper and returns once the test
// holds the descendant's lifeline, which the test announces by writing the
// started file. It sets no deadline of its own, because a loaded machine can
// exceed any fixed one; a survivor that exits before the test holds it is
// reported.
func startSurvivor(stdout, stderr *os.File) {
	child := exec.Command(os.Args[0], "-test.run=TestHelperProcess") // #nosec G204 G702 -- test fixture re-executing this test binary
	child.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1", "SCHEMASOURCE_HELPER_MODE=survivor")
	child.Stdout = stdout
	child.Stderr = stderr
	if err := child.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		exitHelper(5)
	}
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	for {
		if _, err := os.Stat( // #nosec G703 -- test fixture path supplied by the parent test process
			os.Getenv("SCHEMASOURCE_STARTED_FILE"),
		); err == nil {
			return
		}
		select {
		case err := <-exited:
			fmt.Fprintln(os.Stderr, "survivor exited before the test held it:", err)
			exitHelper(6)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// runHelperProcess is executed when this test binary is re-run as the external
// schema program by the tests below. It is not itself a test. Keeping the
// dispatch here leaves TestHelperProcess free of control flow.
func runHelperProcess() {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	emit, ok := helperModes[os.Getenv("SCHEMASOURCE_HELPER_MODE")]
	if !ok {
		fmt.Fprintln(os.Stderr, "unknown helper mode")
		exitHelper(1)
	}
	emit()
}

// TestHelperProcess is not a real test; the tests below re-execute this binary
// with -test.run=TestHelperProcess to act as an external schema program.
func TestHelperProcess(t *testing.T) {
	runHelperProcess()
}

func helperArgs() []string {
	return []string{os.Args[0], "-test.run=TestHelperProcess"}
}

func helperEnv(mode string) []string {
	return []string{
		"GO_WANT_HELPER_PROCESS=1",
		"SCHEMASOURCE_HELPER_MODE=" + mode,
		"GORACE=atexit_sleep_ms=0",
	}
}

func TestRun_ParsesSQLStdout(t *testing.T) {
	c := qt.New(t)

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("sql"),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Name, qt.Equals, "widgets")
	c.Assert(db.Fields, qt.HasLen, 2)
}

func TestRun_SQLiteRoundTripConverges(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()

	desired, err := schemasource.Run(ctx, noOwners, schemasource.Command{
		Args:    helperArgs(),
		Env:     helperEnv("roundtrip-sql"),
		Dialect: "sqlite",
	})
	c.Assert(err, qt.IsNil)

	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://"+t.TempDir()+"/roundtrip.db")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	statements, err := builtin.GetOrderedCreateStatements(desired, "sqlite")
	c.Assert(err, qt.IsNil)
	for _, statement := range statements {
		_, err = conn.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
	}

	live, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, live, "sqlite", builtintest.Runtime()))

	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("round-trip diff: %#v", diff))
}

func TestRun_ParsesYAMLStdout(t *testing.T) {
	c := qt.New(t)

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args:   helperArgs(),
		Env:    helperEnv("yaml"),
		Format: "yaml",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Name, qt.Equals, "widgets")
	c.Assert(db.Tables[0].APIName, qt.Equals, "catalog_items")
	c.Assert(db.Tables[0].APINames.OpenAPI, qt.Equals, "widget_documents")
	c.Assert(db.Tables[0].APINames.GraphQL, qt.Equals, "Widget")
	c.Assert(db.Tables[0].APINames.Protobuf, qt.Equals, "widget_records")
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Fields[1].APIName, qt.Equals, "label")
	c.Assert(db.Fields[1].APINames.OpenAPI, qt.Equals, "display_name")
	c.Assert(db.Fields[1].APINames.GraphQL, qt.Equals, "displayName")
	c.Assert(db.Fields[1].APINames.Protobuf, qt.Equals, "display_name")
	c.Assert(db.Fields[1].APIType, qt.Equals, "VARCHAR(255)")
	c.Assert(db.Fields[1].APIExpose, qt.Equals, "read")
}

func TestRun_ParsesHCLStdout(t *testing.T) {
	c := qt.New(t)

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args:   helperArgs(),
		Env:    helperEnv("hcl"),
		Format: "hcl",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Name, qt.Equals, "widgets")
	c.Assert(db.Tables[0].APIName, qt.Equals, "catalog_items")
	c.Assert(db.Tables[0].APINames.OpenAPI, qt.Equals, "widget_documents")
	c.Assert(db.Tables[0].APINames.GraphQL, qt.Equals, "Widget")
	c.Assert(db.Tables[0].APINames.Protobuf, qt.Equals, "widget_records")
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Fields[1].APIName, qt.Equals, "label")
	c.Assert(db.Fields[1].APINames.OpenAPI, qt.Equals, "display_name")
	c.Assert(db.Fields[1].APINames.GraphQL, qt.Equals, "displayName")
	c.Assert(db.Fields[1].APINames.Protobuf, qt.Equals, "display_name")
	c.Assert(db.Fields[1].APIType, qt.Equals, "VARCHAR(255)")
	c.Assert(db.Fields[1].APIExpose, qt.Equals, "read")
}

func TestRun_SurfacesStderrOnFailure(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("fail"),
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "loader blew up")
}

func TestRun_TimesOut(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args:    helperArgs(),
		Env:     helperEnv("sleep"),
		Timeout: 200 * time.Millisecond,
	})

	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
	c.Assert(err.Error(), qt.Contains, "timed out after 200ms")
	c.Assert(err.Error(), qt.Contains, "--schema-cmd-timeout")
}

func TestRun_PreservesCallerCancellation(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	_, err := schemasource.Run(ctx, noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("sleep"),
	})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err.Error(), qt.Contains, "canceled")
}

func TestRun_ReportsParseError(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("badsql"),
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "parse schema command")
}

func TestRun_SanitizesParseError(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env: append(
			helperEnv("secret-badsql"),
			"SCHEMA_TOKEN=SECRET",
		),
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "SECRET")
	c.Assert(err.Error(), qt.Contains, "unsupported CREATE target: redacted")
}

// A value the caller names in Secrets is redacted from the program's stderr
// and from the error its output fails to parse with, though the program prints
// it with no name beside it, and SCHEMASOURCE_BARE_VALUE names no secret. The
// value is upper case because the SQL reader folds the name it quotes.
func TestRun_RedactsAKnownSecret(t *testing.T) {
	tests := []struct {
		name string
		mode string
		want string
	}{
		{name: "in stderr", mode: "bare-fail", want: `(?s)schema command ".*" failed: exit status 3: denied for redacted`},
		{name: "in a parse error", mode: "bare-badsql", want: `(?s)parse schema command ".*" output: .*unsupported CREATE target: redacted.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
				Args:    helperArgs(),
				Env:     append(helperEnv(test.mode), "SCHEMASOURCE_BARE_VALUE=TOK3NVALUEX9"),
				Secrets: []string{"TOK3NVALUEX9"},
			})

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// The control for the test above: with no Secrets the same value stays in the
// error, so Secrets is what redacts it.
func TestRun_KeepsABareValueNoSecretNames(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  append(helperEnv("bare-fail"), "SCHEMASOURCE_BARE_VALUE=TOK3NVALUEX9"),
	})

	c.Assert(err, qt.ErrorMatches, `(?s)schema command ".*" failed: exit status 3: denied for TOK3NVALUEX9`)
}

func TestRun_RejectsEmptyCommand(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{})

	c.Assert(err, qt.ErrorMatches, "schema command is empty")
}

func TestRun_RejectsUnsupportedFormat(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args:   helperArgs(),
		Env:    helperEnv("sql"),
		Format: "json",
	})

	c.Assert(err, qt.ErrorMatches, `unsupported schema command format "json": expected sql, hcl, or yaml`)
}

func TestRun_RejectsEmptyOutput(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("empty"),
	})

	c.Assert(err, qt.ErrorMatches, `schema command ".*" produced empty output`)
}

func TestRun_RejectsWhitespaceOnlyOutput(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("whitespace"),
	})

	c.Assert(err, qt.ErrorMatches, `schema command ".*" produced empty output`)
}

func TestRun_AllowsEmbedderWorkingDirectoryOutsideCurrentDirectory(t *testing.T) {
	c := qt.New(t)

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Dir:  "..",
		Env:  helperEnv("sql"),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
}

func TestRun_UpdatesPWDForWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	workingDir := t.TempDir()

	db, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Dir:  workingDir,
		Env: append(
			helperEnv("pwd"),
			"SCHEMASOURCE_EXPECTED_PWD="+workingDir,
		),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
}

func TestRun_RejectsPATHOverride(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  []string{"PATH=/custom/bin"},
	})

	c.Assert(err, qt.ErrorMatches, "schema command environment must not override PATH; use an explicit executable path")
}

func TestRun_RejectsPWDOverride(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  []string{"PWD=/tmp/incorrect"},
	})

	c.Assert(err, qt.ErrorMatches, "schema command environment must not override PWD; use the command working directory")
}

func TestRun_RedactsAndSanitizesStderr(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env: append(
			helperEnv("secret-fail"),
			"SCHEMA_TOKEN=top-secret",
		),
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "top-secret")
	c.Assert(err.Error(), qt.Contains, "token=redacted")
	c.Assert(err.Error(), qt.Contains, `\x1b[31mfailed\x0d`)
}

// A variable is a secret by its name, and what is none stays in the message.
func TestRun_RedactsEveryVariableThatNamesASecret(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(t.Context(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env: append(
			helperEnv("env-fail"),
			"MODEL_API_KEY=m0del%value/1 x",
			"DB_PASS=hunter@2#hunter",
			"STORE_KEY=st0re/value",
			"ENCRYPTION_KEY=enc%2Fvalue",
			"APP_PASSWORD=correct horse",
			"LOADER_DIR=/work/shop",
		),
	})

	c.Assert(err, qt.ErrorMatches, `schema command ".*" failed: exit status 3: `+
		`key redacted pass redacted store redacted enc redacted pw redacted dir /work/shop`)
}

// An entry without a name can be a secret, so its refusal gives its position.
func TestRun_RefusesAnEnvironmentEntryWithoutRepeatingIt(t *testing.T) {
	for _, entry := range []string{"s3cr%et/value", "=s3cr%et/value"} {
		t.Run(entry, func(t *testing.T) {
			c := qt.New(t)

			_, err := schemasource.Run(t.Context(), noOwners, schemasource.Command{
				Args: helperArgs(),
				Env:  []string{"LOADER_DIR=/work/shop", entry},
			})

			c.Assert(err, qt.ErrorMatches, "invalid schema command environment entry 2: expected KEY=VALUE")
		})
	}
}

func TestRun_ReportsActualStderrTail(t *testing.T) {
	c := qt.New(t)

	_, err := schemasource.Run(context.Background(), noOwners, schemasource.Command{
		Args: helperArgs(),
		Env:  helperEnv("large-stderr-fail"),
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "FINAL_DIAGNOSTIC")
	c.Assert(err.Error(), qt.Not(qt.Contains), "EARLY_DIAGNOSTIC")
}

// TestRun_RefusesNilFormats pins that a program whose output has no readers
// is refused before it starts.
func TestRun_RefusesNilFormats(t *testing.T) {
	c := qt.New(t)

	db, err := schemasource.Run(t.Context(), nil, schemasource.Command{Args: []string{os.Args[0], "-test.run=TestHelperProcess"}})

	c.Assert(err, qt.ErrorIs, schemasource.ErrNoFormats)
	c.Assert(err, qt.ErrorMatches, `schema command: no readers of the schema command's output were given`)
	c.Assert(db, qt.IsNil)
}
