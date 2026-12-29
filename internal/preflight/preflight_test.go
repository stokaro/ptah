package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

type commandCall struct {
	Name string
	Args []string
	Env  []string
}

type fakeCommandRunner struct {
	calls  []commandCall
	output string
	err    error
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func (r *fakeCommandRunner) Run(_ context.Context, name string, args, env []string) (string, error) {
	r.calls = append(r.calls, commandCall{
		Name: name,
		Args: append([]string(nil), args...),
		Env:  append([]string(nil), env...),
	})
	return r.output, r.err
}

func TestExecuteCommandHookSetsRequiredEnvironment(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}

	results, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction:      DirectionUp,
		DatabaseURL:    "postgres://app@db/prod",
		Dialect:        "postgres",
		CurrentVersion: 7,
		TargetVersion:  9,
		Command:        "backup --before-migration",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(results, qt.DeepEquals, []Result{{Name: "custom command"}})
	c.Assert(runner.calls, qt.HasLen, 1)
	// The shell is the platform's, and shellCommand is what picks it. Spelling
	// /bin/sh here asserted the host rather than the wiring: on Windows the
	// same code correctly reaches cmd /C.
	wantShell, wantArgs := shellCommand("backup --before-migration")
	c.Assert(runner.calls[0].Name, qt.Equals, wantShell)
	c.Assert(runner.calls[0].Args, qt.DeepEquals, wantArgs)
	c.Assert(runner.calls[0].Env, qt.Contains, "PTAH_DB_URL=postgres://app@db/prod")
	c.Assert(runner.calls[0].Env, qt.Contains, "PTAH_DIALECT=postgres")
	c.Assert(runner.calls[0].Env, qt.Contains, "PTAH_CURRENT_VERSION=7")
	c.Assert(runner.calls[0].Env, qt.Contains, "PTAH_TARGET_VERSION=9")
}

func TestExecuteCommandHookFailureIncludesOutput(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{
		output: "snapshot refused\n",
		err:    errors.New("exit status 42"),
	}

	_, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction: DirectionDown,
		Command:   "false",
	})

	c.Assert(err, qt.ErrorMatches, "(?s)down pre-flight custom command hook failed: exit status 42\nsnapshot refused")
}

func TestCommandHookOutputRedactsDatabaseSecrets(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{
		output: "PTAH_DB_URL=mysql://app:pw-value@tcp(db.internal:3307)/shop\nMYSQL_PWD=pw-value\npassword=pw-value\n" +
			"+ : mysql -uapp -ppw-value\nMYSQL_OPTS=-ppw-value\n",
		err: errors.New("exit status 42"),
	}

	_, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction:          DirectionUp,
		DatabaseURL:        "mysql://app:pw-value@tcp(db.internal:3307)/shop",
		DisplayDatabaseURL: "mysql://app@db.internal:3307/shop",
		Command:            "backup",
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "pw-value")
	c.Assert(err.Error(), qt.Contains, "PTAH_DB_URL=mysql://app@db.internal:3307/shop")
	c.Assert(err.Error(), qt.Contains, "MYSQL_PWD=redacted")
	c.Assert(err.Error(), qt.Contains, "+ : mysql -uapp -predacted")
	c.Assert(err.Error(), qt.Contains, "MYSQL_OPTS=-predacted")
}

// A short password is taken out of the variables that hold it, and the words of
// the output that hold its characters stay whole.
func TestCommandHookOutputKeepsTheWordsOfAShortPassword(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{
		output: "ptah backup: MYSQL_PWD=ptah PGPASSWORD=ptah\n+ curl -u ptah:ptah https://h/\nptah backup: done\n",
		err:    errors.New("exit status 42"),
	}

	_, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction:          DirectionUp,
		DatabaseURL:        "mysql://ptah:ptah@tcp(db.internal:3307)/shop",
		DisplayDatabaseURL: "mysql://ptah@db.internal:3307/shop",
		Command:            "backup",
	})

	c.Assert(err, qt.ErrorMatches, "(?s).*\nptah backup: MYSQL_PWD=redacted PGPASSWORD=redacted\n\\+ curl -u ptah:redacted https://h/\nptah backup: done\n?")
}

// A hook on Windows writes back the key file it cannot open with backslashes,
// and the path is taken out in that spelling too.
func TestCommandHookOutputHidesASecretPathInItsOtherSeparatorSpelling(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{
		output: `pg_dump: error: could not open certificate file "D:\a\certs\Pa5\5wordX9": No such file or directory` + "\n",
		err:    errors.New("exit status 1"),
	}

	_, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction:   DirectionUp,
		DatabaseURL: "postgres://app@db.internal/shop?sslkey=Pa5/5wordX9",
		Command:     "backup",
	})

	c.Assert(err, qt.ErrorMatches, `(?s).*could not open certificate file "D:\\a\\certs\\redacted": No such file or directory.*`)
}

func TestCommandHookOutputFallbackRedactsURLQuerySecrets(t *testing.T) {
	c := qt.New(t)
	dbPassword := "pg-" + "pass"
	queryToken := "query-" + "token"
	dbURL := "postgres://app:" + dbPassword + "@db.internal/prod?sslmode=require&token=" + queryToken
	runner := &fakeCommandRunner{
		output: "PTAH_DB_URL=" + dbURL + "\n",
		err:    errors.New("exit status 42"),
	}

	_, err := Runner{CommandRunner: runner}.Execute(context.Background(), Options{
		Direction:   DirectionUp,
		DatabaseURL: dbURL,
		Command:     "backup",
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), dbPassword)
	c.Assert(err.Error(), qt.Not(qt.Contains), queryToken)
	c.Assert(err.Error(), qt.Contains, "PTAH_DB_URL=postgres://app@db.internal/prod?sslmode=require&token=redacted")
}

func TestPostgresDumpUsesCustomFormatAndStableFilename(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}
	dir := t.TempDir()
	dbURL := "postgres://app:" + "pg-pass" + "@db/prod"

	results, err := Runner{
		CommandRunner: runner,
		Now:           func() time.Time { return time.Date(2026, 7, 21, 12, 13, 14, 0, time.FixedZone("UTC+2", 2*60*60)) },
	}.Execute(context.Background(), Options{
		Direction:       DirectionUp,
		DatabaseURL:     dbURL,
		Dialect:         "postgres",
		CurrentVersion:  1,
		TargetVersion:   3,
		PostgresDumpDir: dir,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(results, qt.HasLen, 1)
	c.Assert(results[0].Name, qt.Equals, "pg_dump")
	c.Assert(results[0].Artifact, qt.Equals,
		filepath.Join(dir, "ptah_pre_v1_to_v3_20260721T101314.000000000Z.dump"))
	c.Assert(runner.calls, qt.HasLen, 1)
	c.Assert(runner.calls[0].Name, qt.Equals, "pg_dump")
	c.Assert(runner.calls[0].Args, qt.DeepEquals, []string{
		"--format=custom",
		"--file",
		results[0].Artifact,
		"--no-password",
		"postgres://app@db/prod",
	})
	c.Assert(strings.Join(runner.calls[0].Args, " "), qt.Not(qt.Contains), "pg-pass")
	c.Assert(runner.calls[0].Env, qt.Contains, "PGPASSWORD=pg-pass")
	c.Assert(strings.Join(runner.calls[0].Env, "\n"), qt.Not(qt.Contains), "PTAH_DB_URL=")
}

func TestPostgresDumpRejectsNonPostgresDialect(t *testing.T) {
	c := qt.New(t)

	_, err := Runner{}.Execute(context.Background(), Options{
		Direction:       DirectionUp,
		Dialect:         "sqlite",
		PostgresDumpDir: t.TempDir(),
	})

	c.Assert(err, qt.ErrorMatches, `up pre-flight pg_dump hook requires a PostgreSQL-compatible dialect, got sqlite`)
}

func TestMySQLDumpParsesTCPURLAndKeepsPasswordOutOfArgs(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}
	dumpDir := t.TempDir()

	results, err := Runner{
		CommandRunner: runner,
		Now:           func() time.Time { return time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC) },
	}.Execute(context.Background(), Options{
		Direction:      DirectionUp,
		DatabaseURL:    "mysql://app:secret@tcp(db.internal:3307)/shop?parseTime=true",
		Dialect:        "mysql",
		CurrentVersion: 2,
		TargetVersion:  5,
		MySQLDumpDir:   dumpDir,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(results[0].Artifact, qt.Equals,
		filepath.Join(dumpDir, "ptah_pre_v2_to_v5_20260721T000000.000000000Z.sql"))
	c.Assert(runner.calls, qt.HasLen, 2)
	c.Assert(runner.calls[0].Args, qt.DeepEquals, []string{"--version"})
	c.Assert(runner.calls[1].Name, qt.Equals, "mysqldump")
	c.Assert(runner.calls[1].Args, qt.DeepEquals, []string{
		"--result-file",
		results[0].Artifact, "--single-transaction", "--routines", "--events",
		"--protocol=TCP",
		"--host",
		"db.internal",
		"--port",
		"3307",
		"--set-gtid-purged=OFF",
		"--user",
		"app",
		"shop",
	})
	c.Assert(strings.Join(runner.calls[1].Args, " "), qt.Not(qt.Contains), "secret")
	c.Assert(runner.calls[1].Env, qt.Contains, "MYSQL_PWD=secret")
	c.Assert(strings.Join(runner.calls[1].Env, "\n"), qt.Not(qt.Contains), "PTAH_DB_URL=")
}

func TestMySQLDumpAcceptsURLWithoutUserInfo(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}

	results, err := Runner{
		CommandRunner: runner,
		Now:           func() time.Time { return time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC) },
	}.Execute(context.Background(), Options{
		Direction:      DirectionUp,
		DatabaseURL:    "mysql://db.internal/shop",
		Dialect:        "mysql",
		CurrentVersion: 2,
		TargetVersion:  5,
		MySQLDumpDir:   t.TempDir(),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(results, qt.HasLen, 1)
	c.Assert(runner.calls, qt.HasLen, 2)
	c.Assert(runner.calls[0].Args, qt.DeepEquals, []string{"--version"})
	// The port is the driver's default, named because mysqldump is pointed at
	// the server the migration connects to rather than at its own default.
	c.Assert(runner.calls[1].Args, qt.DeepEquals, []string{
		"--result-file",
		results[0].Artifact, "--single-transaction", "--routines", "--events",
		"--protocol=TCP",
		"--host",
		"db.internal",
		"--port",
		"3306",
		"--set-gtid-purged=OFF",
		"shop",
	})
	c.Assert(runner.calls[1].Env, qt.HasLen, 0)
}

func TestPostgresDumpNormalizesPostgresWireSchemes(t *testing.T) {
	c := qt.New(t)

	target, env, err := postgresDumpTarget("cockroachdb://app:pw@db.internal:26257/defaultdb?sslmode=disable")
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, "postgres://app@db.internal:26257/defaultdb?sslmode=disable")
	c.Assert(env, qt.DeepEquals, []string{"PGPASSWORD=pw"})

	target, env, err = postgresDumpTarget("yugabytedb://yugabyte:pw@db.internal:5433/yugabyte")
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, "postgres://yugabyte@db.internal:5433/yugabyte")
	c.Assert(env, qt.DeepEquals, []string{"PGPASSWORD=pw"})
}

func TestPostgresDumpStripsSecretQueryParamsFromArgs(t *testing.T) {
	c := qt.New(t)
	target, env, err := postgresDumpTarget(
		"postgres://" + url.UserPassword("app", "pg-pass").String() + "@db.internal/prod?sslmode=require&token=api-token")
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, "postgres://app@db.internal/prod?sslmode=require")
	c.Assert(env, qt.DeepEquals, []string{"PGPASSWORD=pg-pass"})
}

func TestPostgresDumpKeepsAFlagNamedForAKey(t *testing.T) {
	c := qt.New(t)
	target, _, err := postgresDumpTarget("postgres://app@db.internal/prod?sslkey=0&token=api-token")
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, "postgres://app@db.internal/prod?sslkey=0")
}

func TestWebhookPostsMetadataAndRequiresHTTP200(t *testing.T) {
	c := qt.New(t)
	var payload webhookPayload
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		c.Assert(r.Method, qt.Equals, http.MethodPost)
		c.Assert(r.Header.Get("Content-Type"), qt.Equals, "application/json")
		c.Assert(json.NewDecoder(r.Body).Decode(&payload), qt.IsNil)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})}

	results, err := Runner{HTTPClient: client}.Execute(context.Background(), Options{
		Direction:          DirectionUp,
		DatabaseURL:        "postgres://app@db/prod",
		DisplayDatabaseURL: "postgres://app@db/prod",
		Dialect:            "postgres",
		CurrentVersion:     1,
		TargetVersion:      2,
		WebhookURL:         "https://ops.example/hooks/ptah",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(results, qt.DeepEquals, []Result{{Name: "webhook"}})
	c.Assert(payload, qt.DeepEquals, webhookPayload{
		Direction:          DirectionUp,
		Dialect:            "postgres",
		CurrentVersion:     1,
		TargetVersion:      2,
		DisplayDatabaseURL: "postgres://app@db/prod",
	})
}

func TestWebhookRejectsNonOKResponse(t *testing.T) {
	c := qt.New(t)
	client := &http.Client{Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusAccepted,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})}

	_, err := Runner{HTTPClient: client}.Execute(context.Background(), Options{
		Direction:  DirectionUp,
		WebhookURL: "https://ops.example/hooks/ptah",
	})

	c.Assert(err, qt.ErrorMatches, `up pre-flight webhook failed: expected HTTP 200, got 202`)
}

func TestWebhookNetworkErrorShowsOnlyTheOrigin(t *testing.T) {
	c := qt.New(t)
	client := &http.Client{Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, &url.Error{
			Op:  "Post",
			URL: "https://ops.example:9443/hooks/private-path?token=secret-token&env=prod",
			Err: errors.New("dial tcp: no route to host"),
		}
	})}

	_, err := Runner{HTTPClient: client}.Execute(context.Background(), Options{
		Direction:  DirectionUp,
		WebhookURL: "https://ops.example:9443/hooks/private-path?token=secret-token&env=prod",
	})

	c.Assert(err, qt.ErrorMatches, `up pre-flight webhook failed for https://ops\.example:9443: dial tcp: no route to host`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "secret-token")
}

// A webhook URL the request cannot be built from is refused in words that repeat
// nothing of its credentials, and the reason says what is wrong with it.
func TestWebhookRefusalRepeatsNoPartOfThePassword(t *testing.T) {
	c := qt.New(t)

	_, err := Runner{}.Execute(context.Background(), Options{
		Direction:  DirectionUp,
		WebhookURL: "https://hook:Pa5#5wordX9@ops.example/hooks/ptah",
	})

	c.Assert(err, qt.ErrorMatches, `up pre-flight webhook request: parse "https://hook:\*\*\*@ops\.example/hooks/ptah": the user name or password cannot be read as written; .*`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "Pa5")
	c.Assert(err.Error(), qt.Not(qt.Contains), "5wordX9")
}

func TestRedactedDatabaseURL_HidesAnAddressItCannotRead(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "a # in a password", url: "postgres://app:Pa5#5wordX9@db:5432/shop", want: "postgres://app@db:5432/shop"},
		{name: "a driver DSN with no scheme", url: "app:Pa55wordX9@tcp(db:3306)/shop", want: "app:***@tcp(db:3306)/shop"},
		{name: "a / in a DSN's password and no database", url: "mysql://app:Pa5/5wordX9@tcp(db:3306)", want: "mysql://app:***@tcp(db:3306)"},
		{name: "a / in a URL's password that reads as a path", url: "postgres://app:12345/5wordX9@db/shop", want: "postgres://app@db/shop"},
		{name: "a flag named for a key", url: "postgres://app@db/shop?allowPublicKeyRetrieval=true&token=api-token", want: "postgres://app@db/shop?allowPublicKeyRetrieval=true&token=redacted"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(redactedDatabaseURL(test.url), qt.Equals, test.want)
		})
	}
}

func TestDefaultHTTPClientDoesNotFollowRedirects(t *testing.T) {
	c := qt.New(t)
	requests := 0
	client := defaultHTTPClient()
	c.Assert(client.Timeout, qt.Equals, defaultWebhookTimeout)
	client.Transport = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		requests++
		return &http.Response{
			StatusCode: http.StatusFound,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     http.Header{"Location": []string{"https://ops.example/redirected"}},
		}, nil
	})

	_, err := Runner{HTTPClient: client}.Execute(context.Background(), Options{
		Direction:  DirectionUp,
		WebhookURL: "https://ops.example/hooks/ptah",
	})

	c.Assert(err, qt.ErrorMatches, `up pre-flight webhook failed: expected HTTP 200, got 302`)
	c.Assert(requests, qt.Equals, 1)
}

func TestPostgresDumpUsesConnectionCredentialsAndLibpqParameters(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}
	dir := t.TempDir()
	results, err := (Runner{CommandRunner: runner}).Execute(t.Context(), Options{
		Dialect: "postgres", PostgresDumpDir: dir,
		DatabaseURL: "postgres://" + url.UserPassword("app", "wrong").String() + "@db/prod?password=p%2Bq&pool_max_conns=4&search_path=app&statement_timeout=5&options=-c%20statement_timeout%3D0&sslmode=require",
	})
	c.Assert(err, qt.IsNil)
	c.Assert(runner.calls, qt.HasLen, 1)
	c.Assert(runner.calls[0].Args, qt.DeepEquals, []string{
		"--format=custom", "--file", results[0].Artifact, "--no-password",
		"postgres://app@db/prod?options=-c%20statement_timeout%3D0&sslmode=require",
	})
	c.Assert(runner.calls[0].Env, qt.DeepEquals, []string{"PGPASSWORD=p+q"})
}

func TestPostgresDumpRefusesKeyPassphrase(t *testing.T) {
	c := qt.New(t)
	runner := &fakeCommandRunner{}
	_, err := (Runner{CommandRunner: runner}).Execute(t.Context(), Options{
		Dialect: "postgres", PostgresDumpDir: t.TempDir(),
		DatabaseURL: "postgres://db/prod?sslpassword=private",
	})
	c.Assert(err, qt.ErrorMatches, "pg_dump pre-flight hook cannot pass sslpassword securely")
	c.Assert(runner.calls, qt.HasLen, 0)
}

func TestPostgresDumpQueryCredentials(t *testing.T) {
	c := qt.New(t)
	target, env, err := postgresDumpTarget(
		"postgres://db?database=app&user=alice&password=test&sslkey=key.pem&sslcert=cert.pem&passfile=pgpass")
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, "postgres://db?dbname=app&user=alice")
	c.Assert(env, qt.DeepEquals, []string{"PGPASSWORD=test", "PGPASSFILE=pgpass", "PGSSLCERT=cert.pem", "PGSSLKEY=key.pem"})
}

func TestPostgresDumpUsesLastParameterAndLiteralPlus(t *testing.T) {
	for _, query := range []string{
		"password=p+q&options=-c%20application_name%3Da+b&dbname=old&dbname=live",
		"password=first&password=p%2Bq&options=old&options=-c%20application_name%3Da%2Bb&dbname=old&database=live",
		"password=p+q&options=-c%20application_name%3Da+b&database=old&db%6Eame=live",
	} {
		t.Run(query, func(t *testing.T) {
			c := qt.New(t)
			target, env, err := postgresDumpTarget("postgres://app@db/prod?" + query)
			c.Assert(err, qt.IsNil)
			c.Assert(target, qt.Equals, "postgres://app@db/prod?dbname=live&options=-c%20application_name%3Da%2Bb")
			c.Assert(env, qt.DeepEquals, []string{"PGPASSWORD=p+q"})
		})
	}
}

func TestPostgresDumpRejectsInvalidEscape(t *testing.T) {
	c := qt.New(t)
	_, _, err := postgresDumpTarget("postgres://db/prod?password=secret%xx")
	c.Assert(err, qt.ErrorMatches, "pg_dump pre-flight hook found an invalid escape in a connection parameter")
}
