package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/serverdiag"
)

// passwordRunner records the statements a writer sends and answers each with
// refusal, which an error from the server stands for.
type passwordRunner struct {
	sent    []string
	refusal error
}

func (r *passwordRunner) BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error) {
	return nil, errors.New("no transactions")
}
func (r *passwordRunner) Exec(query string, args ...any) (sql.Result, error) {
	return r.ExecContext(context.Background(), query, args...)
}
func (r *passwordRunner) ExecContext(_ context.Context, query string, _ ...any) (sql.Result, error) {
	r.sent = append(r.sent, query)
	return nil, r.refusal
}
func (r *passwordRunner) Query(string, ...any) (*sql.Rows, error) {
	return nil, errors.New("no queries")
}
func (r *passwordRunner) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, errors.New("no queries")
}
func (r *passwordRunner) QueryRow(string, ...any) *sql.Row                         { return nil }
func (r *passwordRunner) QueryRowContext(context.Context, string, ...any) *sql.Row { return nil }

func passwordWriter(runner *passwordRunner) *postgres.PostgreSQLWriter {
	return postgres.NewPostgreSQLWriterForRunnerWithCapabilities(runner, "public", platform.Postgres, capability.Postgres18())
}

// The statement names the role's variable, and the server receives the
// password the run declared, or the one the environment holds, in its place,
// as a literal whose backslashes and quotes read the same whatever
// standard_conforming_strings is; ADR 0071.
func TestWriterSendsTheDeclaredPassword_HappyPath(t *testing.T) {
	t.Setenv("PTAH_SECRET_PASSWORD_OPS", "from-env")
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{name: "a created role", statement: "CREATE ROLE app WITH LOGIN PASSWORD $PTAH_SECRET_PASSWORD_APP NOSUPERUSER;",
			want: `CREATE ROLE app WITH LOGIN PASSWORD E'a\'b\\c' NOSUPERUSER;`},
		{name: "an altered role, in lower case", statement: "alter role app password $PTAH_SECRET_PASSWORD_APP",
			want: `alter role app password E'a\'b\\c'`},
		{name: "a variable the run did not declare comes from the environment", statement: "ALTER USER ops PASSWORD $PTAH_SECRET_PASSWORD_OPS;",
			want: `ALTER USER ops PASSWORD E'from-env';`},
		{name: "a statement that names no password is sent as written", statement: "SELECT '$PTAH_SECRET_PASSWORD_APP';",
			want: "SELECT '$PTAH_SECRET_PASSWORD_APP';"},
		{name: "a quoted reference that is no password", statement: "COMMENT ON ROLE app IS '$PTAH_SECRET_PASSWORD_APP';",
			want: "COMMENT ON ROLE app IS '$PTAH_SECRET_PASSWORD_APP';"},
		{name: "a password that holds a reference and more", statement: "ALTER ROLE app PASSWORD 'x$PTAH_SECRET_PASSWORD_APP';",
			want: "ALTER ROLE app PASSWORD 'x$PTAH_SECRET_PASSWORD_APP';"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runner := &passwordRunner{}
			ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": `a'b\c`})

			err := passwordWriter(runner).ExecuteSQL(ctx, tc.statement)

			c.Assert(err, qt.IsNil)
			c.Assert(runner.sent, qt.DeepEquals, []string{tc.want})
		})
	}
}

// A quoted reference is the password itself to the server, and anyone who knows
// the role's name can write it. It is refused in every spelling of a string,
// whether or not the variable is set, and nothing is sent.
func TestWriterRefusesAQuotedPasswordReference(t *testing.T) {
	const reference = "$PTAH_SECRET_PASSWORD_APP"
	tests := []struct {
		name      string
		statement string
		values    map[string]string
	}{
		{name: "a string", statement: "ALTER ROLE app PASSWORD '" + reference + "';", values: map[string]string{"PTAH_SECRET_PASSWORD_APP": "pw-SENTINEL"}},
		{name: "a variable nothing sets", statement: "CREATE ROLE app LOGIN PASSWORD '" + reference + "';"},
		{name: "an escape string", statement: "create user app with encrypted password E'" + reference + "' login;"},
		{name: "an escape string with an escaped dollar", statement: `ALTER USER app PASSWORD E'\` + reference + "';"},
		{name: "a dollar-quoted string", statement: "ALTER GROUP app PASSWORD $$" + reference + "$$;"},
		{name: "a tagged string", statement: "ALTER ROLE app PASSWORD /* set */ $q$" + reference + "$q$;"},
		{name: "a Unicode escape string", statement: "ALTER ROLE app PASSWORD U&'" + reference + "';"},
		{name: "another case", statement: "ALTER ROLE app PASSWORD '$ptah_secret_password_app';"},
		{name: "the second statement", statement: "SELECT 1; ALTER ROLE app PASSWORD '" + reference + "';"},
		{name: "the braces of a shell", statement: "ALTER ROLE app PASSWORD '${PTAH_SECRET_PASSWORD_APP}';"},
		{name: "spaces around it", statement: "ALTER ROLE app PASSWORD ' " + reference + " ';"},
		{name: "spaces around the braces", statement: "ALTER ROLE app PASSWORD E'\\t${PTAH_SECRET_PASSWORD_APP} ';"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runner := &passwordRunner{}
			writer := passwordWriter(runner)
			ctx := rolepassword.With(c.Context(), tc.values)
			const wantErr = `(?s).*a password variable is written in quotes: .* at offset \d+ would set that text as the role's password; ` +
				`write PASSWORD \$PTAH_SECRET_PASSWORD_APP without quotes`

			checkErr := writer.CheckStatement(ctx, tc.statement)
			err := writer.ExecuteSQL(ctx, tc.statement)

			c.Assert(checkErr, qt.ErrorMatches, wantErr)
			c.Assert(err, qt.ErrorMatches, wantErr)
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*SENTINEL.*`)
			c.Assert(runner.sent, qt.HasLen, 0)
		})
	}
}

func TestWriterSendsTheDeclaredPassword_FailurePath(t *testing.T) {
	statements := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "a variable nothing sets", statement: "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_MISSING;",
			wantErr: "a role's password comes from environment variable PTAH_SECRET_PASSWORD_MISSING, which is not set"},
		{name: "a reference outside the password", statement: "SELECT $PTAH_SECRET_PASSWORD_APP;",
			wantErr: `a password variable is referred to outside the password of CREATE ROLE or ALTER ROLE: \$PTAH_SECRET_PASSWORD_APP at offset 7; .*`},
		{name: "a reference in another case", statement: "CREATE ROLE app PASSWORD $ptah_secret_password_app;",
			wantErr: `.*\$ptah_secret_password_app is not spelled with the PTAH_SECRET_ prefix in upper case`},
	}
	for _, tc := range statements {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runner := &passwordRunner{}
			ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": "pw-SENTINEL"})

			err := passwordWriter(runner).ExecuteSQL(ctx, tc.statement)

			c.Assert(err, qt.ErrorMatches, tc.wantErr)
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*SENTINEL.*`)
			c.Assert(runner.sent, qt.HasLen, 0)
		})
	}
}

// CheckStatement answers what ExecuteSQL would answer before it sends, and sends
// nothing. A caller that reports what reached the server relies on both halves.
func TestWriterChecksAStatementWithoutSendingIt(t *testing.T) {
	statements := []struct {
		name      string
		statement string
		dryRun    bool
		wantErr   string
	}{
		{name: "no reference", statement: "CREATE TABLE app (id integer);"},
		{name: "a variable the run declared", statement: "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP;"},
		{name: "a variable nothing sets, in a dry run", statement: "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_MISSING;", dryRun: true},
		{name: "a variable nothing sets", statement: "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_MISSING;",
			wantErr: "a role's password comes from environment variable PTAH_SECRET_PASSWORD_MISSING, which is not set"},
		{name: "a reference outside the password", statement: "SELECT $PTAH_SECRET_PASSWORD_APP;",
			wantErr: `a password variable is referred to outside the password of CREATE ROLE or ALTER ROLE: \$PTAH_SECRET_PASSWORD_APP at offset 7; .*`},
	}
	for _, tc := range statements {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runner := &passwordRunner{}
			writer := passwordWriter(runner)
			writer.SetDryRun(tc.dryRun)
			ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": "pw"})

			err := writer.CheckStatement(ctx, tc.statement)

			c.Assert(errorText(err), qt.Matches, tc.wantErr)
			c.Assert(runner.sent, qt.HasLen, 0)
		})
	}
}

// errorText is err's message, and empty for no error.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// A refusal the server answers with loses the password, in each form the
// statement held it in, and still unwraps to the server's error; the SQL the
// error shows is the statement as written, with the variable.
func TestWriterKeepsThePasswordOutOfARefusal_FailurePath(t *testing.T) {
	c := qt.New(t)
	refusal := errors.New(`ERROR: syntax error at or near "pw'SENTINEL" (also E'pw\'SENTINEL')`)
	runner := &passwordRunner{refusal: refusal}
	ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": "pw'SENTINEL"})

	err := passwordWriter(runner).ExecuteSQL(ctx, "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP;")

	c.Assert(err, qt.ErrorIs, refusal)
	c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*SENTINEL.*`)
	c.Assert(err, qt.ErrorMatches, `(?s)SQL execution failed: .*\[secret\].*SQL: CREATE ROLE app PASSWORD \$PTAH_SECRET_PASSWORD_APP;`)
	c.Assert(runner.sent, qt.HasLen, 1)
}

// A password too short to take out of every word of the server's answer is
// taken out where the answer quotes it as the password, and the words that hold
// its letters keep their text, the role's own name among them.
func TestWriterKeepsAShortPasswordOutOfARefusal_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		password string
		refusal  string
		want     string
	}{
		{
			name:     "one character in an escape string",
			password: "x",
			refusal:  `ERROR: syntax error in CREATE ROLE app PASSWORD E'x' VALID UNTIL 'infinity'`,
			want:     `ERROR: syntax error in CREATE ROLE app PASSWORD E'[secret]' VALID UNTIL 'infinity'`,
		},
		{
			name:     "two characters inside the role's name",
			password: "ab",
			refusal:  `ERROR: cannot alter role "lab": ALTER ROLE lab PASSWORD 'ab'`,
			want:     `ERROR: cannot alter role "lab": ALTER ROLE lab PASSWORD '[secret]'`,
		},
		{
			name:     "the role's name",
			password: "app",
			refusal:  `ERROR: role "app" already exists: CREATE ROLE app PASSWORD 'app'`,
			want:     `ERROR: role "app" already exists: CREATE ROLE app PASSWORD '[secret]'`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			refusal := errors.New(test.refusal)
			runner := &passwordRunner{refusal: refusal}
			ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": test.password})

			err := passwordWriter(runner).ExecuteSQL(ctx, "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP;")

			c.Assert(err, qt.ErrorIs, refusal)
			c.Assert(err.Error(), qt.Contains, test.want)
		})
	}
}

// The server's own fields are read past the writer's message, from the driver
// error it wraps, and lose the password there too: a reader of the fields
// finds the redaction in the chain. The statement the server read is not the
// one the error shows, which the chain says as well.
func TestWriterKeepsThePasswordOutOfTheServerFields_FailurePath(t *testing.T) {
	c := qt.New(t)
	refusal := &pgconn.PgError{
		Code:     "42601",
		Message:  `syntax error at or near "pw'SENTINEL"`,
		Detail:   `the literal was E'pw\'SENTINEL'`,
		Hint:     "pw'SENTINEL",
		Position: 31,
	}
	runner := &passwordRunner{refusal: refusal}
	ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PASSWORD_APP": "pw'SENTINEL"})

	err := passwordWriter(runner).ExecuteSQL(ctx, "CREATE ROLE app PASSWORD $PTAH_SECRET_PASSWORD_APP;")

	c.Assert(serverdiag.Read(err, nil), qt.DeepEquals, &serverdiag.Answer{
		SQLState: "42601",
		Message:  `syntax error at or near "[secret]"`,
		Detail:   `the literal was E'[secret]'`,
		Hint:     "[secret]",
		Position: 31,
	})
	c.Assert(serverdiag.Rewritten(err), qt.IsTrue)
}

// The control: a statement that names no password variable is sent as
// written, and its error carries no redaction.
func TestWriterSendsAStatementWithoutAPasswordAsWritten(t *testing.T) {
	c := qt.New(t)
	refusal := &pgconn.PgError{Code: "42601", Message: `syntax error at or near "PASWORD"`, Position: 17}
	runner := &passwordRunner{refusal: refusal}

	err := passwordWriter(runner).ExecuteSQL(c.Context(), "CREATE ROLE app PASWORD 'x';")

	c.Assert(serverdiag.Read(err, nil), qt.DeepEquals, &serverdiag.Answer{
		SQLState: "42601", Message: `syntax error at or near "PASWORD"`, Position: 17,
	})
	c.Assert(serverdiag.Rewritten(err), qt.IsFalse)
}
