//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
)

// sentStatement is one statement with the values bound to it.
type sentStatement struct {
	text string
	args []any
}

// statementLog is a [sql.DB] that records each statement the reader sends.
type statementLog struct {
	*sql.DB
	mu         sync.Mutex
	statements []sentStatement
}

func (l *statementLog) record(text string, args []any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.statements = append(l.statements, sentStatement{text: text, args: args})
}

// QueryContext records query and sends it.
func (l *statementLog) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	l.record(query, args)
	return l.DB.QueryContext(ctx, query, args...)
}

// QueryRowContext records query and sends it.
func (l *statementLog) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	l.record(query, args)
	return l.DB.QueryRowContext(ctx, query, args...)
}

// readRoutines creates count routines for each of definitions, the text after
// the argument list, which may hold %d for the routine's number, in a database
// of their own, and reads them. It
// returns the body of each routine the read reports, by name, and the number
// of statements the read took.
func readRoutines(c *qt.C, engine dbtarget.Engine, caps capability.Capabilities, count int, definitions ...string) (map[string]string, int) {
	c.Helper()
	ctx, cancel := context.WithTimeout(c.Context(), 2*time.Minute)
	defer cancel()
	database := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, engine))
	defer database.cleanup()
	var script strings.Builder
	for i := range count {
		for j, definition := range definitions {
			fmt.Fprintf(&script, "CREATE FUNCTION f%d_%d(a int) %s;\n", j, i, strings.ReplaceAll(definition, "%d", fmt.Sprint(i)))
		}
	}
	_, err := database.db.ExecContext(ctx, script.String())
	c.Assert(err, qt.IsNil)
	log := &statementLog{DB: database.db}
	reader := postgres.NewPostgreSQLReaderWithCapabilities(log, "public", caps)

	schema, err := reader.ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
	read := make(map[string]string, len(schema.Functions))
	for _, function := range schema.Functions {
		read[function.Name] = function.Body
	}
	c.Assert(read, qt.HasLen, count*len(definitions))
	return read, len(log.statements)
}

// A read takes as many statements for four routines of each kind of SQL body
// as for one, and reports the body the server prints for each. With one
// statement for each such routine, a schema of some hundred routines costs
// seconds over a slow link.
func TestReadSQLStandardBodies_LiveStatementCountDoesNotGrow(t *testing.T) {
	c := qt.New(t)
	definitions := []string{"RETURNS int LANGUAGE sql RETURN a + %d", "RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT a - %d; END",
		"RETURNS int LANGUAGE sql AS 'SELECT a * %d'", "RETURNS void LANGUAGE sql AS ''"}

	_, one := readRoutines(c, dbtarget.PostgreSQL, capability.Postgres18(), 1, definitions...)
	read, four := readRoutines(c, dbtarget.PostgreSQL, capability.Postgres18(), 4, definitions...)

	c.Assert(four, qt.Equals, one)
	c.Assert(read["f0_3"], qt.Equals, "RETURN (a + 3)")
	c.Assert(read["f1_2"], qt.Equals, "BEGIN ATOMIC\n SELECT (a - 2);\nEND")
	c.Assert(read["f2_1"], qt.Equals, "SELECT a * 1")
	c.Assert(read["f3_0"], qt.Equals, "")
}

// PostgreSQL 13 has neither SQL-standard bodies nor the function that prints
// one. A read of a routine over an empty string, which looks like such a body
// in pg_proc, still succeeds there.
func TestReadSQLStandardBodies_LiveServerWithoutThem(t *testing.T) {
	c := qt.New(t)

	read, _ := readRoutines(c, dbtarget.PostgreSQL13, capability.Postgres13(), 2, "RETURNS int LANGUAGE sql AS 'SELECT a'", "RETURNS void LANGUAGE sql AS ''")

	c.Assert(read, qt.DeepEquals, map[string]string{"f0_0": "SELECT a", "f0_1": "SELECT a", "f1_0": "", "f1_1": ""})
}
