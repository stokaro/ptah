package roundingscan_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/rundiag"
)

// recorder is an executor that keeps each statement it is sent and answers
// err, with the state of the context each statement was sent on.
type recorder struct {
	sent     []string
	canceled []bool
	err      error
}

func (r *recorder) ExecuteSQL(ctx context.Context, sql string, _ ...any) error {
	r.sent = append(r.sent, sql)
	r.canceled = append(r.canceled, ctx.Err() != nil)
	return r.err
}

func (*recorder) IsDryRun() bool { return false }

func TestLockOf_HappyPath(t *testing.T) {
	tests := []struct {
		dialect     string
		wantTakes   bool
		wantSession bool
	}{
		{dialect: "postgres", wantTakes: true},
		{dialect: "sqlserver", wantTakes: true},
		{dialect: "mysql", wantTakes: true, wantSession: true},
		{dialect: "mariadb", wantTakes: true, wantSession: true},
		{dialect: "cockroachdb"},
		{dialect: "yugabytedb"},
		{dialect: "clickhouse"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			lock := roundingscan.LockOf(test.dialect)

			c.Assert(lock.Takes(), qt.Equals, test.wantTakes)
			c.Assert(lock.Session(), qt.Equals, test.wantSession)
		})
	}
}

// TestLockOf_AbsentSaysWhy pins the reason a warning gives on each engine
// without a lock, and the one an unregistered dialect gets.
func TestLockOf_AbsentSaysWhy(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: "cockroachdb", want: "CockroachDB has no LOCK TABLE and converts a column after the transaction commits"},
		{dialect: "yugabytedb", want: "YugabyteDB takes no table lock that keeps writers out unless the cluster enables table-level locks"},
		{dialect: "clickhouse", want: "ClickHouse has no table lock"},
		{dialect: "nosuch", want: `dialect "nosuch" states no table lock`},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.LockOf(test.dialect).Absent(), qt.Equals, test.want)
		})
	}
}

func TestLock_Take_HappyPath(t *testing.T) {
	tests := []struct {
		dialect string
		tables  []string
		want    []string
	}{
		{
			dialect: "postgres",
			tables:  []string{"orders", "app.lines"},
			want:    []string{`LOCK TABLE "orders" IN SHARE ROW EXCLUSIVE MODE`, `LOCK TABLE "app"."lines" IN SHARE ROW EXCLUSIVE MODE`},
		},
		{
			dialect: "sqlserver",
			tables:  []string{"dbo.orders"},
			want: []string{"DECLARE @granted int; EXEC @granted = sys.sp_getapplock @Resource = N'ptah value scan', " +
				"@LockMode = N'Exclusive', @LockOwner = N'Transaction'; " +
				"IF @granted < 0 THROW 51000, N'the value scan lock was not granted', 1; " +
				"SELECT TOP (1) 1 FROM [dbo].[orders] WITH (TABLOCK, HOLDLOCK)"},
		},
		{dialect: "mysql", tables: []string{"orders"}, want: []string{"LOCK TABLES `orders` WRITE"}},
		// A second LOCK TABLES releases the first, so one statement locks both.
		{dialect: "mariadb", tables: []string{"orders", "app.lines"}, want: []string{"LOCK TABLES `orders` WRITE, `app`.`lines` WRITE"}},
		{dialect: "clickhouse", tables: []string{"orders"}},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			exec := &recorder{}

			err := roundingscan.LockOf(test.dialect).Take(c.Context(), exec, test.tables)

			c.Assert(err, qt.IsNil)
			c.Assert(exec.sent, qt.DeepEquals, test.want)
		})
	}
}

func TestLock_Take_FailurePath(t *testing.T) {
	t.Run("a name that does not parse sends nothing", func(t *testing.T) {
		c := qt.New(t)
		exec := &recorder{}

		err := roundingscan.LockOf("postgres").Take(c.Context(), exec, []string{"orders", "a.b.c"})

		c.Assert(err, qt.ErrorMatches, `lock table "a.b.c" against writers: the table name does not parse`)
		c.Assert(exec.sent, qt.IsNil)
	})
	t.Run("the server refuses the lock", func(t *testing.T) {
		c := qt.New(t)
		refused := errors.New("lock timeout")
		exec := &recorder{err: refused}

		err := roundingscan.LockOf("postgres").Take(c.Context(), exec, []string{"orders"})

		c.Assert(err, qt.ErrorIs, refused)
		c.Assert(err, qt.ErrorMatches, `lock table "orders" against writers: lock timeout`)
	})
	t.Run("the server refuses the one statement for every table", func(t *testing.T) {
		c := qt.New(t)
		refused := errors.New("lock timeout")
		exec := &recorder{err: refused}

		err := roundingscan.LockOf("mysql").Take(c.Context(), exec, []string{"orders", "app.lines"})

		c.Assert(err, qt.ErrorIs, refused)
		c.Assert(err, qt.ErrorMatches, `lock table "orders", table "app.lines" against writers: lock timeout`)
	})
}

// TestLock_Release_OutlivesTheRun pins that a session's lock is released on a
// context the run's cancellation does not reach: a session left locked
// reaches no other table.
func TestLock_Release_OutlivesTheRun(t *testing.T) {
	tests := []struct {
		dialect      string
		wantSent     []string
		wantCanceled []bool
	}{
		{dialect: "mysql", wantSent: []string{"UNLOCK TABLES"}, wantCanceled: []bool{false}},
		{dialect: "postgres"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			exec := &recorder{}
			ctx, cancel := context.WithCancel(c.Context())
			cancel()

			err := roundingscan.LockOf(test.dialect).Release(ctx, exec)

			c.Assert(err, qt.IsNil)
			c.Assert(exec.sent, qt.DeepEquals, test.wantSent)
			c.Assert(exec.canceled, qt.DeepEquals, test.wantCanceled)
		})
	}
}

func TestConverts(t *testing.T) {
	change := roundingscan.Change{Table: "orders", Column: "amount", HeldType: "numeric(10,2)", DeclaredType: "numeric(10,1)"}
	tests := []struct {
		name      string
		dialect   string
		statement string
		want      bool
	}{
		{name: "the column's type change", dialect: "postgres", statement: `ALTER TABLE "orders" ALTER COLUMN "amount" TYPE numeric(10,1)`, want: true},
		{name: "another column", dialect: "postgres", statement: `ALTER TABLE "orders" ALTER COLUMN "total" TYPE numeric(10,1)`},
		{name: "another table", dialect: "postgres", statement: `ALTER TABLE "lines" ALTER COLUMN "amount" TYPE numeric(10,1)`},
		{name: "a default on the column", dialect: "postgres", statement: `ALTER TABLE "orders" ALTER COLUMN "amount" SET DEFAULT 0`},
		{name: "a MODIFY", dialect: "mysql", statement: "ALTER TABLE `orders` MODIFY COLUMN `amount` decimal(10,1) NOT NULL", want: true},
		{name: "a statement the parser cannot read that names both", dialect: "postgres", statement: `ALTER TABLE "orders" ALTER COLUMN "amount" TYPE numeric(10,1) USING round("amount", 1) ~~~`, want: true},
		{name: "a MySQL executable comment", dialect: "mysql", statement: "/*!80000 ALTER TABLE `orders` MODIFY COLUMN `amount` decimal(10,1) */", want: true},
		{name: "a MariaDB executable comment on MariaDB", dialect: "mariadb", statement: "/*M!100500 ALTER TABLE orders MODIFY amount decimal(10,1) */", want: true},
		{name: "a MariaDB executable comment on MySQL, which skips it", dialect: "mysql", statement: "/*M!100500 ALTER TABLE orders MODIFY amount decimal(10,1) */"},
		{name: "a SQL Server SET before the ALTER", dialect: "sqlserver", statement: "SET NOCOUNT ON\nALTER TABLE orders ALTER COLUMN amount decimal(10,1)", want: true},
		{name: "a SQL Server ALTER an IF runs", dialect: "sqlserver", statement: "IF 1 = 1 ALTER TABLE orders ALTER COLUMN amount decimal(10,1)", want: true},
		{name: "a SQL Server batch that names the column and converts another", dialect: "sqlserver", statement: "UPDATE orders SET amount = 0\nALTER TABLE orders ALTER COLUMN total decimal(10,1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Converts(test.dialect, test.statement, change), qt.Equals, test.want)
		})
	}
}

func TestReferencedTables(t *testing.T) {
	tests := []struct {
		name, statement string
		want            []string
	}{
		{name: "every parent, in order", want: []string{"parent", "app.tenant"},
			statement: "ALTER TABLE prices MODIFY amount decimal(8,1), ADD CONSTRAINT fk1 FOREIGN KEY (pid) REFERENCES parent(id), " +
				"ADD FOREIGN KEY (tid) REFERENCES `app`.`tenant`(id)"},
		{name: "a name in double quotes", want: []string{"parent"}, statement: `ALTER TABLE prices ADD FOREIGN KEY (pid) REFERENCES "parent"(id)`},
		{name: "a column of that name", statement: "ALTER TABLE prices MODIFY `references` decimal(8,1)"},
		{name: "a word in a literal", statement: "ALTER TABLE prices MODIFY amount decimal(8,1) COMMENT 'REFERENCES parent(id)'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(roundingscan.ReferencedTables(platform.MySQL, test.statement), qt.DeepEquals, test.want)
		})
	}
}

func TestTables_FirstAppearanceOrder(t *testing.T) {
	c := qt.New(t)
	changes := []roundingscan.Change{
		{Table: "orders", Column: "a"}, {Table: "lines", Column: "b"}, {Table: "orders", Column: "c"},
	}

	c.Assert(roundingscan.Tables(changes), qt.DeepEquals, []string{"orders", "lines"})
}

// TestWarnUnlocked_WritesEachTableBeforeTheChange pins that a run hears of each
// table, with the reason, when the warning is raised rather than when the run
// ends, since the conversion it warns of runs next.
func TestWarnUnlocked_WritesEachTableBeforeTheChange(t *testing.T) {
	c := qt.New(t)
	var stream bytes.Buffer
	ctx := rundiag.With(c.Context(), rundiag.New(rundiag.Options{Stream: &stream}))

	roundingscan.WarnUnlocked(ctx, []string{"orders", "app.lines"}, "the engine has no table lock")

	c.Assert(stream.String(), qt.Contains, `the values of table "orders" are read before its column type change without a lock `+
		`that keeps writers out, because the engine has no table lock: a value written between the read and the change `+
		`is converted without being read`)
	c.Assert(stream.String(), qt.Contains, `the values of table "app.lines" are read before its column type change`)
}

// TestWarnUnlocked_NoTableWritesNothing is the control: no table, no warning.
func TestWarnUnlocked_NoTableWritesNothing(t *testing.T) {
	c := qt.New(t)
	var stream bytes.Buffer
	ctx := rundiag.With(c.Context(), rundiag.New(rundiag.Options{Stream: &stream}))

	roundingscan.WarnUnlocked(ctx, nil, "the engine has no table lock")

	c.Assert(stream.String(), qt.Equals, "")
}
