package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// On a dialect whose grammar states CaseDefaults, IntervalDefaults and
// WordCasts, a default written without parentheses may be a CASE expression,
// a name or a number with a `::` cast after it, or an expression that opens
// with INTERVAL, and CASE and INTERVAL may have a sign before them.
// ClickHouse 24.10 and 26.11 take each and store it as they store it in
// parentheses. The default ends where one written in parentheses
// ends: at a comma, at a clause of the column, or at a clause an owner reads,
// such as CODEC and TTL. A clause word inside a CASE expression, such as the
// NULL of THEN NULL, is the expression's.
func TestParse_BareDefaultExpression_HappyPath(t *testing.T) {
	rows := []struct {
		name           string
		column         string
		wantExpression string
		wantComment    string
	}{
		{name: "a searched CASE", column: "x Int32 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END", wantExpression: "CASE WHEN id > 0 THEN 1 ELSE 0 END"},
		{name: "a simple CASE in lower case", column: "x Int32 DEFAULT case id when 1 then 2 end", wantExpression: "case id when 1 then 2 end"},
		{name: "a CASE with a NULL branch", column: "x Nullable(Int32) DEFAULT CASE WHEN id > 0 THEN NULL ELSE 1 END", wantExpression: "CASE WHEN id > 0 THEN NULL ELSE 1 END"},
		{name: "a CASE inside a CASE", column: "x Int32 DEFAULT CASE WHEN id > 0 THEN CASE WHEN id > 1 THEN 2 ELSE 1 END ELSE 0 END", wantExpression: "CASE WHEN id > 0 THEN CASE WHEN id > 1 THEN 2 ELSE 1 END ELSE 0 END"},
		{name: "a NOT inside a CASE", column: "x Int32 DEFAULT CASE WHEN NOT id THEN 1 END", wantExpression: "CASE WHEN NOT id THEN 1 END"},
		{name: "an operator after a CASE", column: "x Int32 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END + 1", wantExpression: "CASE WHEN id > 0 THEN 1 ELSE 0 END + 1"},
		{name: "a cast after a CASE", column: "x Int64 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64", wantExpression: "CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64"},
		{name: "a CASE with a NULL branch after an operator", column: "x Nullable(Int32) DEFAULT 1 + CASE WHEN id > 0 THEN NULL ELSE 1 END", wantExpression: "1 + CASE WHEN id > 0 THEN NULL ELSE 1 END"},
		{name: "a name spelled end after an operator", column: "x Int32 DEFAULT 1 + end", wantExpression: "1 + end"},
		{name: "a cast after a name", column: "x Int64 DEFAULT id::Int64", wantExpression: "id::Int64"},
		{name: "a cast with type arguments after a name", column: "x Nullable(Int64) DEFAULT id::Nullable(Int64)", wantExpression: "id::Nullable(Int64)"},
		{name: "an operator after a cast name", column: "x Int64 DEFAULT id::Int64 + 1", wantExpression: "id::Int64 + 1"},
		{name: "a sign before a cast name", column: "x Int64 DEFAULT -id::Int64", wantExpression: "-id::Int64"},
		{name: "a cast after a number", column: "x Int32 DEFAULT 010::Int32", wantExpression: "010::Int32"},
		{name: "an INTERVAL with its unit in the string", column: "x DateTime DEFAULT INTERVAL '1 day' + now()", wantExpression: "INTERVAL '1 day' + now()"},
		{name: "an INTERVAL with a unit word", column: "x DateTime DEFAULT INTERVAL 1 DAY + now()", wantExpression: "INTERVAL 1 DAY + now()"},
		{name: "an INTERVAL alone", column: "x IntervalDay DEFAULT INTERVAL 1 DAY", wantExpression: "INTERVAL 1 DAY"},
		{name: "a COMMENT after a CASE", column: "x Int32 DEFAULT CASE WHEN id > 0 THEN 1 END COMMENT 'c'", wantExpression: "CASE WHEN id > 0 THEN 1 END", wantComment: "c"},
		{name: "a COMMENT after a cast name", column: "x Int64 DEFAULT id::Int64 COMMENT 'c'", wantExpression: "id::Int64", wantComment: "c"},
		{name: "a COMMENT after an INTERVAL", column: "x IntervalDay DEFAULT INTERVAL 1 DAY COMMENT 'c'", wantExpression: "INTERVAL 1 DAY", wantComment: "c"},
		{name: "a CODEC after a CASE", column: "x Int32 DEFAULT CASE WHEN id > 0 THEN 1 END CODEC(ZSTD(1))", wantExpression: "CASE WHEN id > 0 THEN 1 END"},
		{name: "a TTL after an INTERVAL", column: "x DateTime DEFAULT INTERVAL 1 DAY + d TTL d + INTERVAL 1 DAY", wantExpression: "INTERVAL 1 DAY + d"},
		{name: "a minus before a CASE", column: "x Int32 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END", wantExpression: "-CASE WHEN id > 0 THEN 1 ELSE 0 END"},
		{name: "a minus and a space before a CASE", column: "x Int32 DEFAULT - case id when 1 then 2 end * 2", wantExpression: "-case id when 1 then 2 end * 2"},
		{name: "a plus before a CASE", column: "x Int32 DEFAULT +CASE WHEN id > 0 THEN 1 END", wantExpression: "+CASE WHEN id > 0 THEN 1 END"},
		{name: "a cast after a signed CASE", column: "x Int64 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64", wantExpression: "-CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64"},
		{name: "a signed CASE with a NULL branch", column: "x Nullable(Int32) DEFAULT -CASE WHEN id > 0 THEN NULL ELSE 1 END", wantExpression: "-CASE WHEN id > 0 THEN NULL ELSE 1 END"},
		{name: "a minus before an INTERVAL", column: "x DateTime DEFAULT -INTERVAL 1 DAY + d", wantExpression: "-INTERVAL 1 DAY + d"},
		{name: "a plus before an INTERVAL string", column: "x DateTime DEFAULT +INTERVAL '1 day' + d", wantExpression: "+INTERVAL '1 day' + d"},
		{name: "a cast after an INTERVAL", column: "x IntervalDay DEFAULT INTERVAL 1 DAY::IntervalDay", wantExpression: "INTERVAL 1 DAY::IntervalDay"},
		{name: "a cast inside an INTERVAL", column: "x DateTime DEFAULT INTERVAL id::UInt8 DAY + d", wantExpression: "INTERVAL id::UInt8 DAY + d"},
		{name: "a COMMENT after a signed CASE", column: "x Int32 DEFAULT -CASE WHEN id > 0 THEN 1 END COMMENT 'c'", wantExpression: "-CASE WHEN id > 0 THEN 1 END", wantComment: "c"},
		{name: "a TTL after a signed INTERVAL", column: "x DateTime DEFAULT -INTERVAL 1 DAY + d TTL d + INTERVAL 1 DAY", wantExpression: "-INTERVAL 1 DAY + d"},
		{name: "a CASE that reads a name spelled end in a call", column: "x Nullable(Int32) DEFAULT CASE WHEN dateDiff('day', d, end) > 0 THEN NULL ELSE 1 END", wantExpression: "CASE WHEN dateDiff('day', d, end) > 0 THEN NULL ELSE 1 END"},
		{name: "a cast to a type of two words", column: "x Float64 DEFAULT id::double precision + 1", wantExpression: "id::double precision + 1"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, d DateTime, "+row.column+", z UInt8) ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 4)
			c.Assert(table.Columns[2].Default, qt.IsNotNil)
			c.Assert(table.Columns[2].Default.Expression, qt.Equals, row.wantExpression)
			c.Assert(table.Columns[2].Comment, qt.Equals, row.wantComment)
			c.Assert(table.Columns[3].Name, qt.Equals, "z")
		})
	}
}

// A computed column reads a CASE expression, a cast name and an expression
// that opens with INTERVAL as a DEFAULT does. A word that opens a column
// clause, written right after the kind, is the first operand of the expression,
// as ClickHouse 24.10 and 26.11 read it: the columns ttl, codec, comment and
// statistics, and the NOT before an operand. Read as the clause, the
// expression after MATERIALIZED or ALIAS is refused, and the one after
// EPHEMERAL is lost to a column TTL.
func TestParse_BareComputedExpression_HappyPath(t *testing.T) {
	rows := []struct {
		name           string
		column         string
		wantKind       string
		wantExpression string
	}{
		{name: "a CASE", column: "x Nullable(Int32) MATERIALIZED CASE WHEN id > 0 THEN NULL END", wantKind: "MATERIALIZED", wantExpression: "CASE WHEN id > 0 THEN NULL END"},
		{name: "a cast name", column: "x Int64 ALIAS id::Int64", wantKind: "ALIAS", wantExpression: "id::Int64"},
		{name: "an INTERVAL", column: "x DateTime EPHEMERAL INTERVAL 1 HOUR + d", wantKind: "EPHEMERAL", wantExpression: "INTERVAL 1 HOUR + d"},
		{name: "a CASE before a CODEC", column: "x Int32 MATERIALIZED CASE WHEN id > 0 THEN 1 END CODEC(ZSTD(1))", wantKind: "MATERIALIZED", wantExpression: "CASE WHEN id > 0 THEN 1 END"},
		{name: "a signed CASE", column: "x Int32 ALIAS -CASE WHEN id > 0 THEN 1 ELSE 0 END", wantKind: "ALIAS", wantExpression: "-CASE WHEN id > 0 THEN 1 ELSE 0 END"},
		{name: "a signed INTERVAL", column: "x DateTime MATERIALIZED -INTERVAL 1 HOUR + d", wantKind: "MATERIALIZED", wantExpression: "-INTERVAL 1 HOUR + d"},
		{name: "a CASE that reads a name spelled end in a call", column: "x Nullable(Int32) MATERIALIZED CASE WHEN dateDiff('day', d, end) > 0 THEN NULL ELSE 1 END", wantKind: "MATERIALIZED", wantExpression: "CASE WHEN dateDiff('day', d, end) > 0 THEN NULL ELSE 1 END"},
		{name: "a name spelled statistics", column: "x UInt8 MATERIALIZED statistics + 1", wantKind: "MATERIALIZED", wantExpression: "statistics + 1"},
		{name: "a name spelled settings", column: "x UInt8 ALIAS settings", wantKind: "ALIAS", wantExpression: "settings"},
		{name: "a name spelled ttl", column: "x UInt8 MATERIALIZED ttl + 1", wantKind: "MATERIALIZED", wantExpression: "ttl + 1"},
		{name: "a name spelled codec", column: "x UInt8 ALIAS codec", wantKind: "ALIAS", wantExpression: "codec"},
		{name: "a name spelled comment", column: "x UInt8 MATERIALIZED comment + 1", wantKind: "MATERIALIZED", wantExpression: "comment + 1"},
		{name: "a NOT", column: "x UInt8 ALIAS NOT id", wantKind: "ALIAS", wantExpression: "NOT id"},
		{name: "a name spelled ttl before a TTL", column: "x UInt8 MATERIALIZED ttl TTL d + INTERVAL 1 DAY", wantKind: "MATERIALIZED", wantExpression: "ttl"},
		{name: "a name spelled codec before a CODEC", column: "x UInt8 MATERIALIZED codec CODEC(ZSTD(1))", wantKind: "MATERIALIZED", wantExpression: "codec"},
		{name: "a name spelled ttl after an EPHEMERAL", column: "x UInt8 EPHEMERAL ttl + 1", wantKind: "EPHEMERAL", wantExpression: "ttl + 1"},
		{name: "a name spelled codec after an EPHEMERAL", column: "x UInt8 EPHEMERAL codec", wantKind: "EPHEMERAL", wantExpression: "codec"},
		{name: "a name spelled statistics after an EPHEMERAL", column: "x UInt8 EPHEMERAL statistics + 1", wantKind: "EPHEMERAL", wantExpression: "statistics + 1"},
		{name: "a name spelled alias after an EPHEMERAL", column: "x UInt8 EPHEMERAL alias", wantKind: "EPHEMERAL", wantExpression: "alias"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, d DateTime, "+row.column+", z UInt8) ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 4)
			c.Assert(table.Columns[2].GeneratedKind, qt.Equals, row.wantKind)
			c.Assert(table.Columns[2].GeneratedExpression, qt.Equals, row.wantExpression)
			c.Assert(table.Columns[3].Name, qt.Equals, "z")
		})
	}
}

// A CASE expression that the default does not close with END is refused
// where it opens, with a sign before it or without. A shift and a tuple in a
// group of its own are refused inside a CASE as outside one. A column's
// STATISTICS, which the parser does not read, ends a CASE expression and is
// refused. A TTL right after MATERIALIZED or EPHEMERAL is the name ttl, so the
// column definition is refused at the word after it, where ClickHouse 24.10
// and 26.11 answer a syntax error.
// A `::` cast after a number with a sign stays refused: ClickHouse stores
// -1::Int32 as CAST('-1', 'Int32'), with the sign inside the string, and the
// comparison does not read it.
func TestParse_BareDefaultExpression_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		column  string
		wantErr string
	}{
		{
			name:    "a CASE without END before a comma",
			column:  "x Int32 DEFAULT CASE WHEN id > 0 THEN 1, z UInt8",
			wantErr: `line 1, column 56: expected default value: unterminated CASE expression in default: END does not follow it`,
		},
		{
			name:    "a CASE without END before the closing parenthesis",
			column:  "x Int32 DEFAULT CASE WHEN id > 0 THEN 1",
			wantErr: `line 1, column 56: expected default value: unterminated CASE expression in default: END does not follow it`,
		},
		{
			name:    "a CASE inside a CASE without END",
			column:  "x Int32 DEFAULT CASE WHEN id > 0 THEN CASE WHEN id > 1 THEN 2 END",
			wantErr: `line 1, column 56: expected default value: unterminated CASE expression in default: END does not follow it`,
		},
		{
			name:   "a shift inside a CASE",
			column: "x Int32 DEFAULT CASE WHEN id > 0 THEN id << 1 END",
			wantErr: `line 1, column 81: expected default value: CASE WHEN id > 0 THEN id continues with << outside parentheses: ` +
				`ClickHouse 24.10 and 26.10 have no shift operator and answer a syntax error at << and >>; write bitShiftLeft\(a, b\) or bitShiftRight\(a, b\)`,
		},
		{
			name:   "a tuple in a group of its own inside a CASE",
			column: "x Int32 DEFAULT CASE WHEN id IN ((1, 2)) THEN 1 END",
			wantErr: `line 1, column 72: expected default value: CASE WHEN id IN \(\(1, 2\)\) THEN 1 END writes the tuple \(1, 2\) in a group of its own: ` +
				`write \(1, 2\) for the tuple, or tuple\(\(1, 2\)\) for a tuple that holds it; ClickHouse 24.10 reads .*`,
		},
		{
			name:    "a STATISTICS after a CASE",
			column:  "x Int32 DEFAULT CASE WHEN id > 0 THEN 1 END STATISTICS(tdigest)",
			wantErr: `line 1, column 84: unsupported column attribute: STATISTICS`,
		},
		{
			name:    "a cast after a signed number",
			column:  "x Int32 DEFAULT -1::Int32",
			wantErr: `line 1, column 58: expected ',' or '\)' after table element`,
		},
		{
			name:    "a signed CASE without END",
			column:  "x Int32 DEFAULT -CASE WHEN id > 0 THEN 1",
			wantErr: `line 1, column 57: expected default value: unterminated CASE expression in default: END does not follow it`,
		},
		{
			name:   "a shift inside a signed CASE",
			column: "x Int32 DEFAULT -CASE WHEN id > 0 THEN id << 1 END",
			wantErr: `line 1, column 82: expected default value: CASE WHEN id > 0 THEN id continues with << outside parentheses: ` +
				`ClickHouse 24.10 and 26.10 have no shift operator and answer a syntax error at << and >>; write bitShiftLeft\(a, b\) or bitShiftRight\(a, b\)`,
		},
		{
			name:    "a STATISTICS after a signed INTERVAL",
			column:  "x DateTime DEFAULT -INTERVAL 1 DAY + d STATISTICS(tdigest)",
			wantErr: `line 1, column 79: unsupported column attribute: STATISTICS`,
		},
		{
			name:    "a TTL right after a MATERIALIZED",
			column:  "x DateTime MATERIALIZED TTL d + INTERVAL 1 DAY",
			wantErr: `line 1, column 68: unsupported column attribute: D`,
		},
		{
			name:    "a TTL right after an EPHEMERAL",
			column:  "x DateTime EPHEMERAL TTL d + INTERVAL 1 DAY",
			wantErr: `line 1, column 65: unsupported column attribute: D`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, d DateTime, "+row.column+") ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A dialect whose grammar states none of CaseDefaults, IntervalDefaults and
// WordCasts reads CASE and INTERVAL as a value, with a sign before it or
// without, so the column definition is refused at the word after it, or at the
// sign where the dialect takes an operator only in parentheses, and refuses a
// `::` after a name. A cast after a string, a call or a group is read on every
// engine.
func TestParse_BareDefaultExpression_WithoutGrammar(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		column  string
		wantErr string
	}{
		{name: "a CASE on PostgreSQL", dialect: platform.Postgres, column: "x integer DEFAULT CASE WHEN true THEN 1 END", wantErr: `line 1, column 52: unsupported column attribute: WHEN`},
		{name: "a cast name on PostgreSQL", dialect: platform.Postgres, column: "x text DEFAULT CURRENT_USER::text", wantErr: `line 1, column 56: expected ',' or '\)' after table element`},
		{name: "an INTERVAL on PostgreSQL", dialect: platform.Postgres, column: "x interval DEFAULT INTERVAL '1 day'", wantErr: `line 1, column 57: expected ',' or '\)' after table element`},
		{name: "a CASE on CockroachDB", dialect: platform.CockroachDB, column: "x integer DEFAULT CASE WHEN true THEN 1 END", wantErr: `line 1, column 52: unsupported column attribute: WHEN`},
		{name: "a CASE on MySQL", dialect: platform.MySQL, column: "x integer DEFAULT CASE WHEN true THEN 1 END", wantErr: `line 1, column 52: unsupported column attribute: WHEN`},
		{name: "a CASE on SQLite", dialect: platform.SQLite, column: "x integer DEFAULT CASE WHEN 1 THEN 1 END", wantErr: `line 1, column 52: unsupported column attribute: WHEN`},
		{name: "a CASE on SQL Server", dialect: platform.SQLServer, column: "x int DEFAULT CASE WHEN 1 = 1 THEN 1 END", wantErr: `line 1, column 48: unsupported column attribute: WHEN`},
		{name: "a CASE on Oracle", dialect: platform.Oracle, column: "x NUMBER DEFAULT CASE WHEN 1 = 1 THEN 1 END", wantErr: `line 1, column 51: unsupported column attribute: WHEN`},
		{name: "a signed CASE on PostgreSQL", dialect: platform.Postgres, column: "x integer DEFAULT -CASE WHEN true THEN 1 END", wantErr: `line 1, column 53: unsupported column attribute: WHEN`},
		{name: "a signed INTERVAL on PostgreSQL", dialect: platform.Postgres, column: "x interval DEFAULT -INTERVAL '1 day'", wantErr: `line 1, column 58: expected ',' or '\)' after table element`},
		{name: "a signed CASE on MySQL", dialect: platform.MySQL, column: "x integer DEFAULT -CASE WHEN true THEN 1 END", wantErr: `line 1, column 47: expected default value: -CASE is an operator expression outside parentheses: write DEFAULT \(-CASE\); MySQL 26.10 .*`},
		{name: "a signed CASE on SQLite", dialect: platform.SQLite, column: "x integer DEFAULT +CASE WHEN 1 THEN 1 END", wantErr: `line 1, column 47: expected default value: \+CASE is an operator expression outside parentheses: write DEFAULT \(\+CASE\); SQLite 3.54 .*`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, row.dialect, "CREATE TABLE t (id integer, "+row.column+");")

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A string with a cast after it keeps its value and the cast on PostgreSQL,
// a call keeps its cast in the expression, and a group keeps the cast written
// after it.
func TestParse_DefaultCastWithoutWordCasts_HappyPath(t *testing.T) {
	rows := []struct {
		name   string
		column string
		want   ast.DefaultValue
	}{
		{name: "a string", column: "x text DEFAULT 'x'::text", want: ast.DefaultValue{Value: "'x'::text", ValueSet: true}},
		{name: "a call", column: "x date DEFAULT now()::date", want: ast.DefaultValue{Expression: "now()::date"}},
		{name: "a group", column: "x date DEFAULT (now())::date", want: ast.DefaultValue{Expression: "(now())::date"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.Postgres, "CREATE TABLE t (id integer, "+row.column+");")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 2)
			c.Assert(table.Columns[1].Default, qt.DeepEquals, &row.want)
		})
	}
}
