package chengine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chengine"
)

// engineFullWithEveryClause is a table that declares all six, in the order the
// server emits them. Measured on ClickHouse 26.7.5.10.
const engineFullWithEveryClause = "ReplacingMergeTree(ver) PARTITION BY toYYYYMM(day) " +
	"PRIMARY KEY (day) ORDER BY (day, id) SAMPLE BY id TTL day + toIntervalDay(90) " +
	"SETTINGS index_granularity = 4096"

// TestStored_TakesTheEngineWithItsParameters pins the engine.
//
// system.tables.engine reports the bare family name, so a ReplacingMergeTree
// keyed on a version column comes back as "ReplacingMergeTree" and replays
// without the column it deduplicates by -- silently, because the result is a
// valid ReplacingMergeTree that merges on nothing (stokaro/ptah#2198).
func TestStored_TakesTheEngineWithItsParameters(t *testing.T) {
	tests := []struct {
		name       string
		engineFull string
		want       string
	}{
		{
			name:       "an engine with a parameter and every clause",
			engineFull: engineFullWithEveryClause,
			want:       "ReplacingMergeTree(ver)",
		},
		{
			name:       "a bare engine",
			engineFull: "MergeTree ORDER BY id SETTINGS index_granularity = 8192",
			want:       "MergeTree",
		},
		{
			// The control: an engine with nothing after it must not be cut.
			name:       "an engine with no clauses at all",
			engineFull: "Memory",
			want:       "Memory",
		},
		{
			// A parameter that is itself a clause word lives inside the
			// parentheses, so nesting alone already answered this one.
			name:       "a parameter spelled like a clause",
			engineFull: "ReplacingMergeTree(ttl) ORDER BY id",
			want:       "ReplacingMergeTree(ttl)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chengine.Stored(test.engineFull).Engine, qt.Equals, test.want)
		})
	}
}

// TestStored_SplitsEveryClause pins the whole split.
//
// TTL and SETTINGS have no column of their own in system.tables, so engine_full
// is the only place they exist; a table replayed without its TTL keeps rows it
// was configured to delete. The four key clauses are pinned beside them because
// the parse has to recognize them to find where the other two begin.
func TestStored_SplitsEveryClause(t *testing.T) {
	c := qt.New(t)

	c.Assert(chengine.Stored(engineFullWithEveryClause), qt.Equals, chengine.Clauses{
		Engine:      "ReplacingMergeTree(ver)",
		PartitionBy: "toYYYYMM(day)",
		PrimaryKey:  "(day)",
		OrderBy:     "(day, id)",
		SampleBy:    "id",
		TTL:         "day + toIntervalDay(90)",
		Settings:    "index_granularity = 4096",
	})
}

// TestStored_AColumnNamedLikeAClauseIsAColumn is the defect this parse
// replaced a keyword search to fix.
//
// A clause keyword is a legal column name, and searching the text for one finds
// the column. Measured on ClickHouse 26.7.5.10, each of these is a table the
// server created and reported:
//
//   - `ORDER BY settings` was read as a settings clause, and the description
//     replayed `SETTINGS SETTINGS index_granularity = 8192` -- a statement no
//     server accepts;
//   - `PARTITION BY settings ORDER BY id` lost the settings clause entirely,
//     because the body found after the column began with the next keyword;
//   - `ORDER BY ttl` offered a TTL clause where the table has none, and a TTL
//     nobody declared deletes rows.
//
// What tells them apart is position: a clause keyword never stands where an
// expression is expected (stokaro/ptah#2198).
func TestStored_AColumnNamedLikeAClauseIsAColumn(t *testing.T) {
	tests := []struct {
		name       string
		engineFull string
		want       chengine.Clauses
	}{
		{
			name:       "a column named settings in the sorting key",
			engineFull: "MergeTree ORDER BY settings SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "settings",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column named settings in the partition key",
			engineFull: "MergeTree PARTITION BY settings ORDER BY id SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:      "MergeTree",
				PartitionBy: "settings",
				OrderBy:     "id",
				Settings:    "index_granularity = 8192",
			},
		},
		{
			name:       "a column named ttl in the sorting key",
			engineFull: "MergeTree ORDER BY ttl SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "ttl",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column named settings in the sampling key",
			engineFull: "MergeTree ORDER BY (settings, id) SAMPLE BY settings SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "(settings, id)",
				SampleBy: "settings",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column named settings inside a TTL expression",
			engineFull: "MergeTree ORDER BY id TTL d + toIntervalDay(settings) SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "id",
				TTL:      "d + toIntervalDay(settings)",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column compared after WHERE, AND and NOT",
			engineFull: "MergeTree ORDER BY id TTL d + toIntervalDay(1) DELETE WHERE settings = 1 AND ttl > 2 AND NOT settings SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "id",
				TTL:      "d + toIntervalDay(1) DELETE WHERE settings = 1 AND ttl > 2 AND NOT settings",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column a TTL rule groups by and sets",
			engineFull: "MergeTree ORDER BY settings TTL d + toIntervalDay(1) GROUP BY settings SET ttl = max(ttl) SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "settings",
				TTL:      "d + toIntervalDay(1) GROUP BY settings SET ttl = max(ttl)",
				Settings: "index_granularity = 8192",
			},
		},
		{
			name:       "a column after a word operator in a partition key",
			engineFull: "MergeTree PARTITION BY (id > 0) OR ttl ORDER BY name LIKE settings TTL d SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:      "MergeTree",
				PartitionBy: "(id > 0) OR ttl",
				OrderBy:     "name LIKE settings",
				TTL:         "d",
				Settings:    "index_granularity = 8192",
			},
		},
		{
			name:       "a clause after a word that ends an operand",
			engineFull: "MergeTree ORDER BY id DESC TTL d DELETE WHERE name IS NOT NULL SETTINGS index_granularity = 8192",
			want: chengine.Clauses{
				Engine:   "MergeTree",
				OrderBy:  "id DESC",
				TTL:      "d DELETE WHERE name IS NOT NULL",
				Settings: "index_granularity = 8192",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chengine.Stored(test.engineFull), qt.Equals, test.want)
		})
	}
}

// TestStored_AnswersEmptyForAClauseTheTableHasNot is the control.
//
// A table without a TTL must not gain one: the renderer emits a clause for every
// non-empty value, and a TTL nobody declared would start deleting rows.
func TestStored_AnswersEmptyForAClauseTheTableHasNot(t *testing.T) {
	c := qt.New(t)

	withoutTTL := chengine.Stored("MergeTree ORDER BY id SETTINGS index_granularity = 8192")
	c.Assert(withoutTTL.TTL, qt.Equals, "")

	withoutSettings := chengine.Stored("MergeTree ORDER BY id")
	c.Assert(withoutSettings.Settings, qt.Equals, "")
	c.Assert(withoutSettings.OrderBy, qt.Equals, "id")
}

// TestStored_AClauseWordInsideALiteralIsText is the literal control.
//
// A settings value is arbitrary text, and a TTL may name a volume by string.
// Reading either as a clause would cut the statement in the middle of a quote.
func TestStored_AClauseWordInsideALiteralIsText(t *testing.T) {
	c := qt.New(t)

	clauses := chengine.Stored(
		"MergeTree ORDER BY id TTL d + toIntervalDay(1) TO VOLUME 'settings ttl' " +
			"SETTINGS index_granularity = 8192")

	c.Assert(clauses.TTL, qt.Equals, "d + toIntervalDay(1) TO VOLUME 'settings ttl'")
	c.Assert(clauses.Settings, qt.Equals, "index_granularity = 8192")
}

// A subscript ends an operand as a call does, so the clause after a key that
// ends in one is a clause. Measured on 26.12 and 24.10, the server stores each
// of these keys as written here. Read as part of the key, a TTL is lost, and a
// description of the table keeps rows the table deletes.
func TestStored_AClauseFollowsASubscript(t *testing.T) {
	tests := []struct {
		name string
		text string
		want chengine.Clauses
	}{
		{
			name: "an array element",
			text: "MergeTree ORDER BY a[1] TTL d + toIntervalDay(1) SETTINGS index_granularity = 8192",
			want: chengine.Clauses{Engine: "MergeTree", OrderBy: "a[1]", TTL: "d + toIntervalDay(1)", Settings: "index_granularity = 8192"},
		},
		{
			name: "a map key spelled like a clause",
			text: "MergeTree PARTITION BY m['ttl'] ORDER BY [ttl, settings] SETTINGS index_granularity = 8192",
			want: chengine.Clauses{Engine: "MergeTree", PartitionBy: "m['ttl']", OrderBy: "[ttl, settings]", Settings: "index_granularity = 8192"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chengine.Stored(test.text), qt.Equals, test.want)
		})
	}
}

// An author writes the clauses before SETTINGS in any order, and the split
// answers each one the way the server stores it.
func TestWritten_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want chengine.Clauses
	}{
		{"an engine alone", "Memory", chengine.Clauses{Engine: "Memory"}},
		{"an empty argument list", " MergeTree( ) ORDER BY tuple()", chengine.Clauses{Engine: "MergeTree", OrderBy: "tuple()"}},
		{
			"clauses in the author's order",
			"ReplacingMergeTree(ver) ORDER BY (c, d) PRIMARY KEY c PARTITION BY toYYYYMM(d) TTL d + INTERVAL 1 DAY SAMPLE BY c SETTINGS index_granularity = 4096",
			chengine.Clauses{
				Engine: "ReplacingMergeTree(ver)", PartitionBy: "toYYYYMM(d)", PrimaryKey: "c", OrderBy: "(c, d)", SampleBy: "c",
				TTL: "d + INTERVAL 1 DAY", Settings: "index_granularity = 4096",
			},
		},
		{
			"a TTL that moves rows and names the word TO",
			"MergeTree ORDER BY c TTL d + INTERVAL 1 DAY TO VOLUME 'cold'",
			chengine.Clauses{Engine: "MergeTree", OrderBy: "c", TTL: "d + INTERVAL 1 DAY TO VOLUME 'cold'"},
		},
		{
			"columns spelled like clauses",
			"MergeTree ORDER BY (comment, populate) PARTITION BY settings",
			chengine.Clauses{Engine: "MergeTree", PartitionBy: "settings", OrderBy: "(comment, populate)"},
		},
		{
			"functions and columns spelled like clauses after a word operator",
			"MergeTree ORDER BY id TTL d + INTERVAL ttl DAY DELETE WHERE NOT empty(name) AND CASE WHEN to = 1 THEN populate ELSE settings END SETTINGS index_granularity = 4096",
			chengine.Clauses{
				Engine: "MergeTree", OrderBy: "id",
				TTL:      "d + INTERVAL ttl DAY DELETE WHERE NOT empty(name) AND CASE WHEN to = 1 THEN populate ELSE settings END",
				Settings: "index_granularity = 4096",
			},
		},
		{
			"every action of a TTL rule",
			"MergeTree ORDER BY id TTL d + INTERVAL (1 + 1) WEEK RECOMPRESS CODEC(ZSTD(9)), d + INTERVAL 1 + 2 DAY TO DISK IF EXISTS 'cold', d + INTERVAL '1 year' WHERE d > DATE '2020-01-01'",
			chengine.Clauses{
				Engine: "MergeTree", OrderBy: "id",
				TTL: "d + INTERVAL (1 + 1) WEEK RECOMPRESS CODEC(ZSTD(9)), d + INTERVAL 1 + 2 DAY TO DISK IF EXISTS 'cold', d + INTERVAL '1 year' WHERE d > DATE '2020-01-01'",
			},
		},
		{
			"columns spelled like the words before an operand",
			"MergeTree PARTITION BY interval ORDER BY case TTL date",
			chengine.Clauses{Engine: "MergeTree", PartitionBy: "interval", OrderBy: "case", TTL: "date"},
		},
		{
			"parts of a tuple, a cast and a negative number",
			"MergeTree ORDER BY (t.1, -1) PARTITION BY t.1 SAMPLE BY id::UInt32 SETTINGS a = -1, b = 1.5, c = 'x'",
			chengine.Clauses{
				Engine: "MergeTree", PartitionBy: "t.1", OrderBy: "(t.1, -1)", SampleBy: "id::UInt32", Settings: "a = -1, b = 1.5, c = 'x'",
			},
		},
		{
			"a line comment between clauses",
			"MergeTree ORDER BY c -- the key\nTTL d + INTERVAL 1 DAY",
			chengine.Clauses{Engine: "MergeTree", OrderBy: "c", TTL: "d + INTERVAL 1 DAY"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := chengine.Written(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// Text the split has no place for is an error that quotes it, and no clause
// comes back: a reader that kept the rest would drop what the author wrote.
func TestWritten_FailurePath(t *testing.T) {
	const after = ` does not belong after it: state each clause once, SETTINGS last, and nothing else`
	tests := []struct {
		name string
		text string
		want string
	}{
		{"nothing", " ", `ClickHouse storage clause: it names no engine`},
		{"a clause and no engine", "(c) ORDER BY c", `ClickHouse storage clause: it names no engine`},
		{"words after the engine", "MergeTree fast ORDER BY c", `ClickHouse storage clause: "fast ORDER BY c"` + after},
		{"an engine that is an expression", "MergeTree + 1 ORDER BY c", `ClickHouse storage clause: "MergeTree \+ 1" is not an engine and its arguments`},
		{"words after a key", "MergeTree ORDER BY id foo bar", `ClickHouse storage clause: "foo bar"` + after},
		{"a second engine", "MergeTree ORDER BY id ENGINE = Log", `ClickHouse storage clause: "ENGINE = Log"` + after},
		{"a refresh schedule", "MergeTree ORDER BY id REFRESH EVERY 1 HOUR", `ClickHouse storage clause: "REFRESH EVERY 1 HOUR"` + after},
		{"a string after a key", "MergeTree ORDER BY id 'x'", `ClickHouse storage clause: "'x'"` + after},
		{"two settings without a comma", "MergeTree ORDER BY id SETTINGS a = 1 b = 2", `ClickHouse storage clause: "b = 2"` + after},
		{"a parenthesis that opens nothing", "MergeTree ORDER BY id ) TTL d", `ClickHouse storage clause: "\) TTL d"` + after},
		{"a parenthesis that is not closed", "MergeTree ORDER BY (id, d TTL d", `ClickHouse storage clause: "\(id, d TTL d"` + after},
		{"a clause twice", "MergeTree ORDER BY c ORDER BY d", `ClickHouse storage clause: "ORDER BY d"` + after},
		{"a clause after SETTINGS", "MergeTree SETTINGS index_granularity = 4096 ORDER BY c", `ClickHouse storage clause: "ORDER BY c"` + after},
		{"a clause without a body", "MergeTree ORDER BY c TTL", `ClickHouse storage clause: TTL states nothing`},
		{"POPULATE", "MergeTree ORDER BY c POPULATE", `ClickHouse storage clause: "POPULATE"` + after},
		{"a target", "MergeTree ORDER BY c TO dst", `ClickHouse storage clause: "TO dst"` + after},
		{"a comment", "MergeTree ORDER BY c COMMENT 'x'", `ClickHouse storage clause: "COMMENT 'x'"` + after},
		{"a definer", "MergeTree ORDER BY c DEFINER = app SQL SECURITY DEFINER", `ClickHouse storage clause: "DEFINER = app SQL SECURITY DEFINER"` + after},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := chengine.Written(test.text)

			c.Assert(err, qt.ErrorIs, chengine.ErrWritten)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.Equals, chengine.Clauses{})
		})
	}
}

// Security finds the clause where it stands and nowhere else. A column, a table
// or a view may be called definer, sql or as, and the server stores such a name
// without quotes, so a word read out of place would cut the storage clause in
// front of it, or take a part of the query for the clause.
func TestSecurity(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "a plain view", sql: "CREATE VIEW v (`id` UInt64) DEFINER = bob SQL SECURITY DEFINER AS SELECT id FROM t", want: "DEFINER = bob"},
		{name: "the mode alone", sql: "CREATE VIEW v SQL SECURITY NONE AS SELECT 1", want: "SQL SECURITY"},
		{name: "after the storage", sql: "CREATE MATERIALIZED VIEW v ENGINE = MergeTree ORDER BY definer DEFINER = bob SQL SECURITY DEFINER AS SELECT 1", want: "DEFINER = bob"},
		{name: "after a key that ends in a call", sql: "ENGINE = MergeTree ORDER BY f(sql) SQL SECURITY NONE AS SELECT 1", want: "SQL SECURITY"},
		{name: "a view of a database named as", sql: "CREATE VIEW as.v DEFINER = bob SQL SECURITY DEFINER AS SELECT 1", want: "DEFINER = bob"},
		{name: "after a target named definer", sql: "CREATE MATERIALIZED VIEW v TO db.definer DEFINER = bob SQL SECURITY DEFINER AS SELECT 1", want: "DEFINER = bob"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tokens := chengine.Tokens(test.sql)

			at := chengine.Security(tokens)

			c.Assert(at, qt.Not(qt.Equals), -1)
			c.Assert(test.sql[tokens[at].Start:][:len(test.want)], qt.Equals, test.want)
		})
	}
}

func TestSecurity_FindsNoClause(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "no clause", sql: "CREATE VIEW v AS SELECT id FROM t"},
		{name: "a query that compares a column named definer", sql: "CREATE VIEW v AS SELECT id FROM t WHERE definer = 1"},
		{name: "a query that gives a column named definer", sql: "CREATE VIEW v AS SELECT definer = 1 FROM t"},
		{name: "a query with the words in a string", sql: "CREATE VIEW v AS SELECT ' DEFINER = bob SQL SECURITY NONE '"},
		{name: "a key named definer", sql: "ENGINE = MergeTree ORDER BY definer SETTINGS index_granularity = 1 AS SELECT 1"},
		{name: "a column named definer", sql: "CREATE VIEW v (`id` UInt64, definer UInt8) AS SELECT 1"},
		{name: "a view of a database named definer", sql: "CREATE VIEW definer.v AS SELECT 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chengine.Security(chengine.Tokens(test.sql)), qt.Equals, -1)
		})
	}
}

func TestIsEngine(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{name: "TinyLog", want: true},
		{name: "embeddedrocksdb", want: true},
		{name: "ReplicatedReplacingMergeTree", want: true},
		{name: "Memory", want: true},
		{name: "InnoDB"},
		{name: "MyISAM"},
		{name: "Tiny"},
		{name: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chengine.IsEngine(test.name), qt.Equals, test.want)
		})
	}
}

// TestEngineFacts pins the name of an engine as the server and a declaration
// write it, whether its rows are on the server, and whether ALTER TABLE changes
// its columns.
func TestEngineFacts(t *testing.T) {
	tests := []struct {
		engine, name   string
		stores, alters bool
	}{
		{engine: "MergeTree", name: "MergeTree", stores: true, alters: true},
		{engine: "ReplicatedReplacingMergeTree('/p', '{replica}', ver)", name: "ReplicatedReplacingMergeTree", stores: true, alters: true},
		{engine: "Memory", name: "Memory", stores: true, alters: true},
		{engine: "Log", name: "Log", stores: true},
		{engine: "tinylog", name: "tinylog", stores: true},
		{engine: "StripeLog", name: "StripeLog", stores: true},
		{engine: "`Null`", name: "Null", alters: true},
		{engine: "Distributed('c', 'db', 't')", name: "Distributed", alters: true},
		{engine: "Buffer ('db', 't')", name: "Buffer", alters: true},
		{engine: "Merge('db', '^t')", name: "Merge", alters: true},
		{engine: "Kafka", name: "Kafka"},
		{engine: "Join(ANY, LEFT, id)", name: "Join"},
		{engine: "EmbeddedRocksDB", name: "EmbeddedRocksDB"},
		{engine: "", name: ""},
	}
	for _, test := range tests {
		t.Run(test.engine, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chengine.Name(test.engine), qt.Equals, test.name)
			c.Assert(chengine.StoresRows(test.engine), qt.Equals, test.stores)
			c.Assert(chengine.AltersColumns(test.engine), qt.Equals, test.alters)
		})
	}
}

// TestEngineDatabase pins the database an engine names: read, the name of the
// table's own database is the call, and compared, the call is the name. Any
// other text stays.
func TestEngineDatabase(t *testing.T) {
	tests := []struct{ name, stored, read, named string }{
		{name: "Distributed", stored: "Distributed('c', 'app', 't', rand())", read: "Distributed('c', currentDatabase(), 't', rand())", named: "Distributed('c', 'app', 't', rand())"},
		{name: "Buffer", stored: "Buffer('app', 't', 16, 10)", read: "Buffer(currentDatabase(), 't', 16, 10)", named: "Buffer('app', 't', 16, 10)"},
		{name: "Merge", stored: "Merge('app', '^t')", read: "Merge(currentDatabase(), '^t')", named: "Merge('app', '^t')"},
		{name: "a cluster of that name", stored: "Distributed('app', 'other', 'app')", read: "Distributed('app', 'other', 'app')", named: "Distributed('app', 'other', 'app')"},
		{name: "a pattern", stored: "Merge(REGEXP('app'), 't')", read: "Merge(REGEXP('app'), 't')", named: "Merge(REGEXP('app'), 't')"},
		{name: "the address of another server", stored: "MySQL('h', 'app', 't', 'u', 'p')", read: "MySQL('h', 'app', 't', 'u', 'p')", named: "MySQL('h', 'app', 't', 'u', 'p')"},
		{name: "a string that holds the call", stored: "Merge('other', 'currentDatabase()')", read: "Merge('other', 'currentDatabase()')", named: "Merge('other', 'currentDatabase()')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chengine.WithoutDatabase(test.stored, "app"), qt.Equals, test.read)
			c.Assert(chengine.WithDatabase(test.read, "app"), qt.Equals, test.named)
			c.Assert(chengine.WithoutDatabase(test.stored, ""), qt.Equals, test.stored)
			c.Assert(chengine.WithDatabase(test.read, ""), qt.Equals, test.read)
		})
	}
	t.Run("an empty name", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(chengine.WithDatabase("Buffer('', 't', 16, 10)", "app"), qt.Equals, "Buffer('app', 't', 16, 10)")
		c.Assert(chengine.WithDatabase("Merge('', '^t')", "app"), qt.Equals, "Merge('app', '^t')")
		c.Assert(chengine.WithDatabase("Distributed('c', '', 't')", "app"), qt.Equals, "Distributed('c', '', 't')")
	})
	t.Run("a name that needs an escape", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(chengine.WithDatabase("Merge(currentDatabase ( ), 't')", `a'b\c`), qt.Equals, `Merge('a''b\\c', 't')`)
		c.Assert(chengine.WithoutDatabase(`Merge('a\'b\\c', 't')`, `a'b\c`), qt.Equals, "Merge(currentDatabase(), 't')")
	})
}
