//go:build integration

package dbtest_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// datasetCase writes files into a directory of their own and returns a case,
// in a database of its own, that runs schema, loads dataset.yaml, and runs
// the steps after.
func datasetCase(c *qt.C, name, schema string, files map[string]string, after ...dbtest.Step) dbtest.Case {
	dir := c.TempDir()
	for file, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte(body), 0o600), qt.IsNil)
	}
	steps := []dbtest.Step{
		{Name: "schema", Exec: schema},
		{Name: "load", Dataset: &dbtest.DatasetStep{Manifest: filepath.Join(dir, "dataset.yaml")}},
	}
	return dbtest.Case{Name: name, Parallel: true, Steps: append(steps, after...)}
}

// TestDataset_LoadsValuesAsWritten loads a value of every type whose catalog
// spelling without a modifier cuts or pads one: character, bit, an array of
// character, and a domain over character. Each arrives whole, padded where
// the type pads, and a numeric keeps the scale its column sets.
func TestDataset_LoadsValuesAsWritten(t *testing.T) {
	schema := `CREATE DOMAIN code5 AS char(5);
		CREATE TABLE kinds (id integer PRIMARY KEY, code char(5), flags bit(3), loose varbit(4), tags char(3)[],
			price numeric(6,2), at timestamp(0), dom code5)`
	csv := "id,code,flags,loose,tags,price,at,dom\n" +
		"1,abcde,101,1011,\"{abc,de}\",12.5,2024-01-02 03:04:05,abcde\n" +
		"2,abc,010,1,{x},1.50,2024-01-02 03:04:06,ab\n"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "kinds", schema,
				map[string]string{"kinds.csv": csv, "dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n"},
				scalar("character values are whole", "SELECT string_agg(code || '|' || octet_length(code), ',' ORDER BY id) FROM kinds",
					"abcde|5,abc|5"),
				scalar("bit strings are whole", "SELECT string_agg(flags::text || '|' || loose::text, ',' ORDER BY id) FROM kinds",
					"101|1011,010|1"),
				scalar("array elements are whole", "SELECT string_agg(array_to_string(tags, '|'), ',' ORDER BY id) FROM kinds",
					"abc|de ,x  "),
				scalar("domain values are whole", "SELECT string_agg(rtrim(dom), ',' ORDER BY id) FROM kinds", "abcde,ab"),
				scalar("numbers keep their scale", "SELECT string_agg(price::text, ',' ORDER BY id) FROM kinds", "12.50,1.50"),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_RefusesAValueItsColumnWouldChange loads one value its column
// would store differently, per type that cuts, pads or rounds. Each is
// refused before the first insert, names the line, the column and the type,
// and leaves no row: the cleanup counts the rows the first line would have
// written.
func TestDataset_RefusesAValueItsColumnWouldChange(t *testing.T) {
	tests := []struct {
		name     string
		column   string
		value    string
		wantType string
	}{
		{name: "a character value longer than its column", column: "code char(5)", value: "abcdef", wantType: `character\(5\)`},
		{name: "a bit string shorter than its column", column: "code bit(3)", value: "1", wantType: `bit\(3\)`},
		{name: "a bit string longer than its column", column: "code bit(3)", value: "1011", wantType: `bit\(3\)`},
		{name: "a varying bit string longer than its column", column: "code varbit(2)", value: "101", wantType: `bit varying\(2\)`},
		{name: "an array element longer than its column", column: "code char(3)[]", value: "{abcd}", wantType: `character\(3\)\[\]`},
		{name: "a number with more decimals than its scale", column: "code numeric(6,2)", value: "1.005", wantType: `numeric\(6,2\)`},
		{
			name: "a timestamp finer than its precision", column: "code timestamp(0)", value: "2024-01-02 03:04:05.6",
			wantType: `timestamp\(0\) without time zone`,
		},
		{name: "a time finer than its precision", column: "code time(1)", value: "03:04:05.66", wantType: `time\(1\) without time zone`},
		{name: "a domain value longer than its type", column: "code code5", value: "abcdefg", wantType: `code5`},
		{name: "spaces a varying character column would cut", column: "code varchar(4)", value: "abc   ", wantType: `character varying\(4\)`},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					schema := "CREATE DOMAIN code5 AS char(5); CREATE TABLE kinds (id integer PRIMARY KEY, " + test.column + ")"
					testCase := datasetCase(c, test.name, schema, map[string]string{
						"kinds.csv":    "id,code\n1,\n2,\"" + test.value + "\"\n",
						"dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n",
					})
					testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM kinds", "0")}

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 3)
					c.Assert(steps[1].Passed, qt.IsFalse)
					c.Assert(steps[1].Detail, qt.Matches, `dataset refused, no row loaded: table public.kinds: kinds.csv line 3: column code: type `+
						test.wantType+` would store it rounded, cut or padded`)
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
				})
			}
		})
	}
}

// TestDataset_RefusesAValueItsTypeWouldRead loads one value per way a type
// reads a value other than the one written, whatever its column's modifier:
// money and floats round, time types keep six fractional digits, a type
// without a time zone drops one and a date drops a time of day, name and
// "char" cut, and a few words read the clock. Each is refused before the
// first insert with the line, the column and the reason, and leaves no row.
func TestDataset_RefusesAValueItsTypeWouldRead(t *testing.T) {
	const sixDigits = "the type keeps six fractional digits of a second"
	const binary = "the type stores the nearest binary number, which reads back as another one"
	const clock = "it names a moment the clock decides when the row is written"
	const fraction = "the type rounds a fraction of a unit to whole microseconds, " +
		"and a fraction of a year, a decade, a century or a millennium to whole months"
	tests := []struct {
		name       string
		column     string
		value      string
		wantReason string
	}{
		{name: "money past a cent", column: "money", value: "1.005", wantReason: `type money: money keeps two decimal digits`},
		{name: "a real past its precision", column: "real", value: "1.00000001", wantReason: `type real: ` + binary},
		{name: "a double past its precision", column: "double precision", value: "0.12345678901234567", wantReason: `type double precision: ` + binary},
		{
			name: "a timestamp with seven fractional digits", column: "timestamp", value: "2024-01-02 03:04:05.1234567",
			wantReason: `type timestamp without time zone: ` + sixDigits,
		},
		{
			name: "a timestamp with time zone with seven fractional digits", column: "timestamptz", value: "2024-01-02 03:04:05.1234567+00",
			wantReason: `type timestamp with time zone: ` + sixDigits,
		},
		{name: "a time with seven fractional digits", column: "time", value: "03:04:05.1234567", wantReason: `type time without time zone: ` + sixDigits},
		{name: "an interval with seven fractional digits", column: "interval", value: "1.1234567 seconds", wantReason: `type interval: ` + fraction},
		{name: "an interval with a fraction of a microsecond", column: "interval", value: "0.123456789 days", wantReason: `type interval: ` + fraction},
		{name: "an interval with a fraction of a month in years", column: "interval", value: "1.01 years", wantReason: `type interval: ` + fraction},
		{name: "an ISO 8601 interval with a fraction of a microsecond", column: "interval", value: "PT0.12345678M", wantReason: `type interval: ` + fraction},
		{
			name: "a date past the year 294276 with a time of day", column: "date", value: "300000-01-01 12:00",
			wantReason: `type date: past the year 294276 a date is checked only in the form YYYY-MM-DD, because the time of day it could name cannot be read there`,
		},
		{name: "a real with a ninth digit it does not keep", column: "real", value: "0.100000002", wantReason: `type real: ` + binary},
		{
			name: "a timestamp naming a time zone", column: "timestamp", value: "2024-01-02 03:04:05+05",
			wantReason: `type timestamp without time zone: a timestamp without time zone drops the time zone it names`,
		},
		{
			name: "a time naming a time zone", column: "time", value: "03:04:05+05",
			wantReason: `type time without time zone: a time without time zone drops the time zone it names`,
		},
		{name: "a date with a time of day", column: "date", value: "2024-01-02 10:00", wantReason: `type date: a date drops the time of day it names`},
		{name: "a date read from the clock", column: "date", value: "today", wantReason: `type date: ` + clock},
		{name: "a timestamp read from the clock", column: "timestamptz", value: "now", wantReason: `type timestamp with time zone: ` + clock},
		{name: "a name past 63 bytes", column: "name", value: strings.Repeat("n", 64), wantReason: `type name: the type keeps the first 63 bytes`},
		{name: `a "char" past one byte`, column: `"char"`, value: "ab", wantReason: `type "char": the type "char" keeps one byte`},
		{
			name: "an array element past its precision", column: "real[]", value: "{1,1.00000001}",
			wantReason: `type real\[\], an element: ` + binary,
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					schema := "CREATE TABLE kinds (id integer PRIMARY KEY, code " + test.column + ")"
					testCase := datasetCase(c, test.name, schema, map[string]string{
						"kinds.csv":    "id,code\n1,\n2,\"" + test.value + "\"\n",
						"dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n",
					})
					testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM kinds", "0")}

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 3)
					c.Assert(steps[1].Passed, qt.IsFalse)
					c.Assert(steps[1].Detail, qt.Matches, `dataset refused, no row loaded: table public.kinds: kinds.csv line 3: column code: `+test.wantReason)
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
				})
			}
		})
	}
}

// TestDataset_LoadsValuesItsTypeStoresExactly loads one value per type rule
// that the type stores as written, beside the refusals above: a float written
// with more digits than its shortest spelling but naming the stored number,
// an interval fraction that comes to whole microseconds or whole months, and
// a date past the year 294276, where timestamp ends. Each loads and reads
// back as the server writes it.
func TestDataset_LoadsValuesItsTypeStoresExactly(t *testing.T) {
	tests := []struct {
		name   string
		column string
		value  string
		want   string
	}{
		{name: "a double's 17-digit spelling", column: "double precision", value: "0.10000000000000001", want: "0.1"},
		{name: "a real's 9-digit spelling", column: "real", value: "0.100000001", want: "0.1"},
		{name: "a double's exact decimal", column: "double precision", value: "0.1000000000000000055511151231257827021181583404541015625", want: "0.1"},
		{name: "a fraction of a day in whole microseconds", column: "interval", value: "0.12345678 days", want: "02:57:46.665792"},
		{name: "an ISO 8601 fraction of a day", column: "interval", value: "P0.12345678D", want: "02:57:46.665792"},
		{name: "a fraction of a minute in whole microseconds", column: "interval", value: "0.1234567 min", want: "00:00:07.407402"},
		{name: "a fraction of a decade in whole months", column: "interval", value: "1.5 decades", want: "15 years"},
		{name: "a date past the year 294276", column: "date", value: "300000-01-01", want: "300000-01-01"},
		{name: "the last date", column: "date", value: "5874897-12-31", want: "5874897-12-31"},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					schema := "CREATE TABLE kinds (id integer PRIMARY KEY, code " + test.column + ")"
					testCase := datasetCase(c, test.name, schema, map[string]string{
						"kinds.csv":    "id,code\n1,\"" + test.value + "\"\n",
						"dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n",
					}, scalar("the value reads back", "SELECT CAST(code AS text) FROM kinds", test.want))

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				})
			}
		})
	}
}

// TestDataset_ReadsValuesTheSameOnEveryServer loads values whose reading
// depends on session settings into a database whose own settings read them
// otherwise: a time zone of Asia/Tokyo and a day-first date style. The load
// fixes UTC and month-first dates, so a timestamp with time zone written
// without an offset names that time in UTC, one written with an offset names
// the instant it states, and 01/02/2024 is the second of January. Values the
// types store exactly load as written.
func TestDataset_ReadsValuesTheSameOnEveryServer(t *testing.T) {
	schema := "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET TimeZone = %L', current_database(), 'Asia/Tokyo'); " +
		"EXECUTE format('ALTER DATABASE %I SET DateStyle = %L', current_database(), 'SQL, DMY'); END $$; " +
		"SET TimeZone = 'Asia/Tokyo'; SET DateStyle = 'SQL, DMY'; " +
		"CREATE TABLE moments (id integer PRIMARY KEY, at timestamptz, day date, price money, ratio real, span interval, " +
		"fine timestamp(6))"
	csv := "id,at,day,price,ratio,span,fine\n" +
		"1,2024-01-02 03:04:05,01/02/2024,1.01,0.1,1 day 02:00:00.5,2024-01-02 03:04:05.1234560\n" +
		"2,2024-01-02 03:04:05+05,2024-01-02,\"$1,234.50\",Infinity,-1 hours,2024-01-02 03:04:05\n"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "settings", schema,
				map[string]string{"moments.csv": csv, "dataset.yaml": "tables:\n  - {table: moments, csv: moments.csv}\n"},
				scalar("a timestamp names UTC, or the offset it states",
					"SELECT string_agg(to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), ',' ORDER BY id) FROM moments",
					"2024-01-02 03:04:05,2024-01-01 22:04:05"),
				scalar("a date reads month first", "SELECT string_agg(to_char(day, 'YYYY-MM-DD'), ',' ORDER BY id) FROM moments",
					"2024-01-02,2024-01-02"),
				scalar("money keeps its cents", "SELECT string_agg((price::numeric)::text, ',' ORDER BY id) FROM moments", "1.01,1234.50"),
				scalar("a real keeps its shortest text", "SELECT string_agg(ratio::text, ',' ORDER BY id) FROM moments", "0.1,Infinity"),
				scalar("an interval keeps its parts",
					"SELECT string_agg(extract(epoch FROM span)::numeric(12,1)::text, ',' ORDER BY id) FROM moments", "93600.5,-3600.0"),
				scalar("a seventh digit of zero is exact",
					"SELECT string_agg(to_char(fine, 'HH24:MI:SS.US'), ',' ORDER BY id) FROM moments", "03:04:05.123456,03:04:05.000000"),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_MasksAFixedLengthKey masks a character(64) key and the foreign
// key that references it with HASH, over 40 parents. Each digest fills the
// column exactly, so every login joins the account it named.
func TestDataset_MasksAFixedLengthKey(t *testing.T) {
	var accounts, logins strings.Builder
	accounts.WriteString("code\n")
	logins.WriteString("id,account\n")
	for i := 1; i <= 40; i++ {
		fmt.Fprintf(&accounts, "acct-%d\n", i)
		fmt.Fprintf(&logins, "%d,acct-%d\n%d,acct-%d\n", i, i, 100+i, i)
	}
	hash := "{columns: [%s], method: HASH, salt_env: PTAH_DATASET_LIVE_SALT}"
	manifest := "tables:\n  - {table: logins, csv: logins.csv, masks: [" + fmt.Sprintf(hash, "account") + "]}\n" +
		"  - {table: accounts, csv: accounts.csv, masks: [" + fmt.Sprintf(hash, "code") + "]}\n"
	schema := "CREATE TABLE accounts (code char(64) PRIMARY KEY); " +
		"CREATE TABLE logins (id integer PRIMARY KEY, account char(64) NOT NULL REFERENCES accounts (code))"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "accounts", schema,
				map[string]string{"accounts.csv": accounts.String(), "logins.csv": logins.String(), "dataset.yaml": manifest},
				scalar("every account is kept", "SELECT count(DISTINCT code) FROM accounts", "40"),
				scalar("every login joins an account",
					"SELECT count(*) FROM logins l JOIN accounts a ON a.code = l.account", "80"),
				scalar("a login joins the account it named", "SELECT account FROM logins WHERE id = 107", hmacHex("acct-7")),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_AdvancesTheSequenceOfADomainDefault loads ids 1 to 3 into a
// column whose default comes from its domain and draws from a sequence, then
// inserts a row that takes the default: the sequence has moved past the
// loaded ids, through a domain over that domain too. A column whose own
// DEFAULT NULL replaces the domain's draws nothing, and the load leaves the
// sequence where it was.
func TestDataset_AdvancesTheSequenceOfADomainDefault(t *testing.T) {
	const domain = "CREATE SEQUENCE s; CREATE DOMAIN ds AS bigint NOT NULL DEFAULT nextval('s'); "
	tests := []struct {
		name   string
		schema string
		query  string
		want   string
	}{
		{
			name:   "a domain whose default draws from a sequence",
			schema: domain + "CREATE TABLE kinds (id ds PRIMARY KEY, v integer)",
			query:  "INSERT INTO kinds (v) VALUES (4) RETURNING id", want: "4",
		},
		{
			name:   "a domain over that domain",
			schema: domain + "CREATE DOMAIN dso AS ds; CREATE TABLE kinds (id dso PRIMARY KEY, v integer)",
			query:  "INSERT INTO kinds (v) VALUES (4) RETURNING id", want: "4",
		},
		{
			name:   "a column DEFAULT NULL over that domain",
			schema: domain + "CREATE TABLE kinds (v integer PRIMARY KEY, id ds DEFAULT NULL)",
			query:  "SELECT nextval('s')", want: "1",
		},
	}
	files := map[string]string{"kinds.csv": "id,v\n1,1\n2,2\n3,3\n", "dataset.yaml": "tables:\n  - {table: kinds, csv: kinds.csv}\n"}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					testCase := datasetCase(c, test.name, test.schema, files, scalar("the next value", test.query, test.want))

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				})
			}
		})
	}
}

// TestDataset_AdvancesSequences loads explicit ids into a serial column, an
// identity column, an identity column GENERATED ALWAYS that a child
// references, and two tables whose defaults draw from one sequence neither
// owns, then inserts a row into each that takes the default. A fresh
// sequence moves past the loaded ids, the shared one past the largest id of
// both tables, and the one already past them stays where it was.
func TestDataset_AdvancesSequences(t *testing.T) {
	schema := "CREATE TABLE notes (id serial PRIMARY KEY, v text); " +
		"CREATE TABLE tickets (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text); " +
		"CREATE TABLE owners (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text); " +
		"CREATE TABLE pets (id integer PRIMARY KEY, owner integer NOT NULL REFERENCES owners (id)); " +
		"CREATE SEQUENCE shared_ids; " +
		"CREATE TABLE left_side (id bigint PRIMARY KEY DEFAULT nextval('shared_ids'), v text); " +
		"CREATE TABLE right_side (id bigint PRIMARY KEY DEFAULT nextval('shared_ids'), v text); " +
		"SELECT setval('notes_id_seq', 100)"
	rows := "id,v\n1,a\n2,b\n3,c\n"
	manifest := "tables:\n  - {table: notes, csv: rows.csv}\n  - {table: tickets, csv: rows.csv}\n" +
		"  - {table: owners, csv: rows.csv}\n  - {table: pets, csv: pets.csv}\n" +
		"  - {table: left_side, csv: rows.csv}\n  - {table: right_side, csv: more.csv}\n"
	files := map[string]string{
		"rows.csv": rows, "pets.csv": "id,owner\n1,3\n2,1\n", "more.csv": "id,v\n5,x\n7,y\n", "dataset.yaml": manifest,
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "sequences", schema, files,
				dbtest.Step{Name: "insert by default", Exec: "INSERT INTO notes (v) VALUES ('d'); INSERT INTO tickets (v) VALUES ('d'); " +
					"INSERT INTO owners (v) VALUES ('d'); INSERT INTO left_side (v) VALUES ('d'); INSERT INTO right_side (v) VALUES ('d')"},
				scalar("the identity continues after the loaded ids", "SELECT id FROM tickets WHERE v = 'd'", "4"),
				scalar("a sequence already past them stays", "SELECT id FROM notes WHERE v = 'd'", "101"),
				scalar("an identity GENERATED ALWAYS keeps the loaded ids", "SELECT string_agg(id::text, ',' ORDER BY id) FROM owners", "1,2,3,4"),
				scalar("its children keep their owners", "SELECT string_agg(owner::text, ',' ORDER BY id) FROM pets", "3,1"),
				scalar("a shared sequence passes the largest id of both tables",
					"SELECT (SELECT id FROM left_side WHERE v = 'd') || ',' || (SELECT id FROM right_side WHERE v = 'd')", "8,9"),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_ReferencesIgnoreTheCollation generates a zipf reference into a
// parent whose key column sorts by the C collation in one case and by ICU's
// root collation in the other. The parents are ranked by the bytes of their
// text either way, so both cases draw the same values; ranked by the
// column's own order, the ICU case would favor a and the C case B.
func TestDataset_ReferencesIgnoreTheCollation(t *testing.T) {
	codes := "code\na\nB\nc\nD\ne\nF\ng\nH\n"
	manifest := "tables:\n  - {table: codes, csv: codes.csv}\n  - table: uses\n    generate:\n      rows: 24\n      columns:\n" +
		"        - {column: id, sequence: {}}\n        - {column: code, reference: {distribution: zipf, s: 1.5}}\n"
	const want = "BBBBBFDBFHBFeBDcBaaaDBBB"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, collation := range []string{`"C"`, `"und-x-icu"`} {
				t.Run(collation, func(t *testing.T) {
					c := qt.New(t)
					schema := "CREATE TABLE codes (code text COLLATE " + collation + " PRIMARY KEY); " +
						"CREATE TABLE uses (id integer PRIMARY KEY, code text REFERENCES codes (code))"
					testCase := datasetCase(c, "codes", schema, map[string]string{"codes.csv": codes, "dataset.yaml": manifest},
						scalar("the draws", "SELECT string_agg(code, '' ORDER BY id) FROM uses", want))

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				})
			}
		})
	}
}

// TestDataset_ReferencesRankIntegersByValue generates a zipf reference into
// integer parents -3 to 16. They are ranked by value, so -3 is the parent
// drawn most often; ranked by the bytes of their text, -1 would be, since a
// minus sign sorts before every digit and 1 before 3.
func TestDataset_ReferencesRankIntegersByValue(t *testing.T) {
	var parents strings.Builder
	parents.WriteString("id\n")
	for id := -3; id <= 16; id++ {
		fmt.Fprintf(&parents, "%d\n", id)
	}
	manifest := "tables:\n  - {table: parents, csv: parents.csv}\n  - table: uses\n    generate:\n      rows: 200\n      columns:\n" +
		"        - {column: id, sequence: {}}\n        - {column: parent, reference: {distribution: zipf, s: 1.5}}\n"
	schema := "CREATE TABLE parents (id integer PRIMARY KEY); CREATE TABLE uses (id integer PRIMARY KEY, parent integer REFERENCES parents (id))"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "ranks", schema, map[string]string{"parents.csv": parents.String(), "dataset.yaml": manifest},
				scalar("the three parents drawn most often", "SELECT string_agg(parent::text, ',' ORDER BY n DESC, parent) "+
					"FROM (SELECT parent, count(*) AS n FROM uses GROUP BY parent ORDER BY n DESC, parent LIMIT 3) top", "-3,-2,-1"),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_ChecksDrawnReferenceValues generates references into a
// numeric(10,2) column from a numeric(12,4) parent holding 1.2345 and 1.23.
// The child would store 1.2345 as 1.23, which names the other parent, so the
// load is refused at the generated row that drew it and leaves no row; the
// control draws only from 1.23 and loads.
func TestDataset_ChecksDrawnReferenceValues(t *testing.T) {
	schema := "CREATE TABLE prices (amount numeric(12,4) PRIMARY KEY); " +
		"CREATE TABLE sales (id integer PRIMARY KEY, amount numeric(10,2) REFERENCES prices (amount))"
	manifest := "tables:\n  - {table: prices, csv: prices.csv}\n  - table: sales\n    generate:\n      rows: 20\n      columns:\n" +
		"        - {column: id, sequence: {}}\n        - {column: amount, reference: {}}\n"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			t.Run("a parent the child would round", func(t *testing.T) {
				c := qt.New(t)
				testCase := datasetCase(c, "drawn", schema, map[string]string{"prices.csv": "amount\n1.2345\n1.23\n", "dataset.yaml": manifest})
				testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM prices", "0")}

				report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

				steps := report.Cases[0].Steps
				c.Assert(steps, qt.HasLen, 3)
				c.Assert(steps[1].Detail, qt.Matches, `dataset refused, no row loaded: load table public.sales: generated row \d+: `+
					`column amount, drawn from public.prices.amount: type numeric\(10,2\) would store it rounded, cut or padded`)
				c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
			})
			t.Run("parents the child stores as written", func(t *testing.T) {
				c := qt.New(t)
				testCase := datasetCase(c, "drawn", schema, map[string]string{"prices.csv": "amount\n1.23\n", "dataset.yaml": manifest},
					scalar("every sale names the parent", "SELECT count(*) FROM sales WHERE amount = 1.23", "20"))

				report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

				c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
			})
		})
	}
}

// TestDataset_ReadsTheCatalog_HappyPath loads three tables whose catalog
// shape decides that the load may go ahead: an omitted identity column makes
// generated rows unique, a column an index only includes is not a key and
// takes any mask, and a child written 01 references the parent written 1.
func TestDataset_ReadsTheCatalog_HappyPath(t *testing.T) {
	schema := "CREATE TABLE gen (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name text); " +
		"CREATE TABLE inc (id integer PRIMARY KEY, a integer, b text); CREATE UNIQUE INDEX inc_a ON inc (a) INCLUDE (b); " +
		"CREATE TABLE parents (id integer PRIMARY KEY); CREATE TABLE children (id integer PRIMARY KEY, parent integer REFERENCES parents (id))"
	manifest := "tables:\n  - {table: gen, generate: {rows: 5, columns: [{column: name, text: {length: 4}}]}}\n" +
		"  - {table: inc, csv: inc.csv, masks: [{columns: [b], method: PARTIAL, keep_right: 1}]}\n" +
		"  - {table: children, csv: children.csv}\n  - {table: parents, csv: parents.csv}\n"
	files := map[string]string{
		"inc.csv": "id,a,b\n1,1,xy\n2,2,zw\n", "parents.csv": "id\n1\n2\n", "children.csv": "id,parent\n10,01\n11,2\n",
		"dataset.yaml": manifest,
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "catalog", schema, files,
				scalar("the server numbers the generated rows", "SELECT string_agg(id::text, ',' ORDER BY id) FROM gen", "1,2,3,4,5"),
				scalar("an included column is masked", "SELECT string_agg(b, ',' ORDER BY id) FROM inc", "***y,***w"),
				scalar("a child written 01 keeps its parent", "SELECT string_agg(parent::text, ',' ORDER BY id) FROM children", "1,2"),
			)

			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}

// TestDataset_ReadsTheCatalog_FailurePath refuses, before the first insert,
// a dataset that breaks a rule only the catalog can tell: a key column too
// short for a digest, an expression index, a computed column, an index that
// includes a column it does not key on, a key written twice in two
// spellings, two values a unique index's own collation holds equal, a
// nondeterministic collation under a masked key, and a value past the end of
// the sequence that numbers its column.
func TestDataset_ReadsTheCatalog_FailurePath(t *testing.T) {
	hash := "{columns: [%s], method: HASH, salt_env: PTAH_DATASET_LIVE_SALT}"
	tests := []struct {
		name       string
		schema     string
		csv        string
		masks      string
		wantDetail string
	}{
		{
			name:       "a key column too short for a digest",
			schema:     "CREATE TABLE r (id integer PRIMARY KEY, code varchar(20) UNIQUE)",
			csv:        "id,code\n1,a\n",
			masks:      fmt.Sprintf(hash, "code"),
			wantDetail: `table public.r: column code is part of a key, and its 20 characters cannot hold the 64 digits of a HASH mask`,
		},
		{
			name:       "an expression index on a masked table",
			schema:     "CREATE TABLE r (id integer PRIMARY KEY, name text); CREATE UNIQUE INDEX r_lower ON r (lower(name))",
			csv:        "id,name\n1,a\n",
			masks:      "{columns: [name], method: REDACT}",
			wantDetail: `table public.r: unique index r_lower has a predicate or an expression, which masked rows cannot be checked against`,
		},
		{
			name:       "a computed column",
			schema:     "CREATE TABLE r (id integer PRIMARY KEY, a integer, b integer GENERATED ALWAYS AS (a * 2) STORED)",
			csv:        "id,a,b\n1,1,2\n",
			wantDetail: `table public.r: column b is computed by the server, and an insert cannot name it`,
		},
		{
			name:       "a key repeated beside an included column",
			schema:     "CREATE TABLE r (id integer PRIMARY KEY, a integer, b text); CREATE UNIQUE INDEX r_a ON r (a) INCLUDE (b)",
			csv:        "id,a,b\n1,1,x\n2,1,y\n",
			wantDetail: `table public.r: r.csv lines 2 and 3 have the same value of key r_a`,
		},
		{
			name:       "a key written in two spellings",
			schema:     "CREATE TABLE r (id integer PRIMARY KEY)",
			csv:        "id\n1\n01\n",
			wantDetail: `table public.r: r.csv lines 2 and 3 have the same value of key r_pkey`,
		},
		{
			name: "a masked key under a nondeterministic collation",
			schema: "CREATE COLLATION folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false); " +
				"CREATE TABLE r (id integer PRIMARY KEY, code text COLLATE folded UNIQUE)",
			csv:        "id,code\n1,a\n",
			masks:      fmt.Sprintf(hash, "code"),
			wantDetail: `table public.r: column code is part of a key, and its collation public.folded is nondeterministic: .*`,
		},
		{
			name: "two values a unique index's collation holds equal",
			schema: "CREATE COLLATION folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false); " +
				"CREATE TABLE r (id integer PRIMARY KEY, code text); CREATE UNIQUE INDEX r_code ON r (code COLLATE folded)",
			csv:        "id,code\n1,abc\n2,ABC\n",
			wantDetail: `table public.r: r.csv lines 2 and 3 have the same value of key r_code`,
		},
		{
			name: "a masked key under a unique index's nondeterministic collation",
			schema: "CREATE COLLATION folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false); " +
				"CREATE TABLE r (id integer PRIMARY KEY, code text); CREATE UNIQUE INDEX r_code ON r (code COLLATE folded)",
			csv:        "id,code\n1,a\n",
			masks:      fmt.Sprintf(hash, "code"),
			wantDetail: `table public.r: column code is part of key r_code, whose collation is nondeterministic: .*`,
		},
		{
			name:   "a value past the end of the sequence that numbers its column",
			schema: "CREATE SEQUENCE r_seq AS integer; CREATE TABLE r (id bigint PRIMARY KEY DEFAULT nextval('r_seq'))",
			csv:    "id\n1\n3000000000\n",
			wantDetail: `table public.r: r.csv line 3: column id: it lies past 2147483647, the largest value of sequence public.r_seq ` +
				`of type integer, which numbers the column`,
		},
	}
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					c := qt.New(t)
					manifest := "tables:\n  - {table: r, csv: r.csv, masks: [" + test.masks + "]}\n"
					testCase := datasetCase(c, test.name, test.schema, map[string]string{"r.csv": test.csv, "dataset.yaml": manifest})
					testCase.Cleanup = []dbtest.Step{scalar("no row was written", "SELECT count(*) FROM r", "0")}

					report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)

					steps := report.Cases[0].Steps
					c.Assert(steps, qt.HasLen, 3)
					c.Assert(steps[1].Passed, qt.IsFalse)
					c.Assert(steps[1].Detail, qt.Matches, `dataset refused, no row loaded: `+test.wantDetail)
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
				})
			}
		})
	}
}

func TestDataset_GeneratesRealValues(t *testing.T) {
	const manifest = `tables:
  - table: samples
    generate:
      rows: 50
      columns:
        - {column: id, sequence: {}}
        - {column: weight, uniform: {min: "0", max: "10"}}
        - {column: score, normal: {mean: 5, stddev: 1}}
`
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "generated real", "CREATE TABLE samples (id int PRIMARY KEY, weight real NOT NULL, score real NOT NULL)",
				map[string]string{"dataset.yaml": manifest},
				scalar("both distributions fill real columns", "SELECT count(*) FROM samples WHERE weight BETWEEN 0 AND 10 AND score IS NOT NULL", "50"))
			report := runDataset(c, dbtarget.URL(c, server.engine), nil, testCase)
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
		})
	}
}
