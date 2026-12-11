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
					c.Assert(steps[1].Detail, qt.Matches, `dataset refused, no row loaded: table public.kinds: kinds.csv line 3: type `+
						test.wantType+` would store the value of column code rounded, cut or padded`)
					c.Assert(steps[2].Passed, qt.IsTrue, qt.Commentf("cleanup: %s", steps[2].Detail))
				})
			}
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

// TestDataset_AdvancesSequences loads explicit ids into a serial column and
// an identity column, then inserts a row into each that takes the default.
// The fresh sequence moves past the loaded ids; the one already past them
// stays where it was.
func TestDataset_AdvancesSequences(t *testing.T) {
	schema := "CREATE TABLE notes (id serial PRIMARY KEY, v text); " +
		"CREATE TABLE tickets (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text); " +
		"SELECT setval('notes_id_seq', 100)"
	rows := "id,v\n1,a\n2,b\n3,c\n"
	manifest := "tables:\n  - {table: notes, csv: rows.csv}\n  - {table: tickets, csv: rows.csv}\n"
	for _, server := range profiledServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			testCase := datasetCase(c, "sequences", schema, map[string]string{"rows.csv": rows, "dataset.yaml": manifest},
				dbtest.Step{Name: "insert by default", Exec: "INSERT INTO notes (v) VALUES ('d'); INSERT INTO tickets (v) VALUES ('d')"},
				scalar("the identity continues after the loaded ids", "SELECT id FROM tickets WHERE v = 'd'", "4"),
				scalar("a sequence already past them stays", "SELECT id FROM notes WHERE v = 'd'", "101"),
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
// short for a digest, an expression index, a computed column, an identity
// column GENERATED ALWAYS, an index that includes a column it does not key
// on, a key written twice in two spellings, and a nondeterministic collation
// under a masked key.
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
			name:       "an identity column GENERATED ALWAYS",
			schema:     "CREATE TABLE r (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, a integer)",
			csv:        "id,a\n1,1\n",
			wantDetail: `table public.r: column id is an identity column GENERATED ALWAYS, and an insert cannot name it; .*`,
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
