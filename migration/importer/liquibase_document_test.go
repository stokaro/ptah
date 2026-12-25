package importer_test

import (
	"regexp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
)

// TestLiquibaseDocumentEntries_FailurePath refuses an entry of
// databaseChangeLog that is not a mapping with one key. A changeset indented
// too little is such an entry, and passing over it would leave its SQL out of
// the history. Liquibase 5.0.4 refuses that shape too, naming the key it did
// not expect.
func TestLiquibaseDocumentEntries_FailurePath(t *testing.T) {
	const first = "databaseChangeLog:\n  - changeSet: {id: 1, author: a, changes: [{sql: SELECT 1;}]}\n"
	const advice = `; an entry is one mapping with one key, such as changeSet, so check the indentation of the entry`
	tests := []struct {
		name    string
		file    string
		content string
		wantErr string
	}{
		{
			name: "a changeset indented too little", file: "c.yaml",
			content: first + "  - changeSet:\n    id: 2\n    author: a\n    changes:\n      - sql: SELECT 2;\n",
			wantErr: `liquibase changelog "c.yaml": entry 2 of databaseChangeLog holds the keys author, changeSet, changes, id` + advice,
		},
		{
			name: "a property and a changeset in one entry", file: "c.json",
			content: `{"databaseChangeLog": [{"property": {"name": "x", "value": "y"}, ` +
				`"changeSet": {"id": "1", "author": "a", "changes": [{"sql": "SELECT 1;"}]}}]}`,
			wantErr: `liquibase changelog "c.json": entry 1 of databaseChangeLog holds the keys changeSet, property` + advice,
		},
		{
			name: "a text", file: "c.json",
			content: `{"databaseChangeLog": ["changeSet"]}`,
			wantErr: `liquibase changelog "c.json": entry 1 of databaseChangeLog is the text "changeSet"` + advice,
		},
		{
			name: "a list", file: "c.yaml",
			content: first + "  - [{changeSet: {id: 2}}]\n",
			wantErr: `liquibase changelog "c.yaml": entry 2 of databaseChangeLog is a list` + advice,
		},
		{
			name: "an empty mapping", file: "c.yaml",
			content: first + "  - {}\n",
			wantErr: `liquibase changelog "c.yaml": entry 2 of databaseChangeLog is a mapping with no keys` + advice,
		},
		{
			name: "a change that is a list", file: "c.yaml",
			content: "databaseChangeLog:\n  - changeSet: {id: 1, author: a, changes: [{sql: [SELECT 1, SELECT 2]}]}\n",
			wantErr: `liquibase changeset a_1 in "c.yaml": sql contains a list, which Ptah does not convert`,
		},
		{
			name: "text after a JSON document", file: "c.json",
			content: `{"databaseChangeLog": []} {"databaseChangeLog": []}`,
			wantErr: `parse liquibase changelog "c.json": text follows the end of the document`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parseLiquibaseChangelogError(c, test.file, test.content), qt.ErrorMatches, regexp.QuoteMeta(test.wantErr))
		})
	}
}

// TestLiquibaseDocumentEntries_HappyPath reads the changesets around an entry
// with nothing in it, as Liquibase 5.0.4 does.
func TestLiquibaseDocumentEntries_HappyPath(t *testing.T) {
	tests := []struct{ file, content string }{
		{"c.yaml", "databaseChangeLog:\n  - changeSet: {id: 1, author: a, changes: [{sql: SELECT 1;}]}\n  -\n" +
			"  - changeSet: {id: 2, author: a, changes: [{sql: SELECT 2;}]}\n"},
		{"c.json", `{"databaseChangeLog": [{"changeSet": {"id": 1, "author": "a", "changes": [{"sql": "SELECT 1;"}]}}, null, ` +
			`{"changeSet": {"id": 2, "author": "a", "changes": [{"sql": "SELECT 2;"}]}}]}`},
	}
	for _, test := range tests {
		t.Run(test.file, func(t *testing.T) {
			c := qt.New(t)
			migrations := parseLiquibaseChangelogFile(c, test.file, test.content)
			c.Assert(migrations, qt.HasLen, 2)
			c.Assert(migrations[0].Name, qt.Equals, "a_1")
			c.Assert(migrations[1].Name, qt.Equals, "a_2")
		})
	}
}

// TestLiquibaseDocument_SecondDocument_FailurePath refuses the changelog as
// Liquibase 5.0.4 does. The changesets of the second document are named nowhere else.
func TestLiquibaseDocument_SecondDocument_FailurePath(t *testing.T) {
	first := "databaseChangeLog:\n  - changeSet: {id: 1, author: a, changes: [{sql: SELECT 1;}]}\n---\n"
	tests := []struct{ name, second, want string }{
		{"with a changeset", "databaseChangeLog:\n  - changeSet: {id: 2, author: a, changes: [{sql: SELECT 2;}]}\n",
			`.*"c\.yaml".*the file holds a second YAML document; write every changeset into one document`},
		{"empty", "", `.*"c\.yaml".*the file holds a second YAML document; write every changeset into one document`},
		{"unreadable", "a: [", `(?s).*"c\.yaml".*yaml: .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parseLiquibaseChangelogError(c, "c.yaml", first+test.second), qt.ErrorMatches, test.want)
		})
	}
}

// TestLiquibaseDocumentScalars_HappyPath reads each scalar by its text in the
// changelog. A decoder's time.Time and float64 print as something else: the
// date as `2024-01-02 00:00:00 +0000 UTC`, the integer as 9223372036854776000.
func TestLiquibaseDocumentScalars_HappyPath(t *testing.T) {
	yamlColumn := func(column string) string {
		return "databaseChangeLog:\n  - changeSet:\n      id: 1\n      author: a\n      changes:\n" +
			"        - createTable: {tableName: t, columns: [{column: {name: c, " + column + "}}]}\n"
	}
	jsonColumn := func(column string) string {
		return `{"databaseChangeLog": [{"changeSet": {"id": 1, "author": "a", "changes": [{"createTable": ` +
			`{"tableName": "t", "columns": [{"column": {"name": "c", ` + column + `}}]}}]}}]}`
	}
	tests := []struct {
		name    string
		file    string
		content string
		wantUp  string
	}{
		{
			name: "YAML date", file: "c.yaml", content: yamlColumn("type: date, defaultValueDate: 2024-01-02"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" date DEFAULT '2024-01-02'\n);",
		},
		{
			name: "YAML timestamp", file: "c.yaml", content: yamlColumn("type: timestamp, defaultValueDate: 2024-01-02T03:04:05"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" timestamp DEFAULT '2024-01-02T03:04:05'\n);",
		},
		{
			name: "YAML decimal", file: "c.yaml", content: yamlColumn("type: 'numeric(10,2)', defaultValueNumeric: 1.50"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" numeric(10,2) DEFAULT 1.50\n);",
		},
		{
			// Liquibase 5.0.4 writes 16, 8 and 1000 for these three: the text
			// is YAML's spelling of the integer, not SQL's.
			name: "YAML hexadecimal integer", file: "c.yaml", content: yamlColumn("type: int, defaultValueNumeric: 0x10"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" int DEFAULT 16\n);",
		},
		{
			name: "YAML octal integer", file: "c.yaml", content: yamlColumn("type: int, defaultValueNumeric: 010"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" int DEFAULT 8\n);",
		},
		{
			name: "YAML integer with separators", file: "c.yaml", content: yamlColumn("type: int, defaultValueNumeric: 1_000"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" int DEFAULT 1000\n);",
		},
		{
			name: "YAML boolean", file: "c.yaml", content: yamlColumn("type: boolean, defaultValueBoolean: True"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" boolean DEFAULT true\n);",
		},
		{
			name: "YAML boolean in a text", file: "c.yaml", content: yamlColumn("type: varchar(9), defaultValue: TRUE"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" varchar(9) DEFAULT 'true'\n);",
		},
		{
			name: "YAML decimal with separators in a text", file: "c.yaml", content: yamlColumn("type: varchar(9), defaultValue: 1_000.5"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" varchar(9) DEFAULT '1000.5'\n);",
		},
		{
			name: "YAML binary", file: "c.yaml", content: yamlColumn("type: varchar(9), defaultValue: !!binary YWJj"),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" varchar(9) DEFAULT 'abc'\n);",
		},
		{
			name: "JSON integer above 2^53", file: "c.json", content: jsonColumn(`"type": "bigint", "defaultValueNumeric": 9223372036854775807`),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" bigint DEFAULT 9223372036854775807\n);",
		},
		{
			name: "JSON decimal", file: "c.json", content: jsonColumn(`"type": "numeric(10,2)", "defaultValueNumeric": 1.50`),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" numeric(10,2) DEFAULT 1.50\n);",
		},
		{
			name: "JSON boolean", file: "c.json", content: jsonColumn(`"type": "boolean", "defaultValueBoolean": true`),
			wantUp: "CREATE TABLE \"t\" (\n  \"c\" boolean DEFAULT true\n);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := parseLiquibaseFor(c, "postgres", fstest.MapFS{test.file: {Data: []byte(test.content)}})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Migrations, qt.HasLen, 1)
			c.Assert(result.Migrations[0].UpSQL, qt.Equals, test.wantUp)
		})
	}
}

// TestLiquibaseDocumentIdentity_HappyPath names a migration after the id and
// the author as the changelog writes them, so the file can be traced back.
func TestLiquibaseDocumentIdentity_HappyPath(t *testing.T) {
	tests := []struct {
		name          string
		file          string
		content       string
		wantName      string
		wantChangeset string
	}{
		{
			name: "YAML date", file: "c.yaml",
			content:  "databaseChangeLog:\n  - changeSet: {id: 2024-01-01, author: a, changes: [{sql: SELECT 1;}]}\n",
			wantName: "a_2024_01_01", wantChangeset: "a:2024-01-01",
		},
		{
			name: "YAML integer", file: "c.yaml",
			content:  "databaseChangeLog:\n  - changeSet: {id: 20240101120000, author: a, changes: [{sql: SELECT 1;}]}\n",
			wantName: "a_20240101120000", wantChangeset: "a:20240101120000",
		},
		{
			name: "YAML dotted number", file: "c.yaml",
			content:  "databaseChangeLog:\n  - changeSet: {id: 1.10, author: a, changes: [{sql: SELECT 1;}]}\n",
			wantName: "a_1_10", wantChangeset: "a:1.10",
		},
		{
			name: "JSON integer", file: "c.json",
			content:  `{"databaseChangeLog": [{"changeSet": {"id": 20240101120000, "author": "a", "changes": [{"sql": "SELECT 1;"}]}}]}`,
			wantName: "a_20240101120000", wantChangeset: "a:20240101120000",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			migrations := parseLiquibaseChangelogFile(c, test.file, test.content)

			c.Assert(migrations, qt.HasLen, 1)
			c.Assert(migrations[0].Name, qt.Equals, test.wantName)
			c.Assert(migrations[0].Changeset, qt.Equals, test.wantChangeset)
		})
	}
}

// TestLiquibaseDocumentAliases_HappyPath reads anchors, aliases and merge keys,
// which a YAML changelog uses to share columns between tables.
func TestLiquibaseDocumentAliases_HappyPath(t *testing.T) {
	c := qt.New(t)

	result, err := parseLiquibaseFor(c, "postgres", fstest.MapFS{"c.yaml": {Data: []byte(`databaseChangeLog:
  - changeSet:
      id: 1
      author: a
      changes:
        - createTable:
            tableName: t
            columns:
              - column: &created {name: created, type: date, defaultValueDate: 2024-01-02}
              - column: {<<: *created, name: updated}
        - createTable:
            tableName: u
            columns:
              - column: *created
`)}})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Migrations, qt.HasLen, 1)
	c.Assert(result.Migrations[0].UpSQL, qt.Equals,
		"CREATE TABLE \"t\" (\n  \"created\" date DEFAULT '2024-01-02',\n  \"updated\" date DEFAULT '2024-01-02'\n);\n"+
			"CREATE TABLE \"u\" (\n  \"created\" date DEFAULT '2024-01-02'\n);")
}
