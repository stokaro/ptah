package importer_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/importer"
)

func TestLiquibaseChangesetIdentity_FailurePath(t *testing.T) {
	const xml = `<changeSet id="one" author="a"><sql>SELECT 1;</sql></changeSet>`
	const json = `{"changeSet":{"id":"one","author":"a","changes":[{"sql":{"sql":"SELECT 1;"}}]}}`
	for _, test := range []struct{ name, file, content, want string }{
		{"XML duplicate", "a.xml", "<databaseChangeLog>" + xml + xml + "</databaseChangeLog>", "duplicate liquibase changeset a:one"},
		{"XML blank author", "a.xml", `<databaseChangeLog><changeSet id="one" author=" "><sql>SELECT 1;</sql></changeSet></databaseChangeLog>`, "missing author:id"},
		{"JSON duplicate", "a.json", `{"databaseChangeLog":[` + json + "," + json + `]}`, "duplicate liquibase changeset a:one"},
		{"JSON missing id", "a.json", `{"databaseChangeLog":[{"changeSet":{"author":"a","changes":[{"sql":{"sql":"SELECT 1;"}}]}}]}`, "missing author:id"},
		{"YAML missing author", "a.yaml", "databaseChangeLog:\n- changeSet:\n    id: one\n    changes: [{sql: {sql: SELECT 1}}]\n", "missing author:id"},
		{"SQL duplicate", "a.sql", "--liquibase formatted sql\n--changeset a:one\nSELECT 1;\n--changeset a:\"one\"\nSELECT 2;", "duplicate liquibase changeset a:one"},
		{"SQL blank id", "a.sql", "--liquibase formatted sql\n--changeset a:\"\"\nSELECT 1;", "missing author:id"},
		{"SQL incomplete quote", "a.sql", "--liquibase formatted sql\n--changeset a:\"word\nSELECT 1;", "missing author:id"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parseLiquibaseChangelogError(c, test.file, test.content), qt.ErrorMatches, ".*"+test.want+".*")
		})
	}
}

func TestLiquibaseChangesetIdentity_HappyPath(t *testing.T) {
	const sql = `--liquibase formatted sql
--changeset John Smith:1
SELECT 1;
--changeset "John Smith":"id context:x"
SELECT 2;
--changeset a:"create users"
SELECT 3;
--changeset a:"create posts" runInTransaction:false
SELECT 4;`
	c := qt.New(t)
	got := parseLiquibaseChangelogFile(c, "a.sql", sql)
	c.Assert(got, qt.HasLen, 4)
	c.Assert(got[0].Name, qt.Equals, "John_Smith_1")
	c.Assert(got[1].Name, qt.Equals, "John_Smith_id_context_x")
	c.Assert(got[2].Name, qt.Equals, "a_create_users")
	c.Assert(got[3].Name, qt.Equals, "a_create_posts")
	c.Assert(got[3].UpNoTransaction, qt.IsTrue)
}

func TestLiquibaseSourceAccounting(t *testing.T) {
	c := qt.New(t)
	files := fstest.MapFS{
		"a.xml": {Data: []byte(`<databaseChangeLog>
 <changeSet author="a" id="1" dbms="mysql"><sqlFile path="my.sql"/></changeSet>
 <changeSet author="a" id="2" ignore="true"><sqlFile path="./omit.sql"/></changeSet>
 <changeSet author="a" id="3"><sql>SELECT 3;</sql><sqlFile dbms="mysql" path="drop.sql"/>
 <rollback><sqlFile dbms="mysql" path="undo.sql"/></rollback></changeSet>
 </databaseChangeLog>`)},
		"my.sql": {}, "omit.sql": {}, "drop.sql": {}, "undo.sql": {}, "unused.sql": {},
		"nested/a.xml":        {Data: []byte("<databaseChangeLog/>")},
		"nested/b.yaml":       {Data: []byte("databaseChangeLog: []")},
		"nested/c.json":       {Data: []byte(`{"databaseChangeLog":[]}`)},
		"nested/settings.yml": {Data: []byte("some: value")},
		"nested/README":       {},
	}
	parsed, err := parseLiquibaseOn(c, "postgresql", files)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Migrations, qt.HasLen, 1)
	c.Assert(parsed.Skipped, qt.HasLen, 4)
	parser, err := importer.ParserByName("liquibase")
	c.Assert(err, qt.IsNil)
	declined, err := importer.AccountForSource(files, parser, parsed)
	c.Assert(err, qt.IsNil)
	var blocking []string
	for _, entry := range importer.BlockingDeclines(declined) {
		blocking = append(blocking, entry.Path)
	}
	c.Assert(blocking, qt.DeepEquals, []string{"nested/a.xml", "nested/b.yaml", "nested/c.json", "unused.sql"})
	c.Assert(declined, qt.HasLen, 6)
}
