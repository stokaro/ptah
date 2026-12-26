package importer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/importer"
)

// TestLiquibaseXMLRollback_HappyPath keeps every rollback a changeset declares.
// The orders were measured with Liquibase 5.0.4, whose future-rollback-sql
// writes the changes of each element in turn, and the text of an element after
// the changes nested in it.
func TestLiquibaseXMLRollback_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		rollback string
		wantDown string
		empty    bool
	}{
		{
			name:     "two elements",
			rollback: `<rollback>DROP TABLE a;</rollback><rollback>DROP TABLE b;</rollback>`,
			wantDown: "DROP TABLE a;\nDROP TABLE b;",
		},
		{
			name:     "text before a nested change",
			rollback: `<rollback>DROP TABLE a;<sql>DROP TABLE b;</sql></rollback>`,
			wantDown: "DROP TABLE b;\nDROP TABLE a;",
		},
		{
			name:     "text around nested changes",
			rollback: `<rollback>DROP TABLE a;<sql>DROP TABLE b;</sql> DROP TABLE c;<sql>DROP TABLE d;</sql></rollback>`,
			wantDown: "DROP TABLE b;\nDROP TABLE d;\nDROP TABLE a; DROP TABLE c;",
		},
		{
			name:     "an empty element beside one with a change",
			rollback: `<rollback/><rollback>DROP TABLE b;</rollback>`,
			wantDown: "DROP TABLE b;",
		},
		{
			name:     "an empty element alone",
			rollback: `<rollback/>`,
			empty:    true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := parseLiquibaseFor(c, "sqlite", liquibaseXMLOneChangeSet(`<sql>CREATE TABLE a (id int);</sql>`+test.rollback))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Migrations, qt.DeepEquals, []importer.SourceMigration{{
				Version: 1, Name: "simon_1", Path: "changelog.xml", Changeset: "simon:1",
				UpSQL: "CREATE TABLE a (id int);", DownSQL: test.wantDown, EmptyRollback: test.empty,
			}})
		})
	}
}

// TestLiquibaseXMLRollback_FailurePath refuses a reference to another
// changeset's rollback wherever it stands among the rollback elements.
func TestLiquibaseXMLRollback_FailurePath(t *testing.T) {
	const reference = `<rollback changeSetId="0" changeSetAuthor="simon"/>`
	tests := []struct {
		name     string
		rollback string
	}{
		{name: "alone", rollback: reference},
		{name: "before another element", rollback: reference + `<rollback>DROP TABLE b;</rollback>`},
		{name: "after another element", rollback: `<rollback>DROP TABLE b;</rollback>` + reference},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := parseLiquibaseFor(c, "sqlite", liquibaseXMLOneChangeSet(`<sql>CREATE TABLE a (id int);</sql>`+test.rollback))

			c.Assert(err, qt.ErrorMatches,
				`liquibase changeset simon_1 in "changelog.xml": <rollback> refers to another changeset's rollback `+
					`\(changeSetId, changeSetAuthor\); Ptah does not follow the reference, so write the rollback out`)
		})
	}
}
