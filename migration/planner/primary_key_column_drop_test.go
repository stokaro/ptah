package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// TestPrimaryKeyColumnDrop_LeavesWithTheKey pins where a column the removed primary key
// of its table lists is dropped on MySQL and MariaDB: in the statement that drops the
// key. MariaDB answers `DROP COLUMN created` with Error 1072 while the key lists created
// beside id, and both servers answer the `DROP PRIMARY KEY` that follows a drop of the
// key's only column with Error 1091. The key's drop stays in the statement that adds the
// new key, as it does without a column drop, since `DROP PRIMARY KEY` alone answers
// Error 1075 over an AUTO_INCREMENT column.
func TestPrimaryKeyColumnDrop_LeavesWithTheKey(t *testing.T) {
	tests := []struct {
		name          string
		held, desired string
		want          []string
	}{
		{
			name:    "a key over two columns narrowed to the one the table keeps",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `created`, ADD PRIMARY KEY (`id`)"},
		},
		{
			name:    "a key over three columns narrowed to the one the table keeps",
			held:    `CREATE TABLE pc (id int NOT NULL, a int NOT NULL, b int NOT NULL, PRIMARY KEY (id, a, b));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `a`, DROP COLUMN `b`, ADD PRIMARY KEY (`id`)"},
		},
		{
			name:    "a key over an AUTO_INCREMENT column narrowed to it",
			held:    `CREATE TABLE pc (id int NOT NULL AUTO_INCREMENT, created date NOT NULL, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `created`, ADD PRIMARY KEY (`id`)"},
		},
		{
			name:    "a key moved off the column the plan drops",
			held:    `CREATE TABLE pc (id int NOT NULL, code int NOT NULL, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int NOT NULL, PRIMARY KEY (code));`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `id`, ADD PRIMARY KEY (`code`)"},
		},
		{
			name:    "a key dropped with its only column",
			held:    `CREATE TABLE pc (id int NOT NULL, code int, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int);`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `id`"},
		},
		{
			name:    "a key over two columns dropped with one of them",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, note int, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, note int);`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `created`"},
		},
		{
			name:    "a key over two columns dropped with both",
			held:    `CREATE TABLE pc (a int NOT NULL, b int NOT NULL, note int, PRIMARY KEY (a, b));`,
			desired: `CREATE TABLE pc (note int);`,
			want:    []string{"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `a`", "ALTER TABLE `pc` DROP COLUMN `b`"},
		},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(columnKeyPlan(c, dialect, test.held, test.desired), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestPrimaryKeyColumnDrop_OtherColumnsStayWhereTheyWere is the control: a dropped
// column the key does not list is dropped where the plan drops columns, ahead of the
// key's replacement, and a key replaced with no column drop keeps its statement.
func TestPrimaryKeyColumnDrop_OtherColumnsStayWhereTheyWere(t *testing.T) {
	tests := []struct {
		name          string
		held, desired string
		want          []string
	}{
		{
			name:    "a column outside the key dropped beside one in it",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, note int, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want: []string{
				"ALTER TABLE `pc` DROP COLUMN `note`",
				"ALTER TABLE `pc` DROP PRIMARY KEY, DROP COLUMN `created`, ADD PRIMARY KEY (`id`)",
			},
		},
		{
			name:    "a column outside the key dropped while the key is narrowed",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, note int, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id));`,
			want: []string{
				"ALTER TABLE `pc` DROP COLUMN `note`",
				"ALTER TABLE `pc` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`)",
			},
		},
		{
			name:    "a column dropped from a table that keeps its key",
			held:    `CREATE TABLE pc (id int NOT NULL, note int, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE `pc` DROP COLUMN `note`"},
		},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(columnKeyPlan(c, dialect, test.held, test.desired), qt.DeepEquals, test.want)
			})
		}
	}
}
