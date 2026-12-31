package sqlserverbatch_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverbatch"
)

// TestRead_ReadsTheActionOfAnAlter holds an ALTER of each object whose action
// starts with a statement word, and the audit specifications whose event list
// starts with SELECT. Each was parsed on SQL Server 2022 with SET PARSEONLY ON,
// alone and with SELECT 'S2' after it. A stoplist and a search property list
// need a semicolon before anything that follows (Msg 10736 and 10740).
func TestRead_ReadsTheActionOfAnAlter(t *testing.T) {
	for _, text := range []string{
		"ALTER LOGIN l DROP CREDENTIAL c",
		"ALTER ASSEMBLY a DROP FILE ALL",
		"ALTER ASSEMBLY a FROM 'x' WITH PERMISSION_SET = SAFE DROP FILE ALL ADD FILE FROM 'y'",
		"ALTER ASSEMBLY a WITH UNCHECKED DATA DROP FILE 'x', 'y'",
		"ALTER MASTER KEY DROP ENCRYPTION BY SERVICE MASTER KEY",
		"ALTER SYMMETRIC KEY k DROP ENCRYPTION BY PASSWORD = 'x'",
		"ALTER COLUMN ENCRYPTION KEY k DROP VALUE (COLUMN_MASTER_KEY = m)",
		"ALTER SERVER AUDIT SPECIFICATION s DROP (FAILED_LOGIN_GROUP)",
		"ALTER SERVER AUDIT SPECIFICATION s FOR SERVER AUDIT a DROP (FAILED_LOGIN_GROUP), ADD (DATABASE_CHANGE_GROUP)",
		"ALTER DATABASE AUDIT SPECIFICATION s DROP (SELECT ON OBJECT::dbo.t BY public)",
		"ALTER DATABASE AUDIT SPECIFICATION s FOR SERVER AUDIT a DROP (SELECT ON OBJECT::dbo.t BY public)",
		"ALTER DATABASE AUDIT SPECIFICATION s ADD (SELECT ON OBJECT::dbo.t BY public)",
		"CREATE DATABASE AUDIT SPECIFICATION s FOR SERVER AUDIT a ADD (SELECT ON OBJECT::dbo.t BY public)",
		"ALTER FULLTEXT STOPLIST s DROP 'en' LANGUAGE 'Spanish'",
		"ALTER SEARCH PROPERTY LIST l DROP 'x'",
		"ALTER EVENT SESSION s ON SERVER DROP EVENT sqlserver.x",
		"ALTER EVENT SESSION s ON DATABASE DROP EVENT sqlserver.x, DROP EVENT sqlserver.y",
		"ALTER AVAILABILITY GROUP g SET (ROLE = SECONDARY)",
		"ALTER AVAILABILITY GROUP g GRANT CREATE ANY DATABASE",
		"ALTER AVAILABILITY GROUP g DENY CREATE ANY DATABASE",
		"ALTER BROKER PRIORITY p FOR CONVERSATION SET (PRIORITY_LEVEL = 3)",
		"ALTER EXTERNAL DATA SOURCE d SET LOCATION = 'hdfs://x'",
		"ALTER EXTERNAL LANGUAGE l SET (CONTENT = 'x', FILE_NAME = 'y')",
		"ALTER EXTERNAL LANGUAGE l AUTHORIZATION o SET (CONTENT = 'x', FILE_NAME = 'y')",
		"ALTER EXTERNAL LIBRARY l SET (CONTENT = 'x') WITH (LANGUAGE = 'R')",
		"ALTER EXTERNAL LIBRARY l AUTHORIZATION o SET (CONTENT = 'x') WITH (LANGUAGE = 'R')",
		"ALTER RESOURCE GOVERNOR RECONFIGURE",
		"ALTER SERVER CONFIGURATION SET PROCESS AFFINITY CPU = AUTO",
		"ALTER ROLE r DROP MEMBER u",
		"ALTER SERVER ROLE r DROP MEMBER l",
		"ALTER DATABASE audit SET RECOVERY SIMPLE",
		"ALTER DATABASE SCOPED CONFIGURATION FOR SECONDARY SET MAXDOP = 1",
		"ALTER PARTITION FUNCTION f() MERGE RANGE (1)",
	} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)

			alone, err := sqlserverbatch.Read(text)
			c.Assert(err, qt.IsNil)
			c.Assert(render(alone, ""), qt.DeepEquals, []string{"simple: " + text})
			c.Assert(sqlserverbatch.RunsSeveral(alone), qt.IsFalse)

			followed, err := sqlserverbatch.Read(text + "\nSELECT 'S2'")
			c.Assert(err, qt.IsNil)
			c.Assert(render(followed, ""), qt.DeepEquals, []string{"simple: " + text, "simple: SELECT 'S2'"})
		})
	}
}

// TestRead_EndsAnAlterBeforeAStatement holds an ALTER whose action is not a
// statement word, or that has its action already, before a statement that
// starts with the word another ALTER takes as its action. SQL Server 2022
// parses both statements.
func TestRead_EndsAnAlterBeforeAStatement(t *testing.T) {
	tests := []struct {
		name string
		text string
		want []string
	}{
		{
			name: "a DROP after the action of ALTER LOGIN",
			text: "ALTER LOGIN l ADD CREDENTIAL c DROP CREDENTIAL d",
			want: []string{"simple: ALTER LOGIN l ADD CREDENTIAL c", "simple: DROP CREDENTIAL d"},
		},
		{
			name: "a second DROP after the action of ALTER MASTER KEY",
			text: "ALTER MASTER KEY DROP ENCRYPTION BY SERVICE MASTER KEY DROP TABLE t",
			want: []string{"simple: ALTER MASTER KEY DROP ENCRYPTION BY SERVICE MASTER KEY", "simple: DROP TABLE t"},
		},
		{
			name: "a DROP after the options of an audit specification",
			text: "ALTER SERVER AUDIT SPECIFICATION s WITH (STATE = OFF) DROP TABLE t",
			want: []string{"simple: ALTER SERVER AUDIT SPECIFICATION s WITH (STATE = OFF)", "simple: DROP TABLE t"},
		},
		{
			name: "RECONFIGURE after the options of the resource governor",
			text: "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = NULL) RECONFIGURE",
			want: []string{"simple: ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = NULL)", "simple: RECONFIGURE"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := sqlserverbatch.Read(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(render(statements, ""), qt.DeepEquals, test.want)
			assertOffsets(c, test.text, statements)
		})
	}
}

// TestRead_ReadsTheConditionOfAJoin holds a subquery that starts the condition
// of a join, which the server reads as part of the statement, and the same
// parenthesis after an ON that no join waits for. SQL Server 2022 parses each.
func TestRead_ReadsTheConditionOfAJoin(t *testing.T) {
	tests := []struct {
		name string
		text string
		want []string
	}{
		{
			name: "a join of an UPDATE",
			text: "UPDATE a SET a.y = 1 FROM dbo.a AS a JOIN dbo.b AS b ON (SELECT MAX(x) FROM dbo.c) = b.x WHERE a.id = 1",
			want: []string{"simple: UPDATE a SET a.y = 1 FROM dbo.a AS a JOIN dbo.b AS b ON (SELECT MAX(x) FROM dbo.c) = b.x WHERE a.id = 1"},
		},
		{
			name: "nested joins",
			text: "SELECT * FROM a JOIN b JOIN c ON (SELECT 1) = c.x ON (SELECT 2) = b.x SELECT 'S2'",
			want: []string{"simple: SELECT * FROM a JOIN b JOIN c ON (SELECT 1) = c.x ON (SELECT 2) = b.x", "simple: SELECT 'S2'"},
		},
		{
			name: "a join with a hint",
			text: "SELECT * FROM a LEFT OUTER HASH JOIN b ON (SELECT 1) = b.x",
			want: []string{"simple: SELECT * FROM a LEFT OUTER HASH JOIN b ON (SELECT 1) = b.x"},
		},
		{
			name: "SET NOCOUNT ON",
			text: "SET NOCOUNT ON (SELECT 1)",
			want: []string{"simple: SET NOCOUNT ON", "simple: (SELECT 1)"},
		},
		{
			name: "SET NOCOUNT ON after a CROSS JOIN",
			text: "SELECT * FROM a CROSS JOIN b SET NOCOUNT ON (SELECT 1)",
			want: []string{"simple: SELECT * FROM a CROSS JOIN b", "simple: SET NOCOUNT ON", "simple: (SELECT 1)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := sqlserverbatch.Read(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(render(statements, ""), qt.DeepEquals, test.want)
			assertOffsets(c, test.text, statements)
		})
	}
}
