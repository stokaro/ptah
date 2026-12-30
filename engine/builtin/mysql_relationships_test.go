package builtin_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

func TestMySQLDeclaredRelationships(t *testing.T) {
	for _, tc := range []struct{ name, dialect, sql string }{
		{"child and parent column spelling", "mysql", "CREATE TABLE p (Id INT PRIMARY KEY); CREATE TABLE c (pid INT, CONSTRAINT f FOREIGN KEY (PID) REFERENCES p(id));"},
		{"child and parent column spelling", "sqlite", "CREATE TABLE p (Id INT PRIMARY KEY); CREATE TABLE c (pid INT, CONSTRAINT f FOREIGN KEY (PID) REFERENCES p(id));"},
		{"unspecified character set", "mysql", "CREATE TABLE p (id VARCHAR(36) PRIMARY KEY) DEFAULT CHARSET=utf8mb4; CREATE TABLE c(pid VARCHAR(36), CONSTRAINT f FOREIGN KEY (pid) REFERENCES p(id));"},
		{"unspecified collation", "mysql", "CREATE TABLE p (id VARCHAR(36) PRIMARY KEY) COLLATE=utf8mb4_0900_ai_ci; CREATE TABLE c(pid VARCHAR(36), CONSTRAINT f FOREIGN KEY (pid) REFERENCES p(id));"},
		{"UTF8 alias", "mysql", "CREATE TABLE p (id VARCHAR(36) PRIMARY KEY) DEFAULT CHARSET=utf8; CREATE TABLE c(pid VARCHAR(36), CONSTRAINT f FOREIGN KEY (pid) REFERENCES p(id)) DEFAULT CHARSET=utf8mb3;"},
		{"boolean alias", "mysql", "CREATE TABLE p (id TINYINT(1) PRIMARY KEY); CREATE TABLE c(pid BOOLEAN, CONSTRAINT f FOREIGN KEY (pid) REFERENCES p(id));"},
		{"tenants", "mysql", "CREATE TABLE a.p(id INT PRIMARY KEY); CREATE TABLE a.c(pid INT, CONSTRAINT f FOREIGN KEY(pid) REFERENCES a.p(id)); CREATE TABLE b.p(id INT PRIMARY KEY); CREATE TABLE b.c(pid INT, CONSTRAINT f FOREIGN KEY(pid) REFERENCES b.p(id));"},
		{"routine kinds", "mysql", "CREATE FUNCTION Foo() RETURNS INT DETERMINISTIC RETURN 1; CREATE PROCEDURE foo() SELECT 1;"},
		{"routine kinds", "mariadb", "CREATE FUNCTION Foo() RETURNS INT DETERMINISTIC RETURN 1; CREATE PROCEDURE foo() SELECT 1;"},
	} {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte(tc.sql), tc.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(builtin.ValidateSchema(&db, tc.dialect), qt.IsNil)
			statements, err := builtin.GetOrderedCreateStatements(&db, tc.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(len(statements) >= 2, qt.IsTrue)
		})
	}
}

func TestMySQLIndexedReferences(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"primary suffix", "CREATE TABLE p(id int PRIMARY KEY,a int, KEY ka(a)); CREATE TABLE c(x int, y int, CONSTRAINT f FOREIGN KEY(x,y) REFERENCES p(a,id));"},
		{"hash as btree", "CREATE TABLE p(id int PRIMARY KEY,a int, UNIQUE KEY ka(a) USING HASH); CREATE TABLE c(x int, CONSTRAINT f FOREIGN KEY(x) REFERENCES p(a));"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte(tc.sql), "mysql")
			c.Assert(err, qt.IsNil)
			c.Assert(builtin.ValidateSchemaWithCapabilities(&db, "mysql", capability.MySQL8019()), qt.IsNil)
		})
	}
}

func TestMySQLProcedureSignature_FailurePath(t *testing.T) {
	for _, param := range []string{"IN p REAL", "OUT p NCHAR(5)", "INOUT p INT ZEROFILL"} {
		t.Run(param, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte("CREATE PROCEDURE pr("+param+") SELECT 1;"), "mysql")
			c.Assert(err, qt.IsNil)
			_, err = builtin.GetOrderedCreateStatements(&db, "mysql")
			c.Assert(err, qt.ErrorMatches, "(?s).*procedure pr: parameter p:.*")
		})
	}
}

func BenchmarkMySQLSerialKeys(b *testing.B) {
	var sql strings.Builder
	for i := range 160 {
		fmt.Fprintf(&sql, "CREATE TABLE t%[1]d(id SERIAL PRIMARY KEY,a INT,b INT,CONSTRAINT u%[1]d UNIQUE(a), CONSTRAINT k%[1]d CHECK(b>0));", i)
	}
	db, _, err := sqlschema.Read([]byte(sql.String()), "mysql")
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if err := builtin.ValidateSchema(&db, "mysql"); err != nil {
			b.Fatal(err)
		}
	}
}

func TestForeignKeyNameScope(t *testing.T) {
	const sql = "CREATE TABLE p (id INT PRIMARY KEY); CREATE TABLE c (pid INT, CONSTRAINT f FOREIGN KEY(pid) REFERENCES p(id)); CREATE TABLE d (pid INT, CONSTRAINT f FOREIGN KEY(pid) REFERENCES p(id));"
	c := qt.New(t)
	db, _, err := sqlschema.Read([]byte(sql), "mariadb")
	c.Assert(err, qt.IsNil)
	c.Assert(builtin.ValidateSchemaWithCapabilities(&db, "mariadb", capability.ResolveServerVersion("mariadb", "12.1.2-MariaDB").Capabilities), qt.IsNil)
	c.Assert(builtin.ValidateSchemaWithCapabilities(&db, "mariadb", capability.ResolveServerVersion("mariadb", "12.0.2-MariaDB").Capabilities), qt.ErrorMatches, "(?s).*duplicated in database constraint namespace.*")
	c.Assert(builtin.ValidateSchemaWithCapabilities(&db, "oracle", capability.Oracle23()), qt.ErrorMatches, "(?s).*duplicated in schema .*constraint namespace.*")
}
