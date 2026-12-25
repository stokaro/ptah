package clientdelimiter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/dialectlexer"
)

// A line that starts with the word delimiter inside an open statement is part
// of it: a column, a COPY option, a PL/SQL declaration. Each script is handed
// back byte for byte.
func TestNormalizeFor_DelimiterLineInsideAStatement_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		script  string
	}{
		{
			name:    "a column named delimiter",
			dialect: "postgres",
			script:  "CREATE TABLE c (\n  id int,\n  delimiter text NOT NULL,\n  quote text\n);\n",
		},
		{
			name:    "a column named delimiter on MySQL",
			dialect: "mysql",
			script:  "CREATE TABLE c (\n  id int,\n  delimiter text NOT NULL,\n  quote text\n);\n",
		},
		{
			name:    "a column named delimiter after a comment",
			dialect: "sqlite",
			script:  "CREATE TABLE c (\n  id int, -- the separator\n  /* of the file */\n  delimiter text\n);\n",
		},
		{
			name:    "a COPY option",
			dialect: "postgres",
			script:  "COPY cc FROM PROGRAM 'printf 1,x'\nDELIMITER ',';\n",
		},
		{
			name:    "an index hint on a line of its own",
			dialect: "mysql",
			script:  "SELECT a FROM t\nuse index\ndelimiter x\n",
		},
		{
			name:    "a use command with more on its line",
			dialect: "mysql",
			script:  "use shop SELECT 1\nDELIMITER //\n",
		},
		{
			name:    "a use command with a statement behind its comment",
			dialect: "mysql",
			script:  "use shop /* c */ SELECT 1\nDELIMITER //\n",
		},
		{
			name:    "a use command with an executable comment",
			dialect: "mysql",
			script:  "use shop /*!40101 x */\nDELIMITER //\n",
		},
		{
			name:    "a use command with a semicolon in its comment",
			dialect: "mysql",
			script:  "use shop -- a; b\nDELIMITER //\n",
		},
		{
			name:    "a use command with two dashes that open no comment",
			dialect: "mysql",
			script:  "use shop --b\nDELIMITER //\n",
		},
		{
			name:    "an open statement at the start of a script",
			dialect: "mysql",
			script:  "SELECT 1 AS\ndelimiter x\n",
		},
		{
			name:    "a statement an executable comment opens",
			dialect: "mysql",
			script:  "/*!40101 SET NAMES utf8 */\nDELIMITER //\n",
		},
		{
			name:    "a PL/SQL declaration after another",
			dialect: "oracle",
			script:  "CREATE OR REPLACE PROCEDURE p AS\n  n NUMBER;\n  delimiter VARCHAR2(1) := ',';\nBEGIN\n  NULL;\nEND;\n/\n",
		},
		{
			name:    "a PL/SQL assignment",
			dialect: "oracle",
			script:  "CREATE OR REPLACE PROCEDURE p AS\n  delimiter VARCHAR2(1);\nBEGIN\n  NULL;\n  delimiter := ';';\nEND;\n/\n",
		},
		{
			name:    "an assignment in the code after a terminator line",
			dialect: "oracle",
			script:  "BEGIN\n  NULL;\nEND;\n/\nDECLARE\n  n NUMBER;\n  delimiter CHAR(1);\nBEGIN\n  NULL;\nEND;\n/\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := dialectlexer.ClientDelimiters(test.script, test.dialect, capability.Capabilities{})

			c.Assert(got.Text, qt.Equals, test.script)
			c.Assert(got.Boundaries(), qt.HasLen, 0)
		})
	}
}

// Under a declared delimiter a semicolon does not end the statement, so a line
// after one is still part of it, as in the mysql client.
func TestNormalizeFor_DelimiterLineUnderADeclaredDelimiter_HappyPath(t *testing.T) {
	c := qt.New(t)
	script := "DELIMITER //\nCREATE PROCEDURE p() BEGIN\n  SELECT 1;\n  delimiter ;\nEND//\n"

	got, _ := clientdelimiter.NormalizeFor(script, clientdelimiter.Rules{BackslashEscapes: true})

	c.Assert(got, qt.Equals, "CREATE PROCEDURE p() BEGIN\n  SELECT 1;\n  delimiter ;\nEND;\n")
}

// The control: a directive between statements is read, whatever ends the
// statement before it.
func TestNormalizeFor_DelimiterLineBetweenStatements_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		script  string
		want    string
	}{
		{
			name:    "after a semicolon",
			dialect: "mysql",
			script:  "SELECT 1;\nDELIMITER //\nSELECT 2//\n",
			want:    "SELECT 1;\nSELECT 2;\n",
		},
		{
			name:    "after a semicolon and comments",
			dialect: "mysql",
			script:  "SELECT 1; -- done\n\n# next\n/* and */\nDELIMITER //\nSELECT 2//\n",
			want:    "SELECT 1; -- done\n\n# next\n/* and */\nSELECT 2;\n",
		},
		{
			name:    "after a semicolon alone",
			dialect: "mysql",
			script:  "DELIMITER //\nSELECT 1//\n;\nDELIMITER ;\nSELECT 2;\n",
			want:    "SELECT 1;\n;\nSELECT 2;\n",
		},
		{
			name:    "after the declared delimiter on the line of a body",
			dialect: "mysql",
			script:  "DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END;\n//\nDELIMITER ;\nSELECT 2;\n",
			want:    "CREATE PROCEDURE p() BEGIN SELECT 1; END;\n\nSELECT 2;\n",
		},
		{
			name:    "after a use command with no terminator",
			dialect: "mysql",
			script:  "use shop\nDELIMITER //\nSELECT 2//\n",
			want:    "use shop\nSELECT 2;\n",
		},
		{
			name:    "after a use command with a comment to the end of the line",
			dialect: "mysql",
			script:  "USE shop -- the database\r\nDELIMITER //\nSELECT 2//\n",
			want:    "USE shop -- the database\r\nSELECT 2;\n",
		},
		{
			name:    "after a use command with an empty comment",
			dialect: "mysql",
			script:  "use shop --\nDELIMITER //\nSELECT 2//\n",
			want:    "use shop --\nSELECT 2;\n",
		},
		{
			name:    "after a use command with a hash comment",
			dialect: "mariadb",
			script:  "use shop # the database\nDELIMITER //\nSELECT 2//\n",
			want:    "use shop # the database\nSELECT 2;\n",
		},
		{
			name:    "after a quoted use command with a block comment",
			dialect: "mysql",
			script:  "use `the shop` /* the database */\nDELIMITER //\nSELECT 2//\n",
			want:    "use `the shop` /* the database */\nSELECT 2;\n",
		},
		{
			name:    "after a quoted use command under a declared delimiter",
			dialect: "mariadb",
			script:  "DELIMITER //\n  USE `the shop`\nDELIMITER ;\nSELECT 2;\n",
			want:    "  USE `the shop`\nSELECT 2;\n",
		},
		{
			name:    "after a batch separator",
			dialect: "sqlserver",
			script:  "SELECT 1\nGO\nDELIMITER //\nSELECT 2//\n",
			want:    "SELECT 1\nGO\nSELECT 2;\n",
		},
		{
			name:    "after a repeated batch",
			dialect: "sqlserver",
			script:  "SELECT 1\n  go 3 -- thrice\nDELIMITER //\nSELECT 2//\n",
			want:    "SELECT 1\n  go 3 -- thrice\nSELECT 2;\n",
		},
		{
			name:    "after a terminator line",
			dialect: "oracle",
			script:  "BEGIN\n  NULL;\nEND;\n/\nDELIMITER //\nSELECT 2 FROM dual//\n",
			want:    "BEGIN\n  NULL;\nEND;\n/\nSELECT 2 FROM dual;\n",
		},
		{
			name:    "after a PL/SQL unit that ends with its semicolon",
			dialect: "oracle",
			script:  "CREATE OR REPLACE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;\nDELIMITER //\nSELECT 2 FROM dual//\n",
			want:    "CREATE OR REPLACE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;\nSELECT 2 FROM dual;\n",
		},
		{
			name:    "the Atlas form inside a statement",
			dialect: "postgres",
			script:  "SELECT 1\n-- atlas:delimiter $$\nSELECT 2$$\n",
			want:    "SELECT 1\nSELECT 2;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := dialectlexer.ClientDelimiters(test.script, test.dialect, capability.Capabilities{})

			c.Assert(got.Text, qt.Equals, test.want)
		})
	}
}
