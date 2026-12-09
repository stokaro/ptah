package mssqlstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlstorage"
)

func TestValidateFilegroup_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name      string
		filegroup mssqlstorage.Filegroup
	}{
		{"no files", mssqlstorage.Filegroup{Name: "fg_hot"}},
		{"a file beside the database", mssqlstorage.Filegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1"}}}},
		{"a Linux path", mssqlstorage.Filegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "f", Path: "/var/opt/mssql/data/f.ndf"}}}},
		{"a Windows path", mssqlstorage.Filegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "f", Path: `D:\data\f.ndf`}}}},
		{"a share", mssqlstorage.Filegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "f", Path: `\\server\data\f.ndf`}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mssqlstorage.ValidateFilegroup(test.filegroup), qt.IsNil)
		})
	}
}

func TestValidateFilegroup_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name      string
		filegroup mssqlstorage.Filegroup
		want      string
	}{
		{"no name", mssqlstorage.Filegroup{}, `.*a filegroup needs a name`},
		{"primary", mssqlstorage.Filegroup{Name: "primary"}, `.*the PRIMARY filegroup belongs to every database.*`},
		{"a relative path", mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Name: "f", Path: "data/f.ndf"}}}, `.*which is not absolute.*`},
		{"a file twice", mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Name: "f"}, {Name: "F "}}}, `.*names file "F " twice`},
		{"a file without a name", mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Path: "/x.ndf"}}}, `.*needs a name`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := mssqlstorage.ValidateFilegroup(test.filegroup)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func TestValidateFunction_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		function mssqlstorage.PartitionFunction
		want     string
	}{
		{"no input", mssqlstorage.PartitionFunction{Name: "pf"}, `.*needs an input type`},
		{"an injected input", mssqlstorage.PartitionFunction{Name: "pf", Input: "int); DROP TABLE t; --"}, `.*which is not a type name`},
		{"an unknown range", mssqlstorage.PartitionFunction{Name: "pf", Input: "int", Range: "UP"}, `.*SQL Server takes LEFT or RIGHT`},
		{"an expression", mssqlstorage.PartitionFunction{Name: "pf", Input: "int", Values: []string{"1); DROP TABLE t; --"}}, `.*not a number or a quoted literal`},
		{"an unbalanced quote", mssqlstorage.PartitionFunction{Name: "pf", Input: "date", Values: []string{"'a'b'"}}, `.*not a number or a quoted literal`},
		{"a boundary twice", mssqlstorage.PartitionFunction{Name: "pf", Input: "int", Values: []string{"100", "'100'"}}, `.*names boundary value '100' twice`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := mssqlstorage.ValidateFunction(test.function)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func TestValidateFunction_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(mssqlstorage.ValidateFunction(mssqlstorage.PartitionFunction{Name: "pf", Input: "date", Range: "right",
		Values: []string{"'2024-01-01'", "N'it''s'", "-1.5"}}), qt.IsNil)
}

func TestValidateScheme_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		scheme mssqlstorage.PartitionScheme
		want   string
	}{
		{"no function", mssqlstorage.PartitionScheme{Name: "ps", Filegroups: []string{"PRIMARY"}}, `.*needs a name`},
		{"no filegroup", mssqlstorage.PartitionScheme{Name: "ps", Function: "pf"}, `.*maps its partitions to no filegroup`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := mssqlstorage.ValidateScheme(test.scheme)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func TestCanonicalType(t *testing.T) {
	for _, test := range []struct{ input, want string }{
		{"INT", "int"},
		{"datetime2", "datetime2(7)"},
		{"decimal", "decimal(18,0)"},
		{"Decimal( 10, 2 )", "decimal(10,2)"},
		{"nvarchar", "nvarchar(1)"},
		{"nvarchar(50)", "nvarchar(50)"},
	} {
		t.Run(test.input, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mssqlstorage.CanonicalType(test.input), qt.Equals, test.want)
		})
	}
}

func TestBoundaryText(t *testing.T) {
	for _, test := range []struct{ value, want string }{
		{"100", "100"},
		{"'100'", "100"},
		{"N'it''s'", "it's"},
		{" '2024-01-01' ", "2024-01-01"},
	} {
		t.Run(test.value, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mssqlstorage.BoundaryText(test.value), qt.Equals, test.want)
		})
	}
}

func TestSchemeCanonical(t *testing.T) {
	for _, test := range []struct {
		name       string
		filegroups []string
		want       []string
	}{
		{"one repeated filegroup", []string{"fg", "fg", "fg"}, []string{"fg"}},
		{"different filegroups", []string{"fg", "PRIMARY"}, []string{"fg", "PRIMARY"}},
		{"one filegroup", []string{"fg"}, []string{"fg"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: test.filegroups}.Canonical()
			c.Assert(got.Filegroups, qt.DeepEquals, test.want)
		})
	}
}

func TestStatements(t *testing.T) {
	for _, test := range []struct {
		name      string
		operation mssqlstorage.Operation
		want      []string
	}{
		{
			name: "a filegroup with a file at a path",
			operation: mssqlstorage.Operation{Action: mssqlstorage.CreateFilegroup, Filegroup: &mssqlstorage.Filegroup{Name: "fg]x",
				Files: []mssqlstorage.File{{Name: "f'1", Path: "/data/f'1.ndf"}}}},
			want: []string{
				"ALTER DATABASE CURRENT ADD FILEGROUP [fg]]x];",
				"ALTER DATABASE CURRENT ADD FILE (NAME = N'f''1', FILENAME = N'/data/f''1.ndf') TO FILEGROUP [fg]]x];",
			},
		},
		{
			name: "a file beside the database",
			operation: mssqlstorage.Operation{Action: mssqlstorage.AddFile, Filegroup: &mssqlstorage.Filegroup{Name: "fg",
				Files: []mssqlstorage.File{{Name: "f1"}}}},
			want: []string{"EXEC sp_executesql N'DECLARE @ptah_path nvarchar(4000) = (SELECT LEFT(physical_name, LEN(physical_name) - " +
				"PATINDEX(N''%[\\/]%'', REVERSE(physical_name)) + 1) FROM sys.database_files WHERE file_id = 1) + DB_NAME() + N''_f1.ndf''; " +
				"DECLARE @ptah_add nvarchar(max) = N''ALTER DATABASE CURRENT ADD FILE (NAME = N''''f1'''', FILENAME = N'''''' + " +
				"REPLACE(@ptah_path, N'''''''', N'''''''''''') + N'''''') TO FILEGROUP [fg]''; EXEC (@ptah_add);';"},
		},
		{
			name: "a filegroup removed with its files",
			operation: mssqlstorage.Operation{Action: mssqlstorage.DropFilegroup, Filegroup: &mssqlstorage.Filegroup{Name: "fg",
				Files: []mssqlstorage.File{{Name: "f1", Path: "/data/f1.ndf"}}}},
			want: []string{"ALTER DATABASE CURRENT REMOVE FILE [f1];", "ALTER DATABASE CURRENT REMOVE FILEGROUP [fg];"},
		},
		{
			name: "a function with the default range",
			operation: mssqlstorage.Operation{Action: mssqlstorage.CreateFunction, Function: &mssqlstorage.PartitionFunction{Name: "pf",
				Input: "DATETIME2", Values: []string{"'2024-01-01'", " '2025-01-01'"}}},
			want: []string{"CREATE PARTITION FUNCTION [pf] (datetime2(7)) AS RANGE LEFT FOR VALUES ('2024-01-01', '2025-01-01');"},
		},
		{
			name:      "a scheme on one filegroup",
			operation: mssqlstorage.Operation{Action: mssqlstorage.CreateScheme, Scheme: &mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg", "fg"}}},
			want:      []string{"CREATE PARTITION SCHEME [ps] AS PARTITION [pf] ALL TO ([fg]);"},
		},
		{
			name:      "a scheme on several filegroups",
			operation: mssqlstorage.Operation{Action: mssqlstorage.CreateScheme, Scheme: &mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg", "PRIMARY"}}},
			want:      []string{"CREATE PARTITION SCHEME [ps] AS PARTITION [pf] TO ([fg], [PRIMARY]);"},
		},
		{
			name:      "a scheme dropped",
			operation: mssqlstorage.Operation{Action: mssqlstorage.DropScheme, Scheme: &mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg"}}},
			want:      []string{"DROP PARTITION SCHEME [ps];"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.operation.Validate(), qt.IsNil)
			c.Assert(mssqlstorage.Statements(&test.operation), qt.DeepEquals, test.want)
		})
	}
}

// ALTER DATABASE is refused inside a user transaction, so a filegroup step
// runs outside one; a partition function or scheme runs in either.
func TestOperationTransaction(t *testing.T) {
	for _, test := range []struct {
		name      string
		operation mssqlstorage.Operation
		want      plangraph.Transaction
	}{
		{"filegroup", mssqlstorage.Operation{Action: mssqlstorage.CreateFilegroup, Filegroup: &mssqlstorage.Filegroup{Name: "fg"}}, plangraph.TransactionForbidden},
		{"file", mssqlstorage.Operation{Action: mssqlstorage.RemoveFile, Filegroup: &mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Name: "f"}}}}, plangraph.TransactionForbidden},
		{"function", mssqlstorage.Operation{Action: mssqlstorage.DropFunction, Function: &mssqlstorage.PartitionFunction{Name: "pf", Input: "int"}}, plangraph.TransactionAllowed},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.operation.Transaction(), qt.Equals, test.want)
		})
	}
}

func TestOperationEffect(t *testing.T) {
	for _, test := range []struct {
		name      string
		operation mssqlstorage.Operation
		want      schemaext.Impact
	}{
		{"filegroup removed", mssqlstorage.Operation{Action: mssqlstorage.DropFilegroup, Filegroup: &mssqlstorage.Filegroup{Name: "fg"}}, schemaext.Destructive},
		{"file removed", mssqlstorage.Operation{Action: mssqlstorage.RemoveFile, Filegroup: &mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Name: "f"}}}}, schemaext.Destructive},
		{"scheme dropped", mssqlstorage.Operation{Action: mssqlstorage.DropScheme, Scheme: &mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg"}}}, schemaext.Behavioral},
		{"file added", mssqlstorage.Operation{Action: mssqlstorage.AddFile, Filegroup: &mssqlstorage.Filegroup{Name: "fg", Files: []mssqlstorage.File{{Name: "f"}}}}, schemaext.Additive},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.operation.Effect().Impact, qt.Equals, test.want)
		})
	}
}

func TestOperationValidate_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name      string
		operation mssqlstorage.Operation
		want      string
	}{
		{"no object", mssqlstorage.Operation{Action: mssqlstorage.CreateFilegroup}, `.*names 0 objects, not one`},
		{"two files", mssqlstorage.Operation{Action: mssqlstorage.AddFile, Filegroup: &mssqlstorage.Filegroup{Name: "fg",
			Files: []mssqlstorage.File{{Name: "a"}, {Name: "b"}}}}, `.*names 2 files, not one`},
		{"another object", mssqlstorage.Operation{Action: mssqlstorage.CreateScheme, Function: &mssqlstorage.PartitionFunction{Name: "pf", Input: "int"}}, `.*names no partition scheme`},
		{"an unknown action", mssqlstorage.Operation{Action: "rename", Filegroup: &mssqlstorage.Filegroup{Name: "fg"}}, `.*has action "rename"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.operation.Validate(), qt.ErrorMatches, test.want)
		})
	}
}

func TestSplitList_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name string
		text string
		want []string
	}{
		{"empty", "", nil},
		{"numbers", "100, 200", []string{"100", "200"}},
		{"a comma inside a literal", "N'a,b', N'c'", []string{"N'a,b'", "N'c'"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := mssqlstorage.SplitList(test.text)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestSplitList_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, text, want string }{
		{"an empty entry", "a,,b", `.*has an empty entry`},
		{"an unterminated quote", "'a,b", `.*has an unterminated quote`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := mssqlstorage.SplitList(test.text)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}

func TestSameBoundary_HappyPath(t *testing.T) {
	cases := []struct {
		name, input, declared, read string
	}{
		{name: "decimal scale", input: "decimal(10,2)", declared: "1.5", read: "1.50"},
		{name: "quoted number", input: "int", declared: "'100'", read: "100"},
		{name: "date at midnight", input: "datetime2(7)", declared: "'2024-01-01'", read: "2024-01-01T00:00:00"},
		{name: "fraction", input: "datetime2(7)", declared: "'2024-01-01 12:30:00.5'", read: "2024-01-01T12:30:00.5000000"},
		{name: "unseparated date", input: "date", declared: "'20240101'", read: "2024-01-01"},
		{name: "offset", input: "datetimeoffset(7)", declared: "'2024-01-01 02:00:00 +02:00'", read: "2024-01-01T00:00:00Z"},
		{name: "unicode prefix", input: "nvarchar(10)", declared: "N'm'", read: "'m'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mssqlstorage.SameBoundary(tc.input, tc.declared, tc.read), qt.IsTrue)
		})
	}
}

func TestSameBoundary_FailurePath(t *testing.T) {
	cases := []struct {
		name, input, declared, read string
	}{
		{name: "another number", input: "decimal(10,2)", declared: "1.5", read: "1.51"},
		{name: "another day", input: "date", declared: "'2024-01-01'", read: "2024-01-02"},
		{name: "not a date", input: "date", declared: "'soon'", read: "2024-01-02"},
		{name: "text compares as text", input: "nvarchar(10)", declared: "'1.5'", read: "'1.50'"},
		{name: "case of text", input: "nvarchar(10)", declared: "'M'", read: "'m'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mssqlstorage.SameBoundary(tc.input, tc.declared, tc.read), qt.IsFalse)
		})
	}
}
