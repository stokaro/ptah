package mssql_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
	"ptah.run/internal/mssqlstorage"
)

// storageRows answers the reader's three storage queries with the rows given
// for each, matched by the catalog view only that query reads, and every
// other query with no rows.
type storageRows struct {
	filegroups [][]driver.Value
	functions  [][]driver.Value
	schemes    [][]driver.Value
	failure    error
}

func (s storageRows) handler(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "fg.type = 'FG'"):
		return dbtest.QueryResult{Columns: []string{"id", "name", "file", "path"}, Rows: s.filegroups}, s.failure
	case strings.Contains(query, "sys.partition_range_values"):
		return dbtest.QueryResult{Columns: []string{"id", "name", "right", "type", "max_length", "precision", "scale",
			"boundary", "text"}, Rows: s.functions}, nil
	case strings.Contains(query, "sys.destination_data_spaces"):
		return dbtest.QueryResult{Columns: []string{"id", "name", "function", "filegroup"}, Rows: s.schemes}, nil
	default:
		return dbtest.QueryResult{}, nil
	}
}

// function is one row of the partition function read.
func function(id int64, name string, right bool, input string, maxLength, precision, scale int64, boundary, text any) []driver.Value {
	return []driver.Value{id, name, right, input, maxLength, precision, scale, boundary, text}
}

func TestReader_ReadsStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	rows := storageRows{
		filegroups: [][]driver.Value{
			{int64(2), "fg_hot", "fg_hot_1", "/var/opt/mssql/data/app_fg_hot_1.ndf"},
			{int64(2), "fg_hot", "fg_hot_2", `D:\data\fg_hot_2.ndf`},
			{int64(3), "fg_empty", "", ""},
		},
		functions: [][]driver.Value{
			function(65536, "pf_ids", true, "int", 4, 10, 0, int64(1), "100"),
			function(65536, "pf_ids", true, "int", 4, 10, 0, int64(2), "200"),
			function(65537, "pf_days", false, "datetime2", 8, 27, 7, int64(1), "2024-01-01T00:00:00"),
			function(65538, "pf_names", false, "nvarchar", 100, 0, 0, int64(1), "o'k"),
			function(65539, "pf_none", false, "decimal", 9, 10, 2, nil, nil),
		},
		schemes: [][]driver.Value{
			{int64(65601), "ps_all", "pf_ids", "fg_hot"},
			{int64(65601), "ps_all", "pf_ids", "fg_hot"},
			{int64(65601), "ps_all", "pf_ids", "fg_hot"},
			{int64(65602), "ps_mixed", "pf_ids", "fg_hot"},
			{int64(65602), "ps_mixed", "pf_ids", "PRIMARY"},
			{int64(65602), "ps_mixed", "pf_ids", "fg_hot"},
		},
	}
	db := dbtest.Open(t, rows.handler)

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	objects, err := live.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	values := make(map[string]schemaext.Value, len(objects))
	for _, object := range objects {
		values[object.Ref.Name.Source] = object.Value
	}
	c.Assert(values, qt.DeepEquals, map[string]schemaext.Value{
		"fg_hot": &mssqlstorage.ObservedFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{
			{Name: "fg_hot_1", Path: "/var/opt/mssql/data/app_fg_hot_1.ndf"}, {Name: "fg_hot_2", Path: `D:\data\fg_hot_2.ndf`}}},
		"fg_empty": &mssqlstorage.ObservedFilegroup{Name: "fg_empty"},
		"pf_ids":   &mssqlstorage.ObservedFunction{Name: "pf_ids", Input: "int", Range: "RIGHT", Values: []string{"100", "200"}},
		"pf_days":  &mssqlstorage.ObservedFunction{Name: "pf_days", Input: "datetime2(7)", Range: "LEFT", Values: []string{"'2024-01-01T00:00:00'"}},
		"pf_names": &mssqlstorage.ObservedFunction{Name: "pf_names", Input: "nvarchar(50)", Range: "LEFT", Values: []string{"N'o''k'"}},
		"pf_none":  &mssqlstorage.ObservedFunction{Name: "pf_none", Input: "decimal(10,2)", Range: "LEFT"},
		"ps_all":   &mssqlstorage.ObservedScheme{Name: "ps_all", Function: "pf_ids", Filegroups: []string{"fg_hot"}},
		"ps_mixed": &mssqlstorage.ObservedScheme{Name: "ps_mixed", Function: "pf_ids", Filegroups: []string{"fg_hot", "PRIMARY", "fg_hot"}},
	})
	for _, kind := range mssqlstorage.Kinds() {
		c.Assert(live.FeatureCoverage.Lookup(kind, mssqlstorage.Ref(kind, "absent")).State, qt.Equals, schemaext.Complete)
	}
}

// TestReader_ReadsStorage_KeepsWhatItCannotWriteBack reads a function whose
// boundary is binary and one whose boundary is NULL. Neither has a literal
// Ptah writes back as it is, so each is recorded as present and
// unrepresentable, which a comparison leaves alone, rather than failing the
// read or describing a function without the boundary.
func TestReader_ReadsStorage_KeepsWhatItCannotWriteBack(t *testing.T) {
	c := qt.New(t)
	rows := storageRows{functions: [][]driver.Value{
		function(65536, "pf_bytes", false, "varbinary", 8, 0, 0, int64(1), "0x01"),
		function(65537, "pf_null", false, "int", 4, 10, 0, int64(1), nil),
	}}
	db := dbtest.Open(t, rows.handler)

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.FeatureObjects.Len(), qt.Equals, 0)
	bytes := live.FeatureCoverage.Lookup(mssqlstorage.FunctionKind, mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf_bytes"))
	c.Assert(bytes.State, qt.Equals, schemaext.Unrepresentable)
	c.Assert(bytes.Reason, qt.Equals, "a boundary value of type varbinary, which Ptah cannot write back")
	null := live.FeatureCoverage.Lookup(mssqlstorage.FunctionKind, mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf_null"))
	c.Assert(null.State, qt.Equals, schemaext.Unrepresentable)
	c.Assert(null.Reason, qt.Equals, "a NULL boundary value, which Ptah cannot write back")
}

func TestReader_ReadsStorage_FailurePath(t *testing.T) {
	c := qt.New(t)
	failure := errors.New("permission denied on sys.filegroups")
	db := dbtest.Open(t, storageRows{failure: failure}.handler)

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.ErrorIs, failure)
	c.Assert(err, qt.ErrorMatches, `sqlserver: read filegroups and partitioning: .*`)
	c.Assert(live, qt.IsNil)
}
