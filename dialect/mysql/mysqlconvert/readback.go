package mysqlconvert

import (
	"ptah.run/catalog"
	"ptah.run/core/schemaprojection"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlindex"
)

// ReadBack answers what a MySQL or MariaDB read reports for a declared index.
// A read reports INDEX_TYPE as the index's method, and the comparison reads
// the index's kind and method from it through internal/mysqlindex; a unique
// index can carry options and key parts a UNIQUE constraint cannot.
type ReadBack struct{}

var _ schemaprojection.ReadBack = ReadBack{}

// ColumnType reports the declared type: the family stores it as written.
func (ReadBack) ColumnType(string) (string, bool) { return "", false }

// IndexMethod returns the index's kind, such as FULLTEXT or SPATIAL, and for
// a plain index the method it asked for, HASH, or "" for the engine default.
func (ReadBack) IndexMethod(indexType string) (string, bool) {
	if kind := mysqlindex.KindOf(indexType); kind != mysqlindex.Plain {
		return string(kind), true
	}
	return mysqlindex.Method(indexType), true
}

// UniqueIndexDetail reports index-only options or key parts on a UNIQUE key.
// The reader observes block size on indices with hints and on tables that
// retain hints.
func (ReadBack) UniqueIndexDetail(index catalog.Index) bool {
	_, observed, _ := mysqlschema.IndexBlockSize(index.Facets)
	return observed || index.Comment != "" || mysqlindex.Method(index.Method) != "" || mysqlindex.HasKeyPartOptions(index)
}
