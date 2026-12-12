// Package tablelookup resolves structural table references without depending
// on a migration planner.
package tablelookup

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// Declared returns the position in tables of the table reference names: the
// one of that name, in the schema a qualified reference names. It returns -1
// where no table matches, since a reference may name a table the document
// leaves to the database. A reference that is not a table reference is
// refused, and so is one that more than one table matches, naming their
// schemas.
func Declared(tables []schemamodel.Table, reference string) (int, error) {
	ref, ok := tableref.Parse(reference)
	if !ok {
		return -1, fmt.Errorf("%w: %q is not a table reference", ptaherr.ErrInvalidAttributeValue, reference)
	}
	var matches []int
	for i, declared := range tables {
		if declared.Name == ref.Name && (!ref.Qualified || declared.Schema == ref.Schema) {
			matches = append(matches, i)
		}
	}
	switch len(matches) {
	case 0:
		return -1, nil
	case 1:
		return matches[0], nil
	}
	schemas := make([]string, 0, len(matches))
	for _, i := range matches {
		schemas = append(schemas, strconv.Quote(cmp.Or(tables[i].Schema, "(default)")))
	}
	return -1, fmt.Errorf("%w: table %q is declared in schemas %s; name the schema",
		ptaherr.ErrInvalidAttributeValue, reference, strings.Join(schemas, " and "))
}

// ResolveReference returns the canonical identity of a referenced table when
// the reference can be resolved without guessing.
//
// defaultSchema is the schema the dialect places a table declared without one
// in, and empty for a dialect with none. A table declared without a schema
// and a reference that names defaultSchema are one table: SQL Server creates
// u in dbo, so REFERENCES dbo.u finds it. A table declared in defaultSchema
// under that name is preferred, and a reference written without a schema from
// a table declared without one looks in defaultSchema first too.
func ResolveReference(tables []schemamodel.Table, current schemamodel.Table, reference, defaultSchema string) string {
	ref, ok := tableref.Parse(reference)
	if !ok {
		return reference
	}
	if ref.Qualified {
		if resolved, found := declaredInDefaultSchema(tables, ref, defaultSchema); found {
			return resolved
		}
		return schemamodel.QualifyTableName(ref.Schema, ref.Name)
	}

	for _, table := range tables {
		if sameSchema(table.Schema, current.Schema, defaultSchema) && table.Name == ref.Name {
			return table.QualifiedName()
		}
	}

	match := ""
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		if match != "" {
			return reference
		}
		match = table.QualifiedName()
	}
	if match != "" {
		return match
	}
	return reference
}

// declaredInDefaultSchema finds the table a reference qualified with
// defaultSchema names: the one declared in that schema, or else the one
// declared without a schema, which the dialect places there. found is false
// for a reference to another schema and when neither is declared.
func declaredInDefaultSchema(tables []schemamodel.Table, ref tableref.Ref, defaultSchema string) (string, bool) {
	if defaultSchema == "" || ref.Schema != defaultSchema {
		return "", false
	}
	unqualified := ""
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		switch table.Schema {
		case defaultSchema:
			return table.QualifiedName(), true
		case "":
			unqualified = table.QualifiedName()
		}
	}
	return unqualified, unqualified != ""
}

// sameSchema reports whether two declared schemas name one schema, reading
// an empty one as defaultSchema.
func sameSchema(a, b, defaultSchema string) bool {
	if a == b {
		return true
	}
	return defaultSchema != "" && (a == "" && b == defaultSchema || b == "" && a == defaultSchema)
}
