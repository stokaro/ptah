// Package serverobjects answers which objects a database server creates in
// every database it makes, by dialect and name.
//
// Such an object belongs to the server. A declaration rarely names it, and
// reading its absence from the declaration as a request to drop it plans a
// statement the server refuses, or one that removes something the server's own
// objects are built on. The package is a leaf so that the comparison and the
// writers that clean a database can ask the same question without a
// connection.
package serverobjects

import (
	"slices"

	"ptah.run/core/platform"
)

// Extensions returns the extensions the server a dialect names installs in
// every database it creates, as its descriptor's Conversion.ServerExtensions
// lists them, sorted by name, in a slice the caller owns. A dialect with no
// such extensions returns none.
//
// It is the one answer. The comparison reads it so that it never plans their
// removal, and the realm cleanup reads it so that it never attempts one.
//
// PostgreSQL's plpgsql is not among them: a PostgreSQL user may drop it, and
// the comparison leaves it alone through the default ignore list, which a
// caller can clear.
func Extensions(dialect string) []string {
	described, _ := platform.Lookup(dialect)
	return slices.Sorted(slices.Values(described.Conversion.ServerExtensions))
}

// IsExtension reports whether name is one of [Extensions] for the dialect. The
// name is compared exactly, as the catalog reports it.
func IsExtension(dialect, name string) bool {
	return slices.Contains(Extensions(dialect), name)
}
