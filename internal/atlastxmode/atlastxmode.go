// Package atlastxmode writes and recognizes the header with which an import marks an
// Atlas migration that runs outside a transaction.
//
// The importer and the migrator share it. The importer adds the header to a file
// whose source says that in another way, such as `-- +goose NO TRANSACTION`. The
// migrator takes it off again when it compares a file with the revision row of the
// source directory, which was recorded without it.
package atlastxmode

import "strings"

// None is the directive that makes an Atlas migration run outside a transaction.
const None = "-- atlas:txmode none"

// header is the directive as a file header: Atlas reads a file directive only from
// a comment block that a blank line ends.
const header = None + "\n\n"

// WithNone returns sql under a header that makes it run outside a transaction.
func WithNone(sql []byte) []byte {
	return append([]byte(header), sql...)
}

// CutNone returns sql without the header [WithNone] writes, and whether it had one.
func CutNone(sql string) (string, bool) {
	return strings.CutPrefix(sql, header)
}
