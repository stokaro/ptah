// Package checkpointtag says which words name an Atlas checkpoint.
//
// The tag stands after the key of the directive, as in
// `-- atlas:checkpoint v1.0`. The reader of a migration takes a line for the
// directive only when what follows the key is a tag, and the writer of a
// checkpoint has to refuse every other word: a file it wrote with one would read
// back as an ordinary migration. Both ask this package, so the two cannot come
// to accept different words.
package checkpointtag

import "regexp"

// pattern is one word that ends in a letter or a digit, which the last word of a
// sentence with its period does not.
var pattern = regexp.MustCompile(`^[0-9A-Za-z](?:[0-9A-Za-z._+/-]*[0-9A-Za-z])?$`)

// Valid reports whether word is a checkpoint tag.
func Valid(word string) bool { return pattern.MatchString(word) }
