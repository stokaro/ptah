// Package mysqlpartition reads and writes the PARTITION BY clause of a MySQL
// or MariaDB table as the owner's [mysqlschema.Partitioning] model, words the
// refusal of a form the model does not hold, and gives the comparison form
// two partitionings are compared in.
//
// [Parse] reads the clause for every source that spells it: the SQL frontend's
// claim of a CREATE TABLE option, and the partition_by platform property of a
// Go or YAML model. [Clause] writes it for CREATE TABLE, ALTER TABLE ...
// PARTITION BY and the property an encoder writes back. [Comparable] is what
// a comparison reads: the server stores an expression and a bound in its own
// spelling, so both sides are compared without letter case, backticks and
// white space outside quoted literals.
//
// The model holds RANGE, LIST, [LINEAR] HASH and [LINEAR] KEY, the COLUMNS
// forms of RANGE and LIST, and partition definitions with their bounds.
// Subpartitions, MariaDB's SYSTEM_TIME partitioning and DEFAULT partition, KEY
// ALGORITHM and the options of a partition are refused by name with
// [Refusal]. [FromCreateTable] reads a table's SHOW CREATE TABLE through the
// same parser, so a read refuses the same forms.
package mysqlpartition

// Option is the table option a PARTITION BY clause is held under once it is
// read as an option, in a SQL document that names no target.
const Option = "PARTITION_BY"

// Property is the platform property of the MySQL owner that states a table's
// partitioning: the clause without its opening PARTITION BY.
const Property = "partition_by"

// NotModeled ends the refusal of a form the model does not hold.
const NotModeled = "Ptah does not model this form of MySQL or MariaDB partitioning"

// Refusal is the error for the partitioning form subject names, such as
// "SUBPARTITION BY". It wraps [ptah.run/core/ptaherr.ErrUnsupportedFeature], and
// [RefusedForm] returns subject from it.
func Refusal(subject string) error {
	return &refusalError{subject: subject}
}

// Error is a refusal of the clause at a byte offset of the text [Parse] read.
type Error struct {
	// Offset is where the refusal stands in the text, counted from 0.
	Offset int
	// Err is the refusal.
	Err error
}

// Error returns the refusal's text.
func (e *Error) Error() string { return e.Err.Error() }

// Unwrap returns the refusal.
func (e *Error) Unwrap() error { return e.Err }
