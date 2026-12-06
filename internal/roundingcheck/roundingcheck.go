// Package roundingcheck writes what a generated migration file carries before
// a column type change that rounds or cuts the values it converts: a decimal
// given a lower scale or put under an integer, a temporal column given a lower
// fractional-second precision, a number put under a floating-point type that
// keeps fewer significant digits, a floating-point number put under a decimal or
// an integer, a timestamp put under a date, or an array of any of these, which
// most servers convert without an error.
//
// The rows that matter are the ones the database holds when the file runs,
// which may be a different database at a later time than the one the file was
// generated against. So each such column gets a `-- +ptah check` of kind
// [migrator.CheckKindRoundedValues], whose assertion is the condition
// [roundingscan.Refuse] counts ([roundingscan.Assertion]). The migrator
// evaluates it before the body, on the database the file runs on, and refuses
// the migration while a row would change. A file generated with the rounding
// allowed carries a note instead, saying that no check reads the rows.
// Time-zone removal uses [migrator.CheckKindTimeZoneLoss] and refuses every
// non-NULL value, even when no fractional digit is lost.
package roundingcheck

import (
	"fmt"
	"strings"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
	"ptah.run/migration/migrator"
)

// Checked is the text a migration file for dialect carries before its
// statements for changes: for each change, a comment naming the column, both
// types and what the change takes from a value ([roundingscan.WordingOf]), and
// a check of kind [migrator.CheckKindRoundedValues] or
// [migrator.CheckKindTimeZoneLoss] named after the column. It holds while no
// row would lose digits, its time of day or zone information. Each line ends
// with a line break. No change writes nothing. It refuses a
// change [roundingscan.Assertion] refuses.
func Checked(dialect string, changes []roundingscan.Change) (string, error) {
	var block strings.Builder
	for _, change := range changes {
		if err := writeCheck(&block, dialect, change); err != nil {
			return "", err
		}
	}
	return block.String(), nil
}

// Rollback is the text a down file for dialect carries before its statements
// for changes: the comment and the check [Checked] writes for each change whose
// values this build can read on dialect ([roundingscan.Check]), and for any
// other change a comment saying that no check reads the rows. It never refuses
// a change. A down file returns a column to the type it held before the up file
// ran, so a rollback this build cannot guard must not stop the up file from
// being written: a widening on an engine whose values the build cannot read,
// which a provider's engine is, would otherwise need --allow-value-rounding
// although the up file changes no value. The comment names what the rollback
// takes from a value, so the file says what running it risks.
func Rollback(dialect string, changes []roundingscan.Change) (string, error) {
	var block strings.Builder
	for _, change := range changes {
		if roundingscan.Check(dialect, change) != nil {
			words := roundingscan.WordingOf(dialect, change)
			writeLine(&block, fmt.Sprintf("%s goes from %s to %s, which %s; this build cannot read the values of "+
				"such a change on %s, so no check reads the rows and the server %s",
				column(change), change.HeldType, change.DeclaredType, words.Loss, dialect, words.Result))
			continue
		}
		if err := writeCheck(&block, dialect, change); err != nil {
			return "", err
		}
	}
	return block.String(), nil
}

// writeCheck writes to block the comment and the check [Checked] writes for
// change, and refuses a change [roundingscan.Assertion] refuses.
func writeCheck(block *strings.Builder, dialect string, change roundingscan.Change) error {
	assertion, err := roundingscan.Assertion(dialect, change)
	if err != nil {
		return err
	}
	words := roundingscan.WordingOf(dialect, change)
	kind := migrator.CheckKindRoundedValues
	if words.Zone {
		kind = migrator.CheckKindTimeZoneLoss
	}
	directive, err := migrator.Check{
		Kind:   kind,
		Name:   Name(change),
		Assert: assertion,
	}.Directive()
	if err != nil {
		return fmt.Errorf("write the check of %s: %w", column(change), err)
	}
	writeLine(block, fmt.Sprintf("%s goes from %s to %s, which %s; the check refuses the migration while %s",
		column(change), change.HeldType, change.DeclaredType, words.Loss, words.Refused))
	block.WriteString(directive)
	block.WriteByte('\n')
	return nil
}

// Allowed is the text a migration file for dialect carries before its
// statements for changes the plan was asked to make without reading the rows:
// for each change, the comment [Checked] writes for it with a note that no
// check reads the rows in place of the check. No change writes nothing.
func Allowed(dialect string, changes []roundingscan.Change) string {
	var block strings.Builder
	for _, change := range changes {
		words := roundingscan.WordingOf(dialect, change)
		if words.Zone {
			writeLine(&block, fmt.Sprintf("%s goes from %s to %s, which removes a time zone or offset; "+
				"the information loss was allowed when this file was generated, so no check reads the rows",
				column(change), change.HeldType, change.DeclaredType))
			continue
		}
		writeLine(&block, fmt.Sprintf("%s goes from %s to %s, which %s; "+
			"the rounding was allowed when this file was generated, so no check reads the rows and the server %s",
			column(change), change.HeldType, change.DeclaredType, words.Loss, words.Result))
	}
	return block.String()
}

// Name is the name of the check of change: the column, qualified by its
// table, as [tableref.Column] writes it. A refusal names the check by it.
func Name(change roundingscan.Change) string {
	ref, parsed := tableref.Parse(change.Table)
	if !parsed {
		return tableref.Column("", change.Table, change.Column)
	}
	return tableref.Column(ref.Schema, ref.Name, change.Column)
}

// writeLine writes text as one comment line, with any directive marker in it
// neutralized, so a name cannot make the comment an instruction.
func writeLine(block *strings.Builder, text string) {
	block.WriteString(sqlutil.LineComment(text))
	block.WriteByte('\n')
}

// column names the column of change in a comment: `column "price" of table
// "orders"`.
func column(change roundingscan.Change) string {
	return fmt.Sprintf("column %q of %s", change.Column, tableref.Phrase(change.Table))
}
