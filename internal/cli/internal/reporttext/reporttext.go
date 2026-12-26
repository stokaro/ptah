// Package reporttext takes a command's secrets out of the free text of a
// report before the command prints it, on standard output as well as in a JSON
// document.
//
// An error line on standard error passes through [dburldisplay] at the command
// boundary. A report is a struct the command encodes, and its error texts and
// the statement a run stopped at come from the database or from a migration
// file, so they can repeat the password of the address the command opened. This
// package applies the rule of the error line to those fields.
//
// The other fields keep their values. A version, a dialect or the name of an
// object is no free text, and a password such as "postgres" would take the
// name out of a report about it. Each function returns a copy and leaves its
// argument as it was.
package reporttext

import (
	"context"
	"slices"

	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/migrator"
)

// Status is status with the recorded error and statement of a dirty revision,
// and the recorded error of each repeatable migration, redacted.
func Status(ctx context.Context, status *migrator.MigrationStatus) *migrator.MigrationStatus {
	if status == nil {
		return nil
	}
	shown := *status
	if status.DirtyRevision != nil {
		dirty := *status.DirtyRevision
		dirty.Error = dburldisplay.RedactRecordedText(ctx, dirty.Error)
		dirty.ErrorStatement = dburldisplay.RedactRecordedText(ctx, dirty.ErrorStatement)
		shown.DirtyRevision = &dirty
	}
	shown.Repeatables = slices.Clone(status.Repeatables)
	for idx := range shown.Repeatables {
		shown.Repeatables[idx].Error = dburldisplay.RedactRecordedText(ctx, shown.Repeatables[idx].Error)
	}
	return &shown
}

// DriftCheck is check with the message of a check that could not decide
// redacted: it quotes the error that stopped the check.
func DriftCheck(ctx context.Context, check *migrator.DriftCheck) *migrator.DriftCheck {
	if check == nil {
		return nil
	}
	shown := *check
	shown.Message = dburldisplay.RedactRecordedText(ctx, check.Message)
	return &shown
}
