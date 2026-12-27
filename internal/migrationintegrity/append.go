package migrationintegrity

import (
	"fmt"
	"io"
	"io/fs"

	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/migration/migrationfile"
)

// AuthorizeAppend captures the directory before a writer adds a migration.
// A recovery override authorizes only this snapshot, never a later edit.
func AuthorizeAppend(dir string, format migrationfile.DirFormat, policy Policy, notice io.Writer) (fs.FS, error) {
	snapshot, err := migrationsnapshot.CaptureDirectory(dir)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory: %w", err)
	}
	if _, err := VerifyForAppend(snapshot, format, policy, notice); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// VerifyForAppend checks a bound directory and reports whether it carries a
// checksum. Its warning describes publication, which executes no SQL.
func VerifyForAppend(snapshot fs.FS, format migrationfile.DirFormat, policy Policy, notice io.Writer) (bool, error) {
	result, hashed, err := migratesum.VerifyHashed(snapshot, format)
	if err != nil {
		return false, fmt.Errorf("migration sum verification failed: %w", err)
	}
	if hashed && !result.OK() {
		if !policy.allowUnverified {
			return false, fmt.Errorf("migration sum verification failed:\n%s", result.Describe())
		}
		if _, err := fmt.Fprintf(notice, "warning: %s is set, rewriting %s over unverified changes:\n%s\n", AllowUnverifiedEnvVar, result.SumFileName, result.Describe()); err != nil {
			return false, fmt.Errorf("report checksum override: %w", err)
		}
	}
	return hashed, nil
}
