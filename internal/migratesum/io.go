package migratesum

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"ptah.run/internal/fsdurable"
	"ptah.run/migration/migrationfile"
)

// Write computes the sum of the migrations directory at dir and writes it to
// dir/ptah.sum, returning the computed sum. The ptah.sum file is excluded from
// its own hash because it is not a migration file.
func Write(dir string) (*SumFile, error) {
	return WriteWithFormat(dir, migrationfile.DirFormatAuto)
}

// WriteWithFormat computes the sum of the migrations directory at dir using
// format and writes it to the format's integrity file.
func WriteWithFormat(dir string, format migrationfile.DirFormat) (*SumFile, error) {
	sum, err := ComputeWithFormat(os.DirFS(dir), format)
	if err != nil {
		return nil, err
	}
	name, err := FileNameForFormat(format)
	if err != nil {
		return nil, err
	}
	if err := WriteNamed(dir, name, sum); err != nil {
		return nil, err
	}
	return sum, nil
}

// WritePrecomputedWithFormat writes sum to the integrity file selected by
// format without reading the live migration directory again.
func WritePrecomputedWithFormat(
	dir string,
	format migrationfile.DirFormat,
	sum *SumFile,
) error {
	if sum == nil {
		return errors.New("migration checksum must not be nil")
	}
	name, err := FileNameForFormat(format)
	if err != nil {
		return err
	}
	return WriteNamed(dir, name, sum)
}

// WriteNamed replaces the integrity file called name in dir with sum. The file
// is replaced as a whole, so a failed write leaves the one that was there. An
// error [IsCommitUncertain] matches follows a completed replacement.
func WriteNamed(dir, name string, sum *SumFile) error {
	if err := writeAtomicSumFile(filepath.Join(dir, name), sum.Bytes()); err != nil {
		return fmt.Errorf("failed to write %s: %w", name, err)
	}
	return nil
}

// CommitUncertainError reports that the checksum file was atomically replaced
// but syncing the containing directory failed. The visible checksum may be the
// old or new commit marker after a crash, so callers must retain recovery state.
type CommitUncertainError struct {
	Err error
}

func (e *CommitUncertainError) Error() string {
	return e.Err.Error()
}

func (e *CommitUncertainError) Unwrap() error {
	return e.Err
}

// IsCommitUncertain reports whether err means the checksum rename succeeded
// but its directory durability could not be confirmed.
func IsCommitUncertain(err error) bool {
	var target *CommitUncertainError
	return errors.As(err, &target)
}

func writeAtomicSumFile(path string, contents []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tempPath := file.Name()

	// The sum file is committed alongside migrations and checked in, so it
	// uses the same 0644 permissions as generated migration files.
	if err := file.Chmod(0644); err != nil {
		return errors.Join(err, file.Close(), removeFile(tempPath))
	}
	if _, err := file.Write(contents); err != nil {
		return errors.Join(err, file.Close(), removeFile(tempPath))
	}
	if err := file.Sync(); err != nil {
		return errors.Join(err, file.Close(), removeFile(tempPath))
	}
	if err := file.Close(); err != nil {
		return errors.Join(err, removeFile(tempPath))
	}
	if err := fsdurable.ReplaceFile(tempPath, path); err != nil {
		return errors.Join(err, removeFile(tempPath))
	}
	if err := fsdurable.SyncDir(filepath.Dir(path)); err != nil {
		return &CommitUncertainError{Err: err}
	}
	return nil
}

func removeFile(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// VerifyDir verifies the migrations directory at dir against its ptah.sum.
func VerifyDir(dir string) (*Result, error) {
	return VerifyDirWithFormat(dir, migrationfile.DirFormatAuto)
}

// VerifyDirWithFormat verifies the migrations directory at dir against the
// selected format's integrity file.
func VerifyDirWithFormat(dir string, format migrationfile.DirFormat) (*Result, error) {
	return VerifyWithFormat(os.DirFS(dir), format)
}
