package atlas

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"ptah.run/internal/fsdurable"
)

// writeAtlasOutputFile publishes a rendered document at path atomically.
//
// The document is staged in the destination directory and then renamed over the
// destination, so a concurrent reader sees either the previous file or the
// complete new one. A schema inspection redirected into a file is routinely read
// back by the next pipeline step (`schema apply --to file://…`), and a truncated
// read there is a schema with objects missing, which is exactly the failure a
// half-written file would produce.
func writeAtlasOutputFile(path string, document []byte) error {
	return publishAtlasDocument(path, document, "output", atlasSchemaPlanExplicitOutput)
}

func publishAtlasDocument(path string, document []byte, kind string, outputMode atlasSchemaPlanOutputMode) error {
	replace := outputMode == atlasSchemaPlanExplicitOutput
	mode := os.FileMode(0o644)
	if replace {
		info, err := os.Stat(path)
		switch {
		case err == nil && !info.Mode().IsRegular():
			return fmt.Errorf("publish %s file: destination must be a regular file", kind)
		case err == nil:
			mode = info.Mode().Perm()
		case !errors.Is(err, os.ErrNotExist):
			return fmt.Errorf("check %s file: %w", kind, err)
		}
	}
	dir := filepath.Dir(path)
	staged, err := os.CreateTemp(dir, ".ptah-"+kind+"-*.tmp")
	if err != nil {
		return fmt.Errorf("stage %s file: %w", kind, err)
	}
	stagedPath := staged.Name()
	if err := prepareAtlasOutputFile(staged, stagedPath, document, mode); err != nil {
		return err
	}
	if replace {
		err = fsdurable.ReplaceFile(stagedPath, path)
	} else {
		err = fsdurable.MoveFileNoReplace(stagedPath, path)
	}
	if err != nil {
		return errors.Join(fmt.Errorf("publish %s file: %w", kind, err), removeAtlasOutputStage(stagedPath))
	}
	if err := fsdurable.SyncDir(dir); err != nil {
		return fmt.Errorf("sync published output file directory: %w", err)
	}
	return nil
}

func prepareAtlasOutputFile(staged *os.File, path string, document []byte, mode os.FileMode) error {
	if _, err := staged.Write(document); err != nil {
		return errors.Join(err, staged.Close(), removeAtlasOutputStage(path))
	}
	if err := staged.Chmod(mode); err != nil {
		return errors.Join(err, staged.Close(), removeAtlasOutputStage(path))
	}
	if err := staged.Sync(); err != nil {
		return errors.Join(err, staged.Close(), removeAtlasOutputStage(path))
	}
	if err := staged.Close(); err != nil {
		return errors.Join(err, removeAtlasOutputStage(path))
	}
	return nil
}

func removeAtlasOutputStage(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
