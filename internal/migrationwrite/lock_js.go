//go:build js

package migrationwrite

import "os"

// See internal/devlock/lock_js.go: one wasm instance is the only holder its
// filesystem can have, so the migration directory needs no exclusion.
func tryLockFile(*os.File) (bool, error) { return true, nil }

func unlockFile(*os.File) error { return nil }

// The lock file is removed on release; see (*DirectoryLock).release for the order.
func removeLockFileBeforeUnlock(path string) { _ = os.Remove(path) }

func removeLockFileAfterClose(string) {}

func lockFileInUse(error) bool { return false }

func lockFileClosing(error) bool { return false }
