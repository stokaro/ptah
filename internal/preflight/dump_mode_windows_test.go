//go:build windows

package preflight_test

import "os"

// ownerOnly is every bit on Windows, where a file's mode reports its read-only
// attribute alone and who can read the file is a matter of its directory's ACL.
const ownerOnly os.FileMode = 0o777
