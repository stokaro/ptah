//go:build !windows

package preflight_test

import "os"

// ownerOnly is the widest mode a backup may have.
const ownerOnly os.FileMode = 0o600
