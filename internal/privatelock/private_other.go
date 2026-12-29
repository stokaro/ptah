//go:build !unix

package privatelock

import "io/fs"

// These systems control access through the user cache directory's ACL.
func private(_ fs.FileInfo) bool { return true }
