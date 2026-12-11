//go:build aix || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package processcapture

import "time"

// exitingGroupRetry is how long a group kill that answers EPERM is retried.
//
// It is zero here: EPERM from kill(-pgid) names a live member this process may
// not signal, and waiting does not change that.
const exitingGroupRetry time.Duration = 0
