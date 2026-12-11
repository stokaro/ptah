//go:build darwin

package processcapture

import "time"

// exitingGroupRetry is how long a group kill that answers EPERM is retried.
//
// macOS answers EPERM to kill(-pgid) while the group's last member is still
// being torn down, and ESRCH once it is gone. Measured under 40 parallel runs,
// the EPERM cleared within 36 ms in every case; the bound leaves room for a
// loaded machine.
const exitingGroupRetry = time.Second
