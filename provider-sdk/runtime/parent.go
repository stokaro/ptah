package runtime

import (
	"fmt"
	"math"
	"os"
	"strconv"

	"ptah.run/provider-sdk/internal/bootstrap"
)

func parentPID() (int, error) {
	return checkedParentPID(os.Getenv(bootstrap.ParentEnvironment), os.Getpid(), os.Getppid())
}

// A container may run its host as PID 1. Match the actual parent, including
// that case, before installing the platform-specific exit watcher.
func checkedParentPID(raw string, self, parent int) (int, error) {
	pid, err := strconv.Atoi(raw)
	if err != nil || pid <= 0 || uint64(pid) > math.MaxUint32 || pid == self || pid != parent {
		return 0, fmt.Errorf("provider must be started by an authorized host")
	}
	return pid, nil
}
