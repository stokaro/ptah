// Package loaderlimit validates the duration configured for a schema program.
package loaderlimit

import (
	"fmt"
	"time"
)

// Parse requires an explicit positive duration. An absent setting selects
// the default, so a typo cannot turn off a deadline.
func Parse(setting, value string) (time.Duration, error) {
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration such as 2m, got %q", setting, value)
	}
	return timeout, nil
}
