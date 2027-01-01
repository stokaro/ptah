package conformance

import (
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errEnded reports a call that got no answer because the provider's process
// ended. gRPC gives such a call the status Unavailable. The error carries no
// status, because no provider sent one, so no check takes it for a refusal
// the provider meant.
var errEnded = errors.New("the provider's process ended during the call")

// errAlreadyEnded reports a call on a link whose process an earlier call
// ended, so a report names the call that ended it once.
var errAlreadyEnded = errors.New("the provider's process had already ended before the call")

const (
	// exitWait bounds how long a call that failed with Unavailable waits for
	// the process to be seen to end. The connection breaks first. A provider
	// that answers Unavailable itself costs the wait once for each answer.
	exitWait = 2 * time.Second
	exitPoll = 20 * time.Millisecond
)

// ended reports whether the process of the link is gone.
func (l *link) ended() bool { return l.exited != nil && l.exited() }

// failure is err as the suite reads it: err itself when the provider
// answered, and errEnded when its process ended instead.
func (l *link) failure(err error) error {
	if l.exited == nil || status.Code(err) != codes.Unavailable {
		return err
	}
	for deadline := time.Now().Add(exitWait); time.Now().Before(deadline); time.Sleep(exitPoll) {
		if l.exited() {
			return errEnded
		}
	}
	return err
}

// unanswered reports a call that says nothing about what the provider
// refuses: the provider did not start for it, or its process ended.
func unanswered(err error) bool {
	return errors.Is(err, errNotStarted) || errors.Is(err, errEnded) || errors.Is(err, errAlreadyEnded)
}
