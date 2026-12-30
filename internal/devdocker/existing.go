package devdocker

import "sync"

// BeginStartingPoint marks the prepared URL only while its realm lock is
// held. A direct connection to the same database still has to prove it empty.
func BeginStartingPoint(reference string) func() {
	recordStartingPoint(reference)
	return sync.OnceFunc(func() { forgetStartingPoint(reference) })
}
