package devlock

import (
	"slices"
	"sync"

	"ptah.run/dbschema"
)

// memoryRealms are the in-memory dev databases a replay of this process holds.
//
// No other process reaches such a database, so it takes no lock outside this
// one. Inside the process a shared-cache database is reached by its name from
// every connection, and two replays of one have to take turns.
var memoryRealms heldMemory

// heldMemory is a set of connections, each holding its in-memory database.
type heldMemory struct {
	mu   sync.Mutex
	held []*dbschema.DatabaseConnection
}

// tryHold adds conn, and returns [errLocked] when a connection in the set
// reaches the same database.
func (h *heldMemory) tryHold(conn *dbschema.DatabaseConnection) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, other := range h.held {
		same := conn.SharesPool(other)
		if !same {
			var err error
			if same, err = sameMemoryDatabase(conn, other); err != nil {
				return err
			}
		}
		if same {
			return errLocked
		}
	}
	h.held = append(h.held, conn)
	return nil
}

func (h *heldMemory) release(conn *dbschema.DatabaseConnection) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.held = slices.DeleteFunc(h.held, func(other *dbschema.DatabaseConnection) bool { return other == conn })
}
