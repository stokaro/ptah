package atlasschema

// White-box testing required: the row digest has no public entry point and
// the SQLite fixture does not scan timestamptz in the process location.
import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

func TestFingerprintRowReads_InstantKeysAndValues(t *testing.T) {
	c := qt.New(t)
	instant := time.Date(2026, 7, 2, 10, 0, 0, 0, time.UTC)
	digest := func(key, value time.Time) string {
		c.Helper()
		got, err := fingerprintRowReads([]planRowRead{{
			PlanRowSet: PlanRowSet{Table: "events", Keys: []string{"id"}},
			Rows:       []map[string]any{{"id": key, "at": value}},
		}})
		c.Assert(err, qt.IsNil)
		return got
	}
	local := instant.In(time.FixedZone("CEST", 2*60*60))
	c.Assert(digest(local, local), qt.Equals, digest(instant, instant))
	c.Assert(digest(local, local.Add(time.Second)), qt.Not(qt.Equals), digest(instant, instant))
}
