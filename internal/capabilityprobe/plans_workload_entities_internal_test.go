package capabilityprobe

// White-box testing required: clickHouseWorkloadEntities and
// createAndDropWorkload are unexported, and what an experiment decides is
// observable only through runPlan against a session. Only a ClickHouse server
// from 24.11 accepts CREATE WORKLOAD, so the accepted branches are driven
// through createAndDropWorkload with a scripted exec, and the refused one
// through the experiment on the linked SQLite engine, which refuses the
// statement as 24.10 does.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
)

// scriptedExec answers each statement with the acceptance accepted holds for
// it, and records the statements it was handed.
func scriptedExec(accepted map[string]bool, sent *[]string) func(string) Attempt {
	return func(statement string) Attempt {
		*sent = append(*sent, statement)
		return Attempt{Statement: statement, Accepted: accepted[statement]}
	}
}

func TestCreateAndDropWorkload_HappyPath(t *testing.T) {
	c := qt.New(t)
	var sent []string

	does, ran, leftover := createAndDropWorkload("p_wl", scriptedExec(map[string]bool{
		"CREATE WORKLOAD p_wl": true,
		"DROP WORKLOAD p_wl":   true,
	}, &sent))

	c.Assert(does, qt.IsTrue)
	c.Assert(ran, qt.DeepEquals, []Attempt{
		{Statement: "CREATE WORKLOAD p_wl", Accepted: true},
		{Statement: "DROP WORKLOAD p_wl", Accepted: true},
	})
	c.Assert(leftover, qt.Equals, "")
	c.Assert(sent, qt.DeepEquals, []string{"CREATE WORKLOAD p_wl", "DROP WORKLOAD p_wl"})
}

func TestCreateAndDropWorkload_FailurePath(t *testing.T) {
	t.Run("a refused create asks nothing more", func(t *testing.T) {
		c := qt.New(t)
		var sent []string

		does, ran, leftover := createAndDropWorkload("p_wl", scriptedExec(map[string]bool{}, &sent))

		c.Assert(does, qt.IsFalse)
		c.Assert(ran, qt.DeepEquals, []Attempt{{Statement: "CREATE WORKLOAD p_wl"}})
		c.Assert(leftover, qt.Equals, "")
		c.Assert(sent, qt.DeepEquals, []string{"CREATE WORKLOAD p_wl"})
	})

	t.Run("a refused drop leaves the workload to the teardown", func(t *testing.T) {
		c := qt.New(t)
		var sent []string

		does, ran, leftover := createAndDropWorkload("p_wl", scriptedExec(map[string]bool{
			"CREATE WORKLOAD p_wl": true,
		}, &sent))

		c.Assert(does, qt.IsFalse)
		c.Assert(ran, qt.DeepEquals, []Attempt{
			{Statement: "CREATE WORKLOAD p_wl", Accepted: true},
			{Statement: "DROP WORKLOAD p_wl"},
		})
		c.Assert(leftover, qt.Equals, "DROP WORKLOAD IF EXISTS p_wl")
	})
}

// TestClickHouseWorkloadEntities_DecidesFalseWhereTheCreateIsRefused runs the
// experiment on a session whose server refuses CREATE WORKLOAD: the key is
// decided false, from the one attempt, and the teardown is handed nothing.
func TestClickHouseWorkloadEntities_DecidesFalseWhereTheCreateIsRefused(t *testing.T) {
	c := qt.New(t)
	s := sqliteSession(c)
	s.namespace = "p"

	observations, attempts := runPlan(context.Background(), s,
		plan{experiments: []experiment{clickHouseWorkloadEntities()}})

	c.Assert(observations[capability.WorkloadEntities], qt.Equals, observation{does: false})
	c.Assert(attempts[capability.WorkloadEntities], qt.HasLen, 1)
	c.Assert(attempts[capability.WorkloadEntities][0].Statement, qt.Equals, "CREATE WORKLOAD p_wl")
	c.Assert(attempts[capability.WorkloadEntities][0].Accepted, qt.IsFalse)
	c.Assert(s.serverObjects, qt.HasLen, 0)
}
