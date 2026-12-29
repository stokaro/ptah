package atlas_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
)

func TestAtlasSourceLists(t *testing.T) {
	type source struct{ group, verb, flag string }
	common := []source{
		{"schema", "apply", "to"}, {"schema", "apply", "file"},
		{"schema", "diff", "from"}, {"schema", "diff", "to"}, {"migrate", "diff", "to"},
	}
	// The strict policy omits the plan command.
	for _, profile := range []struct {
		policy  atlascompatpolicy.Policy
		sources []source
	}{
		{atlascompatpolicy.Full(), append(common, source{"schema", "plan", "from"}, source{"schema", "plan", "to"})},
		{atlascompatpolicy.StrictCE(), common},
	} {
		for _, row := range profile.sources {
			t.Run(row.group+" "+row.verb+" "+row.flag, func(t *testing.T) {
				c := qt.New(t)
				root := atlas.NewCompatCommandWithPolicy("atlas", profile.policy)
				cmd, _, err := root.Find([]string{row.group, row.verb})
				c.Assert(err, qt.IsNil)
				flags := cmd.Flags()
				c.Assert(flags.Parse([]string{"--" + row.flag, `file://a.sql,"file://b,c.sql"`, "--" + row.flag, "file://d.sql"}), qt.IsNil)
				list, err := flags.GetStringSlice(row.flag)
				c.Assert(err, qt.IsNil)
				c.Assert(list, qt.DeepEquals, []string{"file://a.sql", "file://b,c.sql", "file://d.sql"})
				c.Assert(flags.Parse([]string{"--" + row.flag, `"missing-end-quote`}), qt.IsNotNil)
			})
		}
	}
}
