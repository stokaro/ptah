package atlas

import (
	"ptah.run/internal/cli/internal/testprofile"
	"ptah.run/internal/envbool"
)

// atlasTestProfile enables the native profiler on the compatibility test verbs.
// The Atlas CE test surface does not offer migration or schema profiling.
var atlasTestProfile = envbool.New("PTAH_ATLAS_TEST_PROFILE", false, envbool.Gated)

func atlasTestProfileArgs(group, verb string) ([]string, error) {
	if verb != "test" || (group != "migrate" && group != "schema") {
		return nil, nil
	}
	enabled, err := atlasTestProfile.Resolve()
	if err != nil || !enabled {
		return nil, err
	}
	return []string{"--" + testprofile.ProfileFlag}, nil
}
