package datadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/datadiff"
)

// TestCompute_ADesiredKeyDeclaredTwice_FailurePath refuses two desired rows of
// one key. Only one of them can be written, and keeping the later one would
// drop the values of the other in silence.
func TestCompute_ADesiredKeyDeclaredTwice_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		keys    []string
		desired []datadiff.Row
		wantErr string
	}{
		{
			name:    "one column",
			keys:    []string{"code"},
			desired: []datadiff.Row{{"code": "a", "name": "A"}, {"code": "b"}, {"code": "a", "name": "other"}},
			wantErr: `datadiff: two desired rows declare the key code=a`,
		},
		{
			name:    "the same row twice",
			keys:    []string{"code"},
			desired: []datadiff.Row{{"code": "a"}, {"code": "a"}},
			wantErr: `datadiff: two desired rows declare the key code=a`,
		},
		{
			name:    "a composite key",
			keys:    []string{"tenant", "code"},
			desired: []datadiff.Row{{"tenant": 1, "code": "a"}, {"tenant": 2, "code": "a"}, {"tenant": 2, "code": "a"}},
			wantErr: `datadiff: two desired rows declare the key tenant=2, code=a`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := datadiff.Compute("", "regions", test.keys, test.desired, nil)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestCompute_ACompositeKeySharingOneColumn_HappyPath keeps rows apart that
// share a part of the key and not all of it.
func TestCompute_ACompositeKeySharingOneColumn_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := []datadiff.Row{{"tenant": 1, "code": "a"}, {"tenant": 2, "code": "a"}}

	got, err := datadiff.Compute("", "regions", []string{"tenant", "code"}, desired, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(got.Inserts, qt.HasLen, 2)
}

func TestComputeRefusesRepeatedLiveKey(t *testing.T) {
	c := qt.New(t)
	live := []datadiff.Row{{"tenant": 1, "code": "z", "name": "one"}, {"tenant": 2, "code": "z", "name": "two"}, {"tenant": 1, "code": "z", "name": "three"}}
	diff, err := datadiff.Compute("", "regions", []string{"tenant", "code"}, nil, live)
	c.Assert(err, qt.ErrorMatches, "datadiff: two live rows share the key tenant=1, code=z")
	c.Assert(diff, qt.IsNil)
}
