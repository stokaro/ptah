package testprofile_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/pflag"

	"ptah.run/internal/cli/internal/testprofile"
	"ptah.run/migration/dbtest"
)

func parse(c *qt.C, args ...string) (*dbtest.ProfileOptions, error) {
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	profile := testprofile.Register(flags)
	c.Assert(flags.Parse(args), qt.IsNil)
	return profile.Options(flags)
}

// TestOptions_HappyPath pins what each flag sets, and that nothing at all
// selects no profile.
func TestOptions_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want *dbtest.ProfileOptions
	}{
		{name: "nothing", args: nil, want: nil},
		{name: "profile alone", args: []string{"--profile"},
			want: &dbtest.ProfileOptions{Interval: dbtest.DefaultProfileInterval}},
		{
			name: "every limit",
			args: []string{"--profile", "--profile-interval", "5ms", "--profile-max-blocking", "0",
				"--profile-fail-on-rewrite", "--profile-fail-on-storage-change", "--profile-max-growth", "64MiB",
				"--profile-require", "sizes,locks", "--profile-require", "locks"},
			want: &dbtest.ProfileOptions{
				Interval: 5 * time.Millisecond,
				Require:  []dbtest.ProfileMetric{dbtest.MetricSizes, dbtest.MetricLocks},
				Limits: dbtest.ProfileLimits{
					MaxBlocking: new(time.Duration(0)), FailOnRewrite: true, FailOnStorageChange: true,
					MaxGrowthBytes: new(int64(64 << 20)),
				},
			},
		},
		{name: "require all", args: []string{"--profile", "--profile-require", "all"},
			want: &dbtest.ProfileOptions{Interval: dbtest.DefaultProfileInterval, Require: dbtest.ProfileMetrics()}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := parse(c, test.args...)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestOptions_FailurePath pins the refusals, the first of which is the one
// that matters: a limit on a run that measures nothing would pass without
// checking anything.
func TestOptions_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "a limit without --profile", args: []string{"--profile-fail-on-rewrite"},
			wantErr: "--profile-fail-on-rewrite needs --profile"},
		{name: "a growth limit without --profile", args: []string{"--profile-max-growth", "1MiB"},
			wantErr: "--profile-max-growth needs --profile"},
		{name: "a storage limit without --profile", args: []string{"--profile-fail-on-storage-change"},
			wantErr: "--profile-fail-on-storage-change needs --profile"},
		{name: "a zero interval", args: []string{"--profile", "--profile-interval", "0s"},
			wantErr: "--profile-interval must be positive, got 0s"},
		{name: "a negative blocking limit", args: []string{"--profile", "--profile-max-blocking", "-1s"},
			wantErr: "--profile-max-blocking must not be negative, got -1s"},
		{name: "a blocking limit that is not a duration", args: []string{"--profile", "--profile-max-blocking", "soon"},
			wantErr: `--profile-max-blocking: time: invalid duration "soon"`},
		{name: "a size without a number", args: []string{"--profile", "--profile-max-growth", "MiB"},
			wantErr: `--profile-max-growth: "": want a byte count .*`},
		{name: "an unknown metric", args: []string{"--profile", "--profile-require", "runtime"},
			wantErr: `invalid --profile-require value "runtime": expected locks, rewrites, storage, sizes, peak-space, temporary-space, wal, or all`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := parse(c, test.args...)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestParseBytes_HappyPath pins the two unit systems: a kilobyte is a
// thousand bytes and a kibibyte is 1024.
func TestParseBytes_HappyPath(t *testing.T) {
	tests := []struct {
		text string
		want int64
	}{
		{text: "0", want: 0},
		{text: "1048576", want: 1 << 20},
		{text: "512B", want: 512},
		{text: "2kB", want: 2000},
		{text: "2KiB", want: 2048},
		{text: "10MB", want: 10_000_000},
		{text: "64MiB", want: 64 << 20},
		{text: "1GB", want: 1_000_000_000},
		{text: "2 GiB", want: 2 << 30},
	}
	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			c := qt.New(t)

			got, err := testprofile.ParseBytes(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestParseBytes_FailurePath pins what is refused rather than read as zero.
func TestParseBytes_FailurePath(t *testing.T) {
	tests := []string{"", "-1", "1.5GiB", "12 parsecs", "9999999999GiB"}
	for _, text := range tests {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)

			got, err := testprofile.ParseBytes(text)

			c.Assert(err, qt.ErrorMatches, `.*want a byte count.*`)
			c.Assert(got, qt.Equals, int64(0))
		})
	}
}
