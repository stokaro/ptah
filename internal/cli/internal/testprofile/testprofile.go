// Package testprofile registers the profiling flags `ptah schema test` and
// `ptah migrations test` share, and turns them into the
// [dbtest.ProfileOptions] both runners take.
//
// The flags are explicit-only: none reads an environment variable. A profile
// changes where a run executes -- every case moves into a database the run
// creates -- and installs instrumentation there, which is a decision for one
// invocation rather than a setting a shell carries into every run. The
// compatibility surface builds these commands too, and a variable bound here
// would reach it undeclared.
package testprofile

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/migration/dbtest"
)

// Flag names.
const (
	ProfileFlag       = "profile"
	IntervalFlag      = "profile-interval"
	MaxBlockingFlag   = "profile-max-blocking"
	FailOnRewriteFlag = "profile-fail-on-rewrite"
	MaxGrowthFlag     = "profile-max-growth"
	RequireFlag       = "profile-require"
)

// Flags holds the parsed profiling flags of one command.
type Flags struct {
	enabled       bool
	interval      time.Duration
	maxBlocking   string
	failOnRewrite bool
	maxGrowth     string
	require       []string
}

// Register adds the profiling flags to flags.
func Register(flags *pflag.FlagSet) *Flags {
	f := &Flags{}
	flags.BoolVar(&f.enabled, ProfileFlag, false,
		"Measure the steps marked profile: true on PostgreSQL: lock samples, table rewrites and stored sizes. "+
			"Each case runs in a database the run creates on the --db-url server")
	flags.DurationVar(&f.interval, IntervalFlag, dbtest.DefaultProfileInterval,
		"Time between two lock samples")
	flags.StringVar(&f.maxBlocking, MaxBlockingFlag, "",
		"Fail a case whose profiled step held a write-blocking lock on an existing relation longer than this, such as 100ms; 0 fails on any")
	flags.BoolVar(&f.failOnRewrite, FailOnRewriteFlag, false,
		"Fail a case whose profiled step rewrote a table")
	flags.StringVar(&f.maxGrowth, MaxGrowthFlag, "",
		"Fail a case whose profiled step grew stored size by more than this, such as 64MiB")
	flags.StringArrayVar(&f.require, RequireFlag, nil,
		"Fail a case whose profiled step could not fully measure this metric: locks, rewrites, sizes or all (repeatable)")
	for _, name := range []string{ProfileFlag, IntervalFlag, MaxBlockingFlag, FailOnRewriteFlag, MaxGrowthFlag, RequireFlag} {
		_ = cmdflags.DisableEnvBinding(flags, name)
	}
	return f
}

// Options returns the profile options the flags select: nil when --profile is
// absent. A profiling flag given without --profile is refused, because a
// limit on a run that measures nothing would pass without checking anything.
func (f *Flags) Options(flags *pflag.FlagSet) (*dbtest.ProfileOptions, error) {
	if !f.enabled {
		for _, name := range []string{IntervalFlag, MaxBlockingFlag, FailOnRewriteFlag, MaxGrowthFlag, RequireFlag} {
			if flags.Changed(name) {
				return nil, fmt.Errorf("--%s needs --%s", name, ProfileFlag)
			}
		}
		return nil, nil
	}
	if f.interval <= 0 {
		return nil, fmt.Errorf("--%s must be positive, got %s", IntervalFlag, f.interval)
	}
	options := &dbtest.ProfileOptions{Interval: f.interval}
	if flags.Changed(MaxBlockingFlag) {
		limit, err := time.ParseDuration(f.maxBlocking)
		if err != nil {
			return nil, fmt.Errorf("--%s: %w", MaxBlockingFlag, err)
		}
		if limit < 0 {
			return nil, fmt.Errorf("--%s must not be negative, got %s", MaxBlockingFlag, limit)
		}
		options.Limits.MaxBlocking = new(limit)
	}
	options.Limits.FailOnRewrite = f.failOnRewrite
	if flags.Changed(MaxGrowthFlag) {
		limit, err := ParseBytes(f.maxGrowth)
		if err != nil {
			return nil, fmt.Errorf("--%s: %w", MaxGrowthFlag, err)
		}
		options.Limits.MaxGrowthBytes = new(limit)
	}
	required, err := parseRequire(f.require)
	if err != nil {
		return nil, err
	}
	options.Require = required
	return options, nil
}

// parseRequire reads --profile-require values: names, comma-separated and
// repeated, with "all" standing for every metric.
func parseRequire(values []string) ([]dbtest.ProfileMetric, error) {
	var required []dbtest.ProfileMetric
	add := func(metric dbtest.ProfileMetric) {
		if slices.Contains(required, metric) {
			return
		}
		required = append(required, metric)
	}
	for _, value := range values {
		for name := range strings.SplitSeq(value, ",") {
			name = strings.TrimSpace(name)
			if name == "all" {
				for _, metric := range dbtest.ProfileMetrics() {
					add(metric)
				}
				continue
			}
			if !isMetric(name) {
				return nil, fmt.Errorf("--%s: unknown metric %q: want locks, rewrites, sizes or all", RequireFlag, name)
			}
			add(dbtest.ProfileMetric(name))
		}
	}
	return required, nil
}

func isMetric(name string) bool {
	for _, metric := range dbtest.ProfileMetrics() {
		if string(metric) == name {
			return true
		}
	}
	return false
}

// errBadSize is the error ParseBytes wraps.
var errBadSize = errors.New("want a byte count such as 1048576, 512KiB, 64MiB, 2GiB, 500kB, 10MB or 1GB")

// ParseBytes reads a byte count with an optional unit. B, kB, MB and GB are
// powers of 1000, and KiB, MiB and GiB are powers of 1024, as the units are
// defined; a bare number is bytes.
func ParseBytes(text string) (int64, error) {
	text = strings.TrimSpace(text)
	units := []struct {
		suffix string
		factor int64
	}{
		{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30},
		{"kB", 1000}, {"MB", 1000 * 1000}, {"GB", 1000 * 1000 * 1000},
		{"B", 1},
	}
	factor := int64(1)
	for _, unit := range units {
		if number, found := strings.CutSuffix(text, unit.suffix); found {
			text, factor = strings.TrimSpace(number), unit.factor
			break
		}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("%q: %w", text, errBadSize)
	}
	if value > math.MaxInt64/factor {
		return 0, fmt.Errorf("%q: the size does not fit in 64 bits: %w", text, errBadSize)
	}
	return value * factor, nil
}
