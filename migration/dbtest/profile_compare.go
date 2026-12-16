package dbtest

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ProfileComparison reports the difference from the preceding profile of a
// case. Positive deltas mean the current run used more of the measured resource.
type ProfileComparison struct {
	Steps []ProfileStepComparison `json:"steps"`
}

// ProfileStepComparison compares the same profiled step in both runs.
type ProfileStepComparison struct {
	Index          int    `json:"index"`
	Name           string `json:"name,omitempty"`
	BaselineNS     int64  `json:"baseline_ns"`
	CurrentNS      int64  `json:"current_ns"`
	ElapsedDelta   int64  `json:"elapsed_delta_ns"`
	BlockingDelta  *int64 `json:"blocking_bound_delta_ns,omitempty"`
	GrowthDelta    *int64 `json:"growth_delta_bytes,omitempty"`
	PeakSpaceDelta *int64 `json:"peak_space_delta_bytes,omitempty"`
	TemporaryDelta *int64 `json:"temporary_space_delta_bytes,omitempty"`
	WALDelta       *int64 `json:"wal_delta_bytes,omitempty"`
	RewriteDelta   *int64 `json:"rewrite_delta,omitempty"`
}

func findBaselineProfile(report *Report, name string) *CaseProfile {
	var profile *CaseProfile
	for _, candidate := range report.Cases {
		if candidate.Name != name {
			continue
		}
		if profile != nil || candidate.Profile == nil {
			return nil
		}
		profile = candidate.Profile
	}
	return profile
}

func compareProfiles(baseline, current *CaseProfile) (*ProfileComparison, error) {
	if baseline == nil {
		return nil, fmt.Errorf("the baseline report has no unique profile for this case")
	}
	a, b := baseline.Environment, current.Environment
	if a.Engine != b.Engine || a.ServerVersion != b.ServerVersion || a.IntervalNS != b.IntervalNS ||
		!maps.Equal(a.Settings, b.Settings) || !slices.Equal(a.Instrumentation, b.Instrumentation) {
		return nil, fmt.Errorf("the database engine, version, settings, instrumentation or sampling interval differs from the baseline")
	}
	x, y := baseline.Preparation, current.Preparation
	if x.TablesState != MetricMeasured || y.TablesState != MetricMeasured ||
		!slices.Equal(x.Tables, y.Tables) || !slices.Equal(x.ExcludedTables, y.ExcludedTables) {
		return nil, fmt.Errorf("the prepared data fingerprints do not match the baseline")
	}
	if len(baseline.Steps) != len(current.Steps) || len(current.Steps) == 0 {
		return nil, fmt.Errorf("the profiled step count differs or no step ran")
	}
	comparison := &ProfileComparison{Steps: make([]ProfileStepComparison, 0, len(current.Steps))}
	for i, after := range current.Steps {
		before := baseline.Steps[i]
		if before.Index != after.Index || before.Name != after.Name || before.Kind != after.Kind || before.Outcome != after.Outcome {
			return nil, fmt.Errorf("profiled step %d does not match the baseline in position, name, kind and outcome", after.Index)
		}
		comparison.Steps = append(comparison.Steps, ProfileStepComparison{
			Index: after.Index, Name: after.Name, BaselineNS: before.ElapsedNS, CurrentNS: after.ElapsedNS,
			ElapsedDelta: after.ElapsedNS - before.ElapsedNS,
			BlockingDelta: measuredDelta(before.Locks.State, after.Locks.State,
				new(blockingBound(before.Locks)), new(blockingBound(after.Locks))),
			GrowthDelta:    measuredDelta(before.Sizes.State, after.Sizes.State, before.Sizes.GrowthBytes, after.Sizes.GrowthBytes),
			RewriteDelta:   measuredDelta(before.Rewrites.State, after.Rewrites.State, before.Rewrites.Count, after.Rewrites.Count),
			PeakSpaceDelta: byteDelta(before.PeakSpace, after.PeakSpace),
			TemporaryDelta: byteDelta(before.TemporarySpace, after.TemporarySpace),
			WALDelta:       byteDelta(before.WAL, after.WAL),
		})
	}
	return comparison, nil
}

func blockingBound(profile LockProfile) int64 {
	var longest int64
	for _, lock := range profile.Locks {
		if lock.Preexisting && lock.BlocksWrites {
			longest = max(longest, lock.AtLeastNS)
		}
	}
	return longest
}

func measuredDelta(beforeState, afterState MetricState, before, after *int64) *int64 {
	if beforeState != MetricMeasured || afterState != MetricMeasured || before == nil || after == nil {
		return nil
	}
	return new(*after - *before)
}

func byteDelta(before, after *ByteProfile) *int64 {
	if before == nil || after == nil {
		return nil
	}
	return measuredDelta(before.State, after.State, before.Bytes, after.Bytes)
}

func comparisonText(comparison *ProfileComparison) string {
	var out strings.Builder
	out.WriteString("    PROFILE COMPARISON\n")
	for _, step := range comparison.Steps {
		fmt.Fprintf(&out, "      %s, elapsed %s -> %s\n", stepText(step.Index, step.Name),
			durationText(step.BaselineNS), durationText(step.CurrentNS))
		if step.BlockingDelta != nil {
			fmt.Fprintf(&out, "        blocking lower bound delta: %+d ns\n", *step.BlockingDelta)
		}
		for _, metric := range []struct {
			label string
			delta *int64
		}{
			{"stored growth", step.GrowthDelta},
			{"sampled peak space", step.PeakSpaceDelta},
			{"sampled temporary space", step.TemporaryDelta},
			{"WAL volume", step.WALDelta},
		} {
			if metric.delta != nil {
				fmt.Fprintf(&out, "        %s: %s\n", metric.label, signedBytes(*metric.delta))
			}
		}
		if step.RewriteDelta != nil {
			fmt.Fprintf(&out, "        rewrites: %+d\n", *step.RewriteDelta)
		}
	}
	return out.String()
}
