// Package chreplayprofile carries the ClickHouse settings an operator lets a
// replay keep from the settings profile of its dev or shadow connection's user.
// It does not change statement validation.
//
// The replay guard refuses a session that changes a setting from the server's
// default, and on a managed server every user has a profile that does. A
// command attaches the names the operator chose to its context with [With];
// internal/devdocker's Resolve, which every dev database consumer calls with
// that context, checks them against the URL ([CheckURL]); and the guard in
// internal/devclean/clickhousereplay reads them with [FromContext].
package chreplayprofile

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasurl"
)

// Flag is the native flag that names the settings. ptah-compat takes no flag
// for it, because the conformance cli-surface tier asserts that its flags are
// the pinned community binary's.
const Flag = "retain-clickhouse-profile-setting"

// CompatEnv lets the Atlas adapter select settings without adding a flag.
const CompatEnv = "PTAH_RETAIN_CLICKHOUSE_PROFILE_SETTING"

// Auto is the value of [Flag] that chooses every setting the session changes.
// The replay keeps those it can, and the guard refuses the others by name, as
// it does for a setting the operator names.
const Auto = "auto"

// eligible is the managed profile surface that a replay can retain.
// These settings tune execution, connection handling, or behavior of
// operations already checked by the guard. Settings that change how it reads
// SQL or catalog results, identity, default storage, or overflow behavior
// cannot be opted into. In particular this list cannot admit a new setting
// just because the server reports it in system.settings.
var eligible = []string{
	"allow_drop_detached",
	"allow_experimental_analyzer",
	"allow_experimental_ytsaurus_dictionary_source",
	"database_atomic_wait_for_drop_and_detach_synchronously",
	"distributed_ddl_output_mode",
	"distributed_foreground_insert",
	"distributed_replica_circuit_breaker_ban_min_ms",
	"distributed_replica_error_half_life",
	"enable_analyzer",
	"force_remove_data_recursively_on_drop",
	"http_receive_timeout",
	"http_send_timeout",
	"ignore_on_cluster_for_replicated_database",
	"ignore_on_cluster_for_replicated_named_collections_queries",
	"insert_distributed_sync",
	"kafka_disable_num_consumers_limit",
	"max_distributed_connections",
	"s3_min_upload_part_size",
	"timeout_before_checking_execution_speed",
	"use_statistics",
}

type contextKey struct{}

// Selection is the set of profile settings the operator chose for one run. The
// zero value chooses none, and says that the operator has no way to choose any.
type Selection struct {
	// names are the settings the operator named, in the order given, without
	// [Auto].
	names  []string
	auto   bool
	choice bool
	compat bool
	report *reporter
}

// reporter writes each line once. A run can open several sessions, and the
// guard reads each of them.
type reporter struct {
	mu      sync.Mutex
	out     io.Writer
	written map[string]bool
}

// With returns ctx carrying the settings names chooses, [Auto] for every one
// the session changes, and reports on out which of them a session kept. An
// empty names chooses none and records that the operator could choose, so a
// refusal of the guard can say how ([Selection.Remedy]).
//
// It refuses a blank name only. Whether the replay can keep a setting is
// decided where the session's values are read, since a name matters only where
// the session changes the setting: an operator can then name every setting a
// managed profile holds, those at the server's default and those the guard
// accepts by itself among them.
func With(ctx context.Context, names []string, out io.Writer) (context.Context, error) {
	return withSettings(ctx, names, out, false)
}

// WithCompat selects settings for an Atlas command. Its diagnostics must
// name the variable because the compatibility CLI has no native flag.
func WithCompat(ctx context.Context, names []string, out io.Writer) (context.Context, error) {
	return withSettings(ctx, names, out, true)
}

// Option names the setting on the surface that selected it.
func (s Selection) Option() string {
	if s.compat {
		return CompatEnv
	}
	return "--" + Flag
}

func withSettings(ctx context.Context, names []string, out io.Writer, compat bool) (context.Context, error) {
	selection := Selection{choice: true, compat: compat, auto: slices.Contains(names, Auto), report: &reporter{out: out, written: make(map[string]bool)}}
	var chosen []string
	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			return ctx, fmt.Errorf("%s takes the name of a ClickHouse setting", selection.Option())
		}
		if name != Auto && !slices.Contains(chosen, name) {
			chosen = append(chosen, name)
		}
	}
	selection.names = chosen
	return context.WithValue(ctx, contextKey{}, selection), nil
}

// CheckURL refuses rawURL, the URL of a dev or shadow database, where the
// selection ctx carries does not fit it: a URL of another dialect, or one
// whose query string sets a setting the operator named, or under [Auto] one
// the replay can keep, including the alternate spelling of enable_analyzer.
// The value would then be the URL's, not the profile's. A blank URL names no
// database and is not refused.
func CheckURL(ctx context.Context, rawURL string) error {
	selection := FromContext(ctx)
	if selection.Empty() || strings.TrimSpace(rawURL) == "" {
		return nil
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || dialect != platform.ClickHouse {
		return fmt.Errorf("%s requires the URL of a ClickHouse dev or shadow database", selection.Option())
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("read the ClickHouse dev or shadow URL for %s: invalid URL", selection.Option())
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return fmt.Errorf("read the ClickHouse dev or shadow URL for %s: invalid query parameters", selection.Option())
	}
	for _, name := range slices.Sorted(maps.Keys(query)) {
		setting := strings.ToLower(name)
		if selection.named(setting) || selection.Keeps(setting) {
			return fmt.Errorf("%s requires %q to come from the settings profile; remove it from the dev or shadow URL", selection.Option(), name)
		}
	}
	return nil
}

func canonical(name string) string {
	if name == "allow_experimental_analyzer" {
		return "enable_analyzer"
	}
	return name
}

// FromContext returns the run's selection, or the empty selection.
func FromContext(ctx context.Context) Selection {
	selection, _ := ctx.Value(contextKey{}).(Selection)
	return selection
}

// named reports whether the operator chose name by its name, under either
// spelling of the analyzer setting.
func (s Selection) named(name string) bool {
	return slices.ContainsFunc(s.names, func(chosen string) bool { return canonical(chosen) == canonical(name) })
}

// Chose reports whether the operator chose name, by its name or with [Auto].
func (s Selection) Chose(name string) bool { return s.auto || s.named(name) }

// Keeps reports whether the operator chose name and a replay can run under the
// profile's value of it.
func (s Selection) Keeps(name string) bool { return s.Chose(name) && slices.Contains(eligible, name) }

// Empty reports whether the operator chose no setting.
func (s Selection) Empty() bool { return !s.auto && len(s.names) == 0 }

// Unlisted returns the settings the operator named that changed, the names of
// the settings a session changes, does not hold, in the order given. The
// session runs under the server's default of each, or the server has no such
// setting.
func (s Selection) Unlisted(changed []string) []string {
	return slices.DeleteFunc(slices.Clone(s.names), func(chosen string) bool {
		return slices.ContainsFunc(changed, func(name string) bool { return canonical(name) == canonical(chosen) })
	})
}

// Remedy returns the option that keeps those of the refused settings a replay can
// keep, ready to paste, or an empty string where none can be kept or the
// command takes no such flag.
func (s Selection) Remedy(refused []string) string {
	kept := slices.DeleteFunc(slices.Clone(refused), func(name string) bool { return !slices.Contains(eligible, name) })
	if !s.choice || len(kept) == 0 {
		return ""
	}
	sep := " "
	if s.compat {
		sep = "="
	}
	return s.Option() + sep + strings.Join(kept, ",")
}

// Report prints the effective values the replay guard read for the settings it
// retained, using the guard's diagnostic redaction. A session that keeps the
// same ones adds no second line.
func (s Selection) Report(retained []string) {
	if s.report == nil || s.report.out == nil || len(retained) == 0 {
		return
	}
	line := "warning: the ClickHouse replay keeps settings of its user's profile: " + strings.Join(retained, ", ")
	s.report.mu.Lock()
	defer s.report.mu.Unlock()
	if s.report.written[line] {
		return
	}
	s.report.written[line] = true
	_, _ = fmt.Fprintln(s.report.out, line)
}
