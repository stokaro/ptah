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

// Selection is the explicit set of profile settings one run can keep. The zero
// value keeps none, and says that the operator has no way to choose any.
type Selection struct {
	names  map[string]bool
	choice bool
	report *reporter
}

// reporter writes each line once. A run can open several sessions, and the
// guard reads each of them.
type reporter struct {
	mu      sync.Mutex
	out     io.Writer
	written map[string]bool
}

// With returns ctx carrying the settings names selects, and reports on out
// which of them a session kept. It refuses a name the replay cannot keep. An
// empty names keeps none and records that the operator could choose, so a
// refusal of the guard can say how ([Selection.Remedy]).
func With(ctx context.Context, names []string, out io.Writer) (context.Context, error) {
	selected := make(map[string]bool, len(names))
	for _, name := range names {
		if !slices.Contains(eligible, name) {
			return ctx, fmt.Errorf("--%s cannot retain %q", Flag, name)
		}
		selected[canonical(name)] = true
	}
	return context.WithValue(ctx, contextKey{}, Selection{
		names:  selected,
		choice: true,
		report: &reporter{out: out, written: make(map[string]bool)},
	}), nil
}

// CheckURL refuses rawURL, the URL of a dev or shadow database, where the
// selection ctx carries does not fit it: a URL of another dialect, or one
// whose query string sets a selected setting itself, including the alternate
// spelling of enable_analyzer. The value would then be the URL's, not the
// profile's. A blank URL names no database and is not refused.
func CheckURL(ctx context.Context, rawURL string) error {
	selection := FromContext(ctx)
	if len(selection.names) == 0 || strings.TrimSpace(rawURL) == "" {
		return nil
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || dialect != platform.ClickHouse {
		return fmt.Errorf("--%s requires the URL of a ClickHouse dev or shadow database", Flag)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("read the ClickHouse dev or shadow URL for --%s: invalid URL", Flag)
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return fmt.Errorf("read the ClickHouse dev or shadow URL for --%s: invalid query parameters", Flag)
	}
	for _, name := range slices.Sorted(maps.Keys(query)) {
		if selection.names[canonical(strings.ToLower(name))] {
			return fmt.Errorf("--%s requires %q to come from the settings profile; remove it from the dev or shadow URL", Flag, name)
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

// Contains reports whether the operator chose to keep name.
func (s Selection) Contains(name string) bool { return s.names[canonical(name)] }

// Empty reports whether the operator chose no setting.
func (s Selection) Empty() bool { return len(s.names) == 0 }

// Remedy returns the flag that keeps those of the refused settings a replay can
// keep, ready to paste, or an empty string where none can be kept or the
// command takes no such flag.
func (s Selection) Remedy(refused []string) string {
	kept := slices.DeleteFunc(slices.Clone(refused), func(name string) bool { return !slices.Contains(eligible, name) })
	if !s.choice || len(kept) == 0 {
		return ""
	}
	return "--" + Flag + " " + strings.Join(kept, ",")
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
