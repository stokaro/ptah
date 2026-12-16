// Package chreplayprofile carries the ClickHouse profile settings selected by a
// checkpoint for its shadow session. It does not change statement validation.
package chreplayprofile

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasurl"
)

// Flag names the repeatable native checkpoint option.
const Flag = "retain-clickhouse-profile-setting"

// eligible is the managed profile surface that a checkpoint can retain.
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

// Selection is the explicit set of profile settings one checkpoint can keep.
type Selection struct {
	names map[string]bool
	out   io.Writer
}

// WithSelection validates names against the checkpoint's shadow URL and
// carries the selection to its replay guard. A URL may not supply the value
// of a selected setting, including the alternate spelling of enable_analyzer.
func WithSelection(ctx context.Context, rawURL string, names []string, out io.Writer) (context.Context, error) {
	if len(names) == 0 {
		return ctx, nil
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || dialect != platform.ClickHouse {
		return ctx, fmt.Errorf("--%s requires a ClickHouse shadow database", Flag)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ctx, fmt.Errorf("read the ClickHouse shadow URL for --%s: invalid URL", Flag)
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return ctx, fmt.Errorf("read the ClickHouse shadow URL for --%s: invalid query parameters", Flag)
	}
	selected := make(map[string]bool, len(names))
	for _, name := range names {
		if !slices.Contains(eligible, name) {
			return ctx, fmt.Errorf("--%s cannot retain %q", Flag, name)
		}
		selected[canonical(name)] = true
	}
	for _, name := range slices.Sorted(maps.Keys(query)) {
		if selected[canonical(strings.ToLower(name))] {
			return ctx, fmt.Errorf("--%s requires %q to come from the settings profile; remove it from the shadow URL", Flag, name)
		}
	}
	return context.WithValue(ctx, contextKey{}, Selection{names: selected, out: out}), nil
}

func canonical(name string) string {
	if name == "allow_experimental_analyzer" {
		return "enable_analyzer"
	}
	return name
}

// FromContext returns the checkpoint's selection, or the empty selection.
func FromContext(ctx context.Context) Selection {
	selection, _ := ctx.Value(contextKey{}).(Selection)
	return selection
}

// Contains reports whether the checkpoint opted into name.
func (s Selection) Contains(name string) bool { return s.names[canonical(name)] }

// Report prints the effective values reported by the replay guard for the
// settings that it retained, using the guard's diagnostic redaction.
func (s Selection) Report(retained []string) {
	if s.out != nil && len(retained) > 0 {
		_, _ = fmt.Fprintf(s.out, "warning: ClickHouse checkpoint retained profile settings: %s\n", strings.Join(retained, ", "))
	}
}
