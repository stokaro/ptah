package clickhousereplay

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/devclean/replay"
)

// A setting that the dev URL's query string or a settings profile of the
// connection's user sets holds for every statement of the session, as a SET
// at the start of the run would: clickhouse-go sends each query parameter of
// the URL it does not know as a setting, and Ptah passes them through.
// Measured on 26.11, a shadow URL that ends in ?input_format=Values makes the
// server evaluate the rows of `INSERT INTO t FORMAT CSV` as SQL, and a
// throwIf there fails the statement with code 395. So the guard reads the
// settings the session changes from the server's defaults, before it reads
// anything else of the session, and refuses each one that does more than
// bound or report the work ([refuseChangedSettings], [sessionSettingAllowed]).
//
// A setting the URL sets to its default is not listed as changed, and one a
// settings profile sets to its default is, with that value: measured on 26.11
// with Keeper, whose default profile sets
// database_replicated_allow_only_replicated_engine to 1, a user whose own
// profile sets it to 0, its default, lists it as changed with 0. The session
// runs under the server's default then, so the guard reads a value equal to
// the default as unchanged, apart from [hiddenValueSettings].
//
// Some settings change the guard's own read of system.settings. Measured on
// both lines:
//
//   - offset = 1, and additional_result_filter = '0', leave the read with no
//     row;
//   - additional_table_filters = {'system.settings': 'NOT changed'} leaves it
//     with every row but the changed ones, its own included, so the read takes
//     the filters from getSetting, which reads the session's value rather than
//     a table;
//   - limit, offset and page are listed as changed, and read as 0 inside the
//     query that reads them, since the server applies them to the query's
//     result and clears them for the read of system.settings
//     ([hiddenValueSettings]); with limit = 3, 26.11 lists extremes,
//     max_result_rows, max_result_bytes, limit and offset as changed with the
//     value 0, each its default, and 24.10 lists limit and offset;
//   - dialect = 'kusto' or 'prql' fails the read with code 344 on 26.11, which
//     names enable_kusto_dialect or enable_prql_dialect, and with a syntax
//     error on 24.10; use_query_cache = 1 fails it with code 719;
//   - readonly = 1, and a read limit with read_overflow_mode = 'break', change
//     nothing the read returns.

// changedSettingsQuery reads the hex of additional_table_filters, then a line
// for each setting the session changes: its name, the hex of its value and
// the hex of the server's default, which may hold a tab or a line break.
const changedSettingsQuery = `SELECT concat(hex(toString(getSetting('additional_table_filters'))), '\n', ` +
	`arrayStringConcat(groupArray(concat(name, '\t', hex(value), '\t', hex(default))), '\n')) ` +
	`FROM system.settings WHERE changed`

// changedSetting is a setting the session changes from the server's default,
// with the value the session gives it and the server's default.
type changedSetting struct {
	name         string
	value        string
	defaultValue string
}

// tableFiltersSetting is the setting the read takes from getSetting.
const tableFiltersSetting = "additional_table_filters"

// readChangedSettings returns the settings session changes, additional_table_filters
// first when it filters a table. A read with no row is a [*replay.SessionRefusal];
// a failed read is an error that names the settings that fail it.
func readChangedSettings(ctx context.Context, session replay.Session) ([]changedSetting, error) {
	var text string
	err := session.QueryRowContext(ctx, changedSettingsQuery).Scan(&text)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &replay.SessionRefusal{Reason: "the dev session returns no row for the clickhouse replay guard's read " +
			"of system.settings, a query that returns one: a setting of the dev URL's query string or of a settings " +
			"profile of the connection's user filters every result of the session, the guard's reads included, " +
			"such as offset, page or additional_result_filter; remove it from the URL or the profile"}
	}
	if err != nil {
		return nil, fmt.Errorf("read the settings the dev session changes: %w; the server refuses this read and "+
			"every later one when the dev URL's query string or a settings profile of the connection's user sets "+
			"dialect to anything but clickhouse, or sets use_query_cache: remove the setting from the URL or the profile", err)
	}
	filtersHex, lines, _ := strings.Cut(text, "\n")
	filters, err := hex.DecodeString(filtersHex)
	if err != nil {
		return nil, fmt.Errorf("read the settings the dev session changes: %s: %w", tableFiltersSetting, err)
	}
	var settings []changedSetting
	if string(filters) != "{}" {
		settings = append(settings, changedSetting{name: tableFiltersSetting, value: string(filters), defaultValue: "{}"})
	}
	for line := range strings.Lines(lines) {
		name, rest, named := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
		valueHex, defaultHex, valued := strings.Cut(rest, "\t")
		value, valueErr := hex.DecodeString(valueHex)
		defaultValue, defaultErr := hex.DecodeString(defaultHex)
		if !named || !valued || valueErr != nil || defaultErr != nil {
			return nil, fmt.Errorf("read the settings the dev session changes: the server listed %q", line)
		}
		if name != tableFiltersSetting {
			settings = append(settings, changedSetting{name: name, value: string(value), defaultValue: string(defaultValue)})
		}
	}
	return settings, nil
}

// hiddenValueSettings are the settings whose value the server hides from the
// guard's read of system.settings: it applies them to the result of the
// query that reads them and clears them for its source, so the read lists
// them as changed with the value 0.
var hiddenValueSettings = map[string]bool{"limit": true, "offset": true, "page": true}

// refuseChangedSettings refuses a run under scope on session when session
// changes a setting from the server's default that does more than bound or
// report the work ([sessionSettingAllowed]), on every run, a run that trusts
// its SQL included. A setting whose value is the server's default changes
// nothing, apart from [hiddenValueSettings], whose value the read does not
// see. The refusal names every refused setting, in the order the server lists
// them, with its value.
func refuseChangedSettings(ctx context.Context, session replay.Session, scope replay.Scope) error {
	settings, err := readChangedSettings(ctx, session)
	if err != nil {
		return err
	}
	var refused []string
	for _, setting := range settings {
		atDefault := setting.value == setting.defaultValue && !hiddenValueSettings[setting.name]
		if atDefault || sessionSettingAllowed(setting, scope) {
			continue
		}
		if hiddenValueSettings[setting.name] {
			refused = append(refused, setting.name+" (the server lists it and hides its value from this read)")
			continue
		}
		refused = append(refused, fmt.Sprintf("%s = %q", setting.name, setting.value))
	}
	if len(refused) == 0 {
		return nil
	}
	return &replay.SessionRefusal{Reason: "the dev session changes settings from the server's defaults, which the " +
		"dev URL's query string or a settings profile of the connection's user sets, not the history, and the " +
		"clickhouse replay guard runs a history only under the server's defaults, apart from settings that bound " +
		"or report the work: " + strings.Join(refused, ", ") + "; remove each from the URL, or give the dev " +
		"connection a user whose settings profile leaves it at the server's default; a history that needs one " +
		"sets it with SET or SETTINGS"}
}
