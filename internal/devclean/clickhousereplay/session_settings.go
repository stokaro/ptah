package clickhousereplay

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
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
// settings the session changes from the server's defaults and decides each as
// it decides a SET of it, before it reads anything else of the session
// ([refuseChangedSettings]).
//
// Measured over clickhouse-go on the stock 26.11 and 24.10 images and on the
// servers the integration suite runs, a plain URL changes nothing on 24.10. On
// 26.11 it changes database, to the database the URL names, and
// enable_producing_buckets_out_of_order_in_aggregation, a Bool, to 0, which
// the server sets for the driver's connection: clickhouse-client changes
// neither. A setting set to its default is not changed.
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
//     ([hiddenValueSettings]);
//   - dialect = 'kusto' or 'prql' fails the read with code 344 on 26.11, which
//     names enable_kusto_dialect or enable_prql_dialect, and with a syntax
//     error on 24.10; use_query_cache = 1 fails it with code 719;
//   - readonly = 1, and a read limit with read_overflow_mode = 'break', change
//     nothing the read returns.

// changedSettingsQuery reads the hex of additional_table_filters, then a line
// for each setting the session changes: its name, its type and the hex of its
// value, which may hold a tab or a line break.
const changedSettingsQuery = `SELECT concat(hex(toString(getSetting('additional_table_filters'))), '\n', ` +
	`arrayStringConcat(groupArray(concat(name, '\t', type, '\t', hex(value))), '\n')) FROM system.settings WHERE changed`

// changedSetting is a setting the session changes from the server's default.
type changedSetting struct {
	name        string
	settingType string
	value       string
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
		settings = append(settings, changedSetting{name: tableFiltersSetting, settingType: "Map", value: string(filters)})
	}
	for line := range strings.Lines(lines) {
		name, rest, named := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
		settingType, valueHex, typed := strings.Cut(rest, "\t")
		value, err := hex.DecodeString(valueHex)
		if !named || !typed || err != nil {
			return nil, fmt.Errorf("read the settings the dev session changes: the server listed %q", line)
		}
		if name != tableFiltersSetting {
			settings = append(settings, changedSetting{name: name, settingType: settingType, value: string(value)})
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
// changes a setting that lets a statement succeed while the server drops,
// defers or skips its work, on every run ([fidelitySettings]), or a setting
// that the guard refuses a SET of, under the same scope: on every run, a
// setting a SET of which is refused on every run, and on a run that does not
// trust its SQL, a setting the type rule refuses too
// ([settingCatalog.refusal]). database is accepted where it names the
// database the dev URL selects, which is what the URL sets it to.
func refuseChangedSettings(ctx context.Context, session replay.Session, scope replay.Scope) error {
	settings, err := readChangedSettings(ctx, session)
	if err != nil {
		return err
	}
	for _, setting := range settings {
		if setting.name == "database" && setting.value == scope.Database {
			continue
		}
		if fidelity, ok := fidelitySettings[setting.name]; ok && fidelity.refused(setting.value) {
			return &replay.SessionRefusal{Reason: fmt.Sprintf(
				"the dev session sets %s to %q, which the dev URL's query string or a settings profile of the "+
					"connection's user sets, not the history: %s; a replay under it reports success for work the "+
					"server drops, defers or skips, so it does not show what the history does; remove the setting "+
					"from the URL or the profile",
				setting.name, setting.value, fidelity.effect,
			)}
		}
		reason := changedSettingRefusal(setting, scope)
		if reason == "" {
			continue
		}
		read := fmt.Sprintf("system.settings reads %q", setting.value)
		if hiddenValueSettings[setting.name] {
			read = "it is set, and the server hides its value from this read"
		}
		return &replay.SessionRefusal{Reason: fmt.Sprintf(
			"the dev session changes the setting %s from the server's default (%s), "+
				"which the dev URL's query string or a settings profile of the connection's user sets, and the "+
				"clickhouse replay guard refuses a SET of it: %s; remove the setting from the URL or the profile",
			setting.name, read, reason,
		)}
	}
	return nil
}

// changedSettingRefusal is the reason the guard refuses a SET of setting
// under scope, or "" when it accepts one: the statement a SET of it is,
// [settingAssignmentText], decided by the rules of a statement of the
// migration, and on a run that does not trust its SQL the type rule with the
// type the session lists.
func changedSettingRefusal(setting changedSetting, scope replay.Scope) string {
	tokens, err := statementTokens(setting.assignmentText())
	if err == nil {
		err = refuseForeignDialect(tokens)
	}
	if err == nil {
		err = refuseReadSetting(tokens, scope)
	}
	if refusal, ok := errors.AsType[*replay.Refusal](err); ok {
		return refusal.Reason
	}
	if err != nil {
		return err.Error()
	}
	if scope.TrustedSQL {
		return ""
	}
	return settingCatalog{types: map[string]string{setting.name: setting.settingType}}.refusal(setting.name)
}

// plainSettingValue is a value written bare in [changedSetting.assignmentText]:
// a number or a word, as system.settings lists the value of a number, a
// boolean or a span of time.
var plainSettingValue = regexp.MustCompile(`^[A-Za-z0-9_.+-]+$`)

// assignmentText is the SET statement that sets the setting as the session
// does. A value of a number type is written bare where it is a number or a
// word, so 0 reads as false; a map is written bare, as a SET of one is; any
// other value is a string literal.
func (s changedSetting) assignmentText() string {
	value := s.value
	switch {
	case strings.HasPrefix(s.settingType, "Map"):
	case numericSettingTypes[s.settingType] && plainSettingValue.MatchString(value):
	default:
		value = "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + "'"
	}
	return "SET `" + strings.NewReplacer(`\`, `\\`, "`", "\\`").Replace(s.name) + "` = " + value
}
