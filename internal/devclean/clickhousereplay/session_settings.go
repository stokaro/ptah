package clickhousereplay

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/core/platform"
	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/chviewstorage"
	"ptah.run/internal/clickhousereadfailure"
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
// The server's default is the value the server is built with, which the
// default column of system.settings reads, not the value of the server's
// default settings profile: on 26.11 with Keeper, whose default profile sets
// database_replicated_allow_only_replicated_engine to 1, the setting is
// listed as changed with 1 on a plain connection, and its default reads 0. So
// on a managed server the replay runs under the built-in defaults rather than
// the profile production runs under.
//
// A setting the URL sets to its default is not listed as changed, and one a
// settings profile sets to its default is, with that value: measured on the
// same server, a user whose own profile sets
// database_replicated_allow_only_replicated_engine to 0 lists it as changed
// with 0. The session runs under the server's default then, so the guard
// reads a value equal to the default as unchanged, apart from
// [hiddenValueSettings].
//
// A refusal prints the value of a setting only where the server's type for it
// is a number, a boolean, a span of time or an enumeration
// ([numericSettingTypes], [enumSettingTypes]), cut to
// [printedValueLength] characters. A value of every other type is withheld:
// a String, a Map or a URI can hold a credential, and on 24.10
// format_avro_schema_registry_url = 'http://user:password@host/' lists the
// password in system.settings, where 26.11 masks it.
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
// for each setting the session changes: its name, the hex of its value, the
// hex of the server's default, both of which may hold a tab or a line break,
// and its type.
const changedSettingsQuery = `SELECT concat(hex(toString(getSetting('additional_table_filters'))), '\n', ` +
	`arrayStringConcat(groupArray(concat(name, '\t', hex(value), '\t', hex(default), '\t', type)), '\n')) ` +
	`FROM system.settings WHERE changed`

// changedSetting is a setting the session changes from the server's default,
// with the value the session gives it, the server's default and the server's
// type for it.
type changedSetting struct {
	name         string
	value        string
	defaultValue string
	settingType  string
}

// tableFiltersSetting is the setting the read takes from getSetting, and
// tableFiltersType its type on both lines.
const (
	tableFiltersSetting = "additional_table_filters"
	tableFiltersType    = "Map"
)

// readChangedSettings returns the settings session changes, additional_table_filters
// first when it filters a table. A read with no row is a [*replay.SessionRefusal];
// a failed read is an error that says which setting fails it, as the
// connector's first read does ([clickhousereadfailure.Annotate]). A limit that
// stops it is named once: where the connector already named it with the URL's
// settings, which this read does not hold, the error stays as it is.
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
		return nil, fmt.Errorf("read the settings the dev session changes: %w",
			clickhousereadfailure.Annotate(err, clickhousereadfailure.UnknownURL()))
	}
	filtersHex, lines, _ := strings.Cut(text, "\n")
	filters, err := hex.DecodeString(filtersHex)
	if err != nil {
		return nil, fmt.Errorf("read the settings the dev session changes: %s: %w", tableFiltersSetting, err)
	}
	var settings []changedSetting
	if string(filters) != "{}" {
		settings = append(settings, changedSetting{
			name: tableFiltersSetting, value: string(filters), defaultValue: "{}", settingType: tableFiltersType,
		})
	}
	for line := range strings.Lines(lines) {
		fields := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		if len(fields) != 4 {
			return nil, fmt.Errorf("read the settings the dev session changes: the server listed %q", line)
		}
		value, valueErr := hex.DecodeString(fields[1])
		defaultValue, defaultErr := hex.DecodeString(fields[2])
		if valueErr != nil || defaultErr != nil {
			return nil, fmt.Errorf("read the settings the dev session changes: the server listed %q", line)
		}
		if fields[0] != tableFiltersSetting {
			settings = append(settings, changedSetting{
				name: fields[0], value: string(value), defaultValue: string(defaultValue), settingType: fields[3],
			})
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
// them, with its value where [changedSetting.printed] prints it. Otherwise it
// returns the overflow modes that cut the session's limits ([cutModes]).
//
// A replay confined to one database keeps the settings the operator chose
// from the profile ([chreplayprofile]), and its refusal names the flag that
// keeps the ones it can. A chosen setting that the session leaves at the
// server's default, or that this guard accepts by itself, needs no choice, and
// is no error. One the replay cannot keep, and a name the server has no
// setting for, are refused, all of them in one refusal. Every other replay
// refuses the choice as a whole.
func refuseChangedSettings(ctx context.Context, session replay.Session, scope replay.Scope) (map[string][]string, error) {
	settings, err := readChangedSettings(ctx, session)
	if err != nil {
		return nil, err
	}
	profile := chreplayprofile.FromContext(ctx)
	confined := !scope.Server && !scope.TrustedSQL
	if !profile.Empty() && !confined {
		return nil, &replay.SessionRefusal{Reason: profile.Option() + " keeps a setting only for a replay " +
			"the guard confines to one database: neither trust the SQL nor declare the server disposable"}
	}
	unknown, err := unknownSettings(ctx, session, profile, settings)
	if err != nil {
		return nil, err
	}
	var refused, names, rejected, retained []string
	for _, setting := range settings {
		atDefault := setting.value == setting.defaultValue && !hiddenValueSettings[setting.name]
		if atDefault || sessionSettingAllowed(setting, scope) {
			continue
		}
		if profile.Keeps(setting.name) {
			retained = append(retained, setting.printed())
			continue
		}
		names = append(names, setting.name)
		if profile.Chose(setting.name) {
			rejected = append(rejected, setting.name)
		}
		if hiddenValueSettings[setting.name] {
			refused = append(refused, setting.name+" (the server lists it and hides its value from this read)")
			continue
		}
		refused = append(refused, setting.printed())
	}
	var reasons []string
	if len(refused) != 0 {
		reasons = append(reasons, changedSettingsReason(profile, refused, rejected))
		if remedy := profile.Remedy(names); confined && remedy != "" {
			reasons = append(reasons, "where the profile sets it and is not yours to change, replay under the profile's value with "+remedy)
		}
	}
	if len(unknown) != 0 {
		reasons = append(reasons, profile.Option()+" names settings the server does not have: "+
			strings.Join(unknown, ", ")+"; check the spelling, which is the one system.settings lists")
	}
	if len(reasons) != 0 {
		return nil, &replay.SessionRefusal{Reason: strings.Join(reasons, "; ")}
	}
	profile.Report(retained)
	return cutModes(settings), nil
}

// changedSettingsReason says why the guard refuses the settings refused prints,
// and what the operator can change. rejected names those of them the operator
// chose to keep and the replay cannot.
func changedSettingsReason(profile chreplayprofile.Selection, refused, rejected []string) string {
	reason := "the dev session changes settings from the server's defaults, which the " +
		"dev URL's query string or a settings profile of the connection's user sets, not the history, and the " +
		"clickhouse replay guard runs a history only under the server's defaults, apart from settings that bound " +
		"or report the work: " + strings.Join(refused, ", ") + "; remove each from the URL, or give the dev " +
		"connection a user whose settings profile leaves it at the server's default; a history that needs one " +
		"sets it with SET or SETTINGS"
	if len(rejected) != 0 {
		reason += "; --" + chreplayprofile.Flag + " cannot retain " + strings.Join(rejected, ", ") +
			", since the replay could read or run the history differently under the profile's value"
	}
	return reason
}

// knownSettingsQuery reads, a line for each, the names of its argument, a line
// for each too, that the server has a setting for.
const knownSettingsQuery = `SELECT arrayStringConcat(groupArray(name), '\n') FROM system.settings ` +
	`WHERE has(splitByChar('\n', ?), name)`

// unknownSettings returns, quoted, the settings profile names that the server
// has none of. changed are the settings the session changes, which the server
// has, so it is asked only about the names changed does not hold: a name with
// a typing error reads the same as a setting at its default otherwise, and the
// operator would learn of it only from a refusal of the setting they meant.
func unknownSettings(
	ctx context.Context, session replay.Session, profile chreplayprofile.Selection, changed []changedSetting,
) ([]string, error) {
	listed := make([]string, len(changed))
	for i, setting := range changed {
		listed[i] = setting.name
	}
	unlisted := profile.Unlisted(listed)
	if len(unlisted) == 0 {
		return nil, nil
	}
	var text string
	if err := session.QueryRowContext(ctx, knownSettingsQuery, strings.Join(unlisted, "\n")).Scan(&text); err != nil {
		return nil, fmt.Errorf("read which settings of %s the server has: %w", profile.Option(),
			clickhousereadfailure.Annotate(err, clickhousereadfailure.UnknownURL()))
	}
	known := strings.Split(text, "\n")
	var unknown []string
	for _, name := range unlisted {
		if !slices.Contains(known, name) {
			unknown = append(unknown, strconv.Quote(name))
		}
	}
	return unknown, nil
}

// dropSizesProbe is the statement that asks the dev session whether Ptah's
// cleanup can run its drops: a read of readonly under the SETTINGS clause the
// cleanup ends each DROP with ([dropSettings]), so the precondition and the
// cleanup share one predicate, the server's. Measured on 26.11 and 24.10, the
// clause fails with code 452 where the settings profile of the connection's
// user holds a drop size with a READONLY constraint, or with a MIN constraint
// above 0, and with code 164 at readonly = 1; it runs under a value the
// server's configuration sets and under a plain value of the profile, which
// the cleanup then lifts.
func dropSizesProbe() string {
	return "SELECT toUInt64(getSetting('readonly')) " + dropSettings()
}

// settingConstraintViolation and readonlyRefusal are the codes the server
// refuses the cleanup's SETTINGS clause with on a session ([dropSizesProbe]):
// SETTING_CONSTRAINT_VIOLATION under a constraint of the settings profile, and
// READONLY at readonly = 1.
const (
	settingConstraintViolation int32 = 452
	readonlyRefusal            int32 = 164
)

// refuseFixedDropSizes refuses a session on which Ptah's cleanup cannot run
// its drops, before any statement of the replay runs. The cleanup lifts the
// limits on a dropped table's size on each DROP with the descriptor's drop
// settings, whatever the server's configuration holds; where a constraint of
// the settings profile refuses that clause on the session, a table larger
// than the limit stays behind after the replay. It refuses a read-only
// session too, which can create nothing: the replay creates its revision
// table and the history's objects. readonly = 1 refuses the clause itself
// with code 164, and readonly = 2 runs it and refuses every CREATE with that
// code.
func refuseFixedDropSizes(ctx context.Context, session replay.Session) error {
	var readonly uint64
	err := session.QueryRowContext(ctx, dropSizesProbe()).Scan(&readonly)
	var exception *clickhousedriver.Exception
	switch {
	case errors.As(err, &exception) && exception.Code == readonlyRefusal:
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the dev session is read-only (code %d: %s), and the "+
			"replay creates its revision table and the history's objects, which the server refuses in read-only "+
			"mode; leave readonly out of the dev URL and of the settings profile of the connection's user",
			exception.Code, exception.Message)}
	case errors.As(err, &exception) && exception.Code == settingConstraintViolation:
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the server refuses %s, which Ptah's cleanup ends each "+
			"DROP with, on the dev session (code %d: %s), so a table larger than the limit would stay behind after "+
			"the replay; give the dev connection a user whose settings profile lets both settings change to 0, "+
			"with no READONLY constraint and no MIN constraint above 0, and leave readonly out of the dev URL and "+
			"the profile", dropSettings(), exception.Code, exception.Message)}
	case err != nil:
		return fmt.Errorf("read whether the dev session can lift the limits on a dropped table's size: %w",
			clickhousereadfailure.Annotate(err, clickhousereadfailure.UnknownURL()))
	case readonly != 0:
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the dev session is read-only (readonly = %d), and the "+
			"replay creates its revision table and the history's objects, which the server refuses in read-only "+
			"mode with code 164; leave readonly out of the dev URL and of the settings profile of the connection's "+
			"user", readonly)}
	}
	return nil
}

// storageUUIDProbe is the statement that asks the dev session whether Ptah's
// cleanup can tell which table holds each materialized view's rows: a read
// under the clause the cleanup reads view storage with
// ([chviewstorage.Settings]), so the precondition and the cleanup share one
// predicate, the server's. Measured on 26.11 and 24.10, a constraint of the
// settings profile that forbids the value 1 refuses the clause with code 452,
// a CONST or READONLY one at 0 and a MAX 0 alike, and readonly = 1 refuses it
// with code 164.
func storageUUIDProbe() string {
	return "SELECT toUInt64(1) " + chviewstorage.Settings
}

// refuseFixedStorageUUIDSetting refuses a session on which Ptah's cleanup
// cannot ask the server which table holds a materialized view's rows, before
// any statement of the replay runs. Without the setting the cleanup knows a
// view's storage only by the name the server gave it, which a user's table can
// hold, so it refuses to drop a database where a view owns storage, and the
// replay's objects stay behind. [refuseFixedDropSizes] refuses a read-only
// session first, so its own message for code 164 is the one an operator
// sees at readonly = 1; this one answers the same code where that check did
// not run first.
func refuseFixedStorageUUIDSetting(ctx context.Context, session replay.Session) error {
	var one uint64
	err := session.QueryRowContext(ctx, storageUUIDProbe()).Scan(&one)
	var exception *clickhousedriver.Exception
	switch {
	case errors.As(err, &exception) && exception.Code == readonlyRefusal:
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the dev session may not change %s in read-only mode "+
			"(code %d: %s), and Ptah's cleanup sets it to read which table holds each materialized view's rows; "+
			"without it the cleanup after the replay refuses to drop a view that owns storage and leaves the "+
			"replay's objects behind; leave readonly out of the dev URL and of the settings profile of the "+
			"connection's user", chviewstorage.UUIDSetting, exception.Code, exception.Message)}
	case errors.As(err, &exception) && exception.Code == settingConstraintViolation:
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the server refuses %s on the dev session (code %d: %s), "+
			"and Ptah's cleanup reads with that clause which table holds each materialized view's rows; without "+
			"it the cleanup after the replay refuses to drop a view that owns storage and leaves the replay's "+
			"objects behind; give the dev connection a user whose settings profile lets %s change, with no "+
			"constraint that forbids the value 1", chviewstorage.Settings, exception.Code, exception.Message,
			chviewstorage.UUIDSetting)}
	case err != nil:
		return fmt.Errorf("read whether the dev session can set %s: %w", chviewstorage.UUIDSetting,
			clickhousereadfailure.Annotate(err, clickhousereadfailure.UnknownURL()))
	}
	return nil
}

// dropSettings is the clause the ClickHouse descriptor ends a cleanup's
// drops with.
func dropSettings() string {
	described, _ := platform.Lookup(platform.ClickHouse)
	return described.Cleanup.DropSettings
}

// printedValueLength is the most characters of a value a refusal prints.
const printedValueLength = 64

// printed is how a refusal names the setting: with its value quoted where the
// server's type for it is a number, a boolean, a span of time or an
// enumeration, cut to [printedValueLength] characters and followed by an
// ellipsis where it is longer, and with "(value withheld)" for every other
// type, a type the guard does not know included.
func (s changedSetting) printed() string {
	if !numericSettingTypes[s.settingType] && !enumSettingTypes[s.settingType] {
		return s.name + " (value withheld)"
	}
	if value := []rune(s.value); len(value) > printedValueLength {
		return fmt.Sprintf("%s = %q...", s.name, string(value[:printedValueLength]))
	}
	return fmt.Sprintf("%s = %q", s.name, s.value)
}

// enumSettingTypes are the setting types whose value is a word, or a list of
// words, from a set the server holds. Measured with `SELECT DISTINCT type FROM
// system.settings` on 26.11.2.4 and 24.10.4.191, they are every type of
// either line that is not one of [numericSettingTypes] and not String, Char,
// Map, URI or Timezone. A type a later line adds is withheld until it is
// listed here.
var enumSettingTypes = map[string]bool{
	"AggregateFunctionInputFormat": true, "AlterUpdateMode": true, "ArrowCompression": true,
	"ArrowFlightDescriptorType": true, "ArrowUnsupportedTypes": true, "CapnProtoEnumComparingMode": true,
	"DateTimeInputFormat": true, "DateTimeOutputFormat": true, "DateTimeOverflowBehavior": true,
	"DecorrelationJoinKind": true, "DeduplicateInsertMode": true, "DeduplicateInsertSelectMode": true,
	"DefaultDatabaseEngine": true, "DefaultTableEngine": true, "Dialect": true, "DistributedCacheLogMode": true,
	"DistributedCachePoolBehaviourOnLimit": true, "DistributedDDLOutputMode": true, "DistributedProductMode": true,
	"EscapingRule": true, "ExplainQueryPlanDefault": true, "FileLikeEngineDefaultPartitionStrategy": true,
	"GeoJSONUnsupportedGeometryHandling": true, "GeoToH3ArgumentOrder": true, "HashJoinLayout": true,
	"IcebergMetadataLogLevel": true, "IdentifierQuotingRule": true, "IdentifierQuotingStyle": true,
	"InputFormatColumnMatchingCaseSensitivity": true, "IntervalOutputFormat": true, "JemallocProfileFormat": true,
	"JoinAlgorithm": true, "JoinOrderAlgorithm": true, "JoinOrderConflictDetector": true, "JoinStrictness": true,
	"LightweightDeleteMode": true, "LightweightMutationProjectionMode": true, "LoadBalancing": true,
	"LocalFSReadMethod": true, "LogQueriesType": true, "LogsLevel": true, "MsgPackUUIDRepresentation": true,
	"MySQLDataTypesSupport": true, "ORCCompression": true, "ObjectStorageGranularityLevel": true,
	"OverflowMode": true, "OverflowModeGroupBy": true, "ParallelReplicasCustomKeyFilterType": true,
	"ParallelReplicasMode": true, "ParquetCompression": true, "ParquetVersion": true,
	"QueryCacheNondeterministicFunctionHandling": true, "QueryCacheSystemTableHandling": true,
	"QueryResultCacheNondeterministicFunctionHandling": true, "QueryResultCacheSystemTableHandling": true,
	"S3UriStyle": true, "SQLSecurityType": true, "SchemaInferenceMode": true, "SetOperationMode": true,
	"ShortCircuitFunctionEvaluation": true, "SkipUnavailableShardsMode": true, "SnappyMode": true,
	"StreamingHandleErrorMode": true, "TextIndexPostingListApplyMode": true,
	"TextIndexPostingsIntersectionAlgorithm": true, "TotalsMode": true, "TransactionsWaitCSNMode": true,
	"UniqueKeyProbeImplementation": true, "UpdateParallelMode": true, "VectorSearchFilterStrategy": true,
}
