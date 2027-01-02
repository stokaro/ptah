package clickhouse

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/internal/chddl"
	"ptah.run/internal/readscope"
)

// readServerWideObjects adds the objects the server keeps beside its databases to
// schema, each kind where the run reads it. Every release Ptah supports has both
// kinds. A server whose version the capability ladder cannot read, or that gave
// none, is not asked, and both kinds stay not inspected, as its workload entities
// do; see [Reader.readWorkloadEntityState].
func (r *Reader) readServerWideObjects(ctx context.Context, schema *catalog.Database) error {
	if !capability.ResolveServerVersion(platform.ClickHouse, r.version).Recognized {
		return nil
	}
	if readscope.Needs(ctx, readscope.Owned(chprofile.Kind)) {
		if err := r.readSettingsProfiles(ctx, schema); err != nil {
			return err
		}
	}
	if readscope.Needs(ctx, readscope.Owned(chcollection.Kind)) {
		return r.readNamedCollections(ctx, schema)
	}
	return nil
}

// usersXML is the access storage of the server's users configuration file,
// whose objects no statement changes.
const usersXML = "users_xml"

// readSettingsProfiles adds the settings profiles SQL statements created, and a
// coverage record for each the users configuration file defines.
//
// Two catalogs hold a profile: system.settings_profiles its name, its storage and
// whom it applies to, and system.settings_profile_elements its settings and the
// profiles it inherits, in order. An account without SELECT on both gets code
// 497, and leaves the profiles not inspected, so a declared profile is undecided
// rather than created.
func (r *Reader) readSettingsProfiles(ctx context.Context, schema *catalog.Database) error {
	listed, err := r.listSettingsProfiles(ctx)
	if isAccessDenied(err) {
		return leaveSettingsProfilesUninspected(schema, "the account may not read system.settings_profiles")
	}
	if err != nil {
		return fmt.Errorf("clickhouse: read system.settings_profiles: %w", err)
	}
	err = r.readProfileElements(ctx, listed)
	if isAccessDenied(err) {
		return leaveSettingsProfilesUninspected(schema, "the account may not read system.settings_profile_elements")
	}
	if err != nil {
		return fmt.Errorf("clickhouse: read system.settings_profile_elements: %w", err)
	}
	var objects []schemaext.Object
	var unread []schemaext.SubjectCoverage
	for _, profile := range listed {
		ref := chprofile.Ref(profile.name)
		if profile.storage == usersXML {
			unread = append(unread, schemaext.SubjectCoverage{Kind: chprofile.Kind, Subject: ref, Knowledge: chprofile.Configured(profile.storage)})
			continue
		}
		if readscope.LeaveOut(ctx, ref) {
			continue
		}
		object, err := chprofile.ObservedObject(profile.name, &profile.held)
		if err != nil {
			return fmt.Errorf("clickhouse: read settings profile %q: %w", profile.name, err)
		}
		objects = append(objects, object)
	}
	known, err := chprofile.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, unread)
	if err != nil {
		return err
	}
	return addServerObjects(schema, objects, known)
}

type listedProfile struct {
	name, storage string
	held          chprofile.Observed
}

// listSettingsProfiles lists the profiles of the server with whom each applies
// to, in name order.
func (r *Reader) listSettingsProfiles(ctx context.Context) ([]*listedProfile, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT name, storage, apply_to_all, apply_to_list, apply_to_except FROM system.settings_profiles ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var listed []*listedProfile
	for rows.Next() {
		profile := &listedProfile{}
		var all uint8
		if err := rows.Scan(&profile.name, &profile.storage, &all, &profile.held.To.Names, &profile.held.To.Except); err != nil {
			return nil, err
		}
		profile.held.To.All = all != 0
		listed = append(listed, profile)
	}
	return listed, rows.Err()
}

// readProfileElements adds to each profile of listed its settings and the
// profiles it inherits.
func (r *Reader) readProfileElements(ctx context.Context, listed []*listedProfile) error {
	profiles := make(map[string]*chprofile.Observed, len(listed))
	for _, profile := range listed {
		profiles[profile.name] = &profile.held
	}
	rows, err := r.db.QueryContext(ctx, `SELECT ifNull(e.profile_name, ''), ifNull(e.inherit_profile, ''), ifNull(e.setting_name, ''), `+
		`e.value, e.min, e.max, ifNull(toString(e.writability), ''), s.type `+
		`FROM system.settings_profile_elements AS e LEFT JOIN system.settings AS s ON s.name = e.setting_name `+
		`WHERE e.profile_name IS NOT NULL ORDER BY e.profile_name, e.index`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var profile, inherited, name, writability string
		var value, minimum, maximum, settingType sql.NullString
		if err := rows.Scan(&profile, &inherited, &name, &value, &minimum, &maximum, &writability, &settingType); err != nil {
			return err
		}
		held, found := profiles[profile]
		switch {
		case !found:
		case inherited != "":
			held.Inherit = append(held.Inherit, inherited)
			held.InheritLast = held.InheritLast || len(held.Settings) > 0
		default:
			addSetting(held, chprofile.Setting{Name: name, Value: settingLiteral(value, settingType.String), Min: settingLiteral(minimum, settingType.String),
				Max: settingLiteral(maximum, settingType.String), Writability: chprofile.Writability(writability)})
		}
	}
	return rows.Err()
}

// addSetting adds one element of a profile. ClickHouse 24.10 keeps a setting a
// statement repeated as often as it was written, and the last part of each kind
// is the one in effect.
func addSetting(held *chprofile.Observed, setting chprofile.Setting) {
	for i := range held.Settings {
		if merged := &held.Settings[i]; merged.Name == setting.Name {
			merged.Value, merged.Min, merged.Max = cmp.Or(setting.Value, merged.Value), cmp.Or(setting.Min, merged.Min), cmp.Or(setting.Max, merged.Max)
			merged.Writability = cmp.Or(setting.Writability, merged.Writability)
			return
		}
	}
	held.Settings = append(held.Settings, setting)
}

// customLiteral is how the catalog writes the value of a setting the server does
// not define, such as SQL_tenant: its type, an underscore and the number. A
// string stands there in quotes.
var customLiteral = regexp.MustCompile(`^(?:U?Int64|Float64|Bool)_(-?[0-9.e+-]+)$`)

// settingLiteral is the SQL literal of a value the catalog holds as text, for a
// setting of settingType, which is empty for one the server does not define.
func settingLiteral(text sql.NullString, settingType string) string {
	switch {
	case !text.Valid:
		return ""
	case settingType == "Bool":
		return strconv.FormatBool(text.String != "0" && text.String != "false")
	case settingType == "String":
		return chddl.QuoteText(text.String)
	case settingType != "":
		return chddl.Value(text.String)
	}
	if custom := customLiteral.FindStringSubmatch(text.String); custom != nil {
		return custom[1]
	}
	if _, quoted := chddl.Text(text.String); quoted {
		return text.String
	}
	return chddl.QuoteText(text.String)
}

// leaveSettingsProfilesUninspected records in schema that the account could not
// read the profiles, for reason; see [leaveWorkloadEntitiesUninspected].
func leaveSettingsProfilesUninspected(schema *catalog.Database, reason string) error {
	schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(chprofile.NotDescribed))
	known, err := chprofile.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Uninspected, Reason: reason}, nil)
	if err != nil {
		return err
	}
	return addServerObjects(schema, nil, known)
}

// addServerObjects adds the objects of one kind and what the read knows of it.
func addServerObjects(schema *catalog.Database, objects []schemaext.Object, known schemaext.Coverage) error {
	read, err := schemaext.NewObjects(objects...)
	if err != nil {
		return err
	}
	if schema.FeatureObjects, err = schema.FeatureObjects.Merge(read); err != nil {
		return err
	}
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known)
	return err
}
