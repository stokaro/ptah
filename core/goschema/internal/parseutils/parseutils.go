// Package parseutils implements the low-level annotation text parsing shared by
// goschema: splitting key="value" comment options into maps and extracting
// platform-specific override groups.
package parseutils

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/descriptortable"
)

// propertyShortcutDialects names the dialects whose descriptor reads the
// `engine` shortcut. A schema's every table and field directive asks, so the
// names are derived once per registry rather than from a copy of every
// descriptor on each call.
var propertyShortcutDialects = descriptortable.NewIndex(func(dialects []descriptor.Dialect) []string {
	var names []string
	for _, described := range dialects {
		if described.Conversion.PropertyShortcuts {
			names = append(names, described.Name)
		}
	}
	return names
})

// ParsePlatformSpecific returns a table or field directive's platform
// overrides: the `engine` shortcut, for every dialect whose descriptor reads
// it (descriptor.Conversion.PropertyShortcuts: MySQL and MariaDB), then every
// `platform.<dialect>.<key>` attribute, which takes precedence.
//
// A plain `comment` is the comment of the table or the column on every
// engine, which the directive's Comment carries, and no property of one. A
// MySQL-family plan writes that comment where no `platform.mysql.comment`
// states another, so copying it here would change nothing there, and an
// engine whose provider receives no platform properties would refuse the
// copy.
func ParsePlatformSpecific(kv map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string)
	if engine := kv["engine"]; engine != "" {
		for _, dialect := range propertyShortcutDialects.Get() {
			out[dialect] = map[string]string{"engine": engine}
		}
	}

	addPlatformAttributes(out, kv)
	return out
}

// ParsePlatformProperties returns only the `platform.<dialect>.<key>`
// attributes of a directive, grouped by dialect, and nil when it has none. A
// directive whose common attributes carry no platform meaning uses it, so an
// index's `comment` stays the index comment rather than becoming a MySQL
// property no owner claims.
func ParsePlatformProperties(kv map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string)
	addPlatformAttributes(out, kv)
	if len(out) == 0 {
		return nil
	}
	return out
}

func addPlatformAttributes(out map[string]map[string]string, kv map[string]string) {
	for k, v := range kv {
		if !annotationmeta.IsPlatformAttribute(k) {
			continue
		}
		parts := strings.SplitN(k, ".", 3)
		dialect := parts[1]
		key := parts[2]
		if out[dialect] == nil {
			out[dialect] = make(map[string]string)
		}
		out[dialect][key] = v
	}
}
