// Package parseutils implements the low-level annotation text parsing shared by
// goschema: splitting key="value" comment options into maps and extracting
// platform-specific override groups.
package parseutils

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/descriptortable"
)

var keyValuePairRe = regexp.MustCompile(`(\w+(?:\.\w+)*)=("(?:\\.|[^"\\])*"|[^\s]+)`)
var bareWordRe = regexp.MustCompile(`\b(\w+(?:\.\w+)*)\b`)

// KeyValueParser splits annotation comment options into maps. It reads the
// directives of one catalog: which attributes a directive declares, which it
// declares as bare booleans, and which it retires.
type KeyValueParser struct {
	catalog annotationmeta.Catalog
}

// NewKeyValueParser returns a parser for the directives of catalog.
func NewKeyValueParser(catalog annotationmeta.Catalog) KeyValueParser {
	return KeyValueParser{catalog: catalog}
}

// AttributeError identifies an attribute whose value cannot be read.
type AttributeError struct {
	Directive string
	Attribute string
	reason    string
}

func (e *AttributeError) Error() string {
	return fmt.Sprintf("%s on //%s %s", e.Attribute, e.Directive, e.reason)
}

func readValue(value string) (string, error) {
	if strings.HasPrefix(value, "'") {
		return "", fmt.Errorf("uses single quotes, use double quotes")
	}
	if !strings.HasPrefix(value, `"`) {
		return value, nil
	}
	v, err := strconv.Unquote(value)
	if err != nil {
		return "", fmt.Errorf(`needs a valid double-quoted Go string (write \\d for a literal \d)`)
	}
	return v, nil
}

// ParseKeyValueComment reads each attribute once. A bare boolean means true.
// Unknown and retired attributes reach validation for a specific diagnostic.
func (p KeyValueParser) ParseKeyValueComment(comment string) (map[string]string, error) {
	result := make(map[string]string)
	directive, matched := p.catalog.MatchCommentDirective(comment)
	invalid := func(key, reason string) error {
		return &AttributeError{Directive: directive.Name, Attribute: key, reason: reason}
	}
	for _, match := range keyValuePairRe.FindAllStringSubmatch(comment, -1) {
		key := match[1]
		if _, exists := result[key]; exists {
			return nil, invalid(key, "is repeated")
		}
		value, err := readValue(match[2])
		if err != nil {
			return nil, invalid(key, err.Error())
		}
		result[key] = value
	}
	bare := withoutDirectiveName(keyValuePairRe.ReplaceAllString(comment, ""))
	for _, match := range bareWordRe.FindAllStringSubmatch(bare, -1) {
		word := match[1]
		if matched && p.takesValue(directive.Name, word) {
			return nil, invalid(word, fmt.Sprintf("takes a value and is written bare; write %s=\"...\"", word))
		}
		if _, exists := result[word]; exists {
			return nil, invalid(word, "is repeated")
		}
		result[word] = "true"
	}
	return result, nil
}

// takesValue reports whether word names an attribute of directive that is
// written with a value: one the directive accepts, a platform override
// included, that is neither declared a bare boolean nor retired. A retired
// attribute is read as true for the reason an unknown one is: it has to reach
// validation to be refused with its reason.
func (p KeyValueParser) takesValue(directive, word string) bool {
	if !p.catalog.AllowsAttribute(directive, word) {
		return false
	}
	if _, retired := p.catalog.RetiredAttribute(directive, word); retired {
		return false
	}
	declared, ok := p.catalog.Attribute(directive, word)
	return !ok || !declared.Boolean
}

// withoutDirectiveName drops the directive's own name from a comment, so a word
// of the name is never read as a bare attribute. A directive of an owner may be
// named with any word, `index` included, which is also an attribute name.
func withoutDirectiveName(comment string) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(comment), "//"))
	if !strings.HasPrefix(trimmed, "ptah:") {
		return comment
	}
	end := strings.IndexAny(trimmed, " \t")
	if end < 0 {
		return ""
	}
	return trimmed[end:]
}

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
