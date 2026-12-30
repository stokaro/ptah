package annotationparse

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/annotationmeta"
)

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
	for _, match := range attrRe.FindAllStringSubmatch(comment, -1) {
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
	bare := withoutDirectiveName(attrRe.ReplaceAllString(comment, ""))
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
