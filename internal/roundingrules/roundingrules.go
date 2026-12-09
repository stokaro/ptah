// Package roundingrules holds the rounding conditions an executable provider
// states for each engine it serves (contract 26.5, engine.rounding): the
// conditions a plan reads a table with before a column type change that the
// server applies without an error but that rounds or cuts a value. A built-in
// dialect states them in its descriptor ([descriptor.Rounding]); a provider's
// engine has no descriptor, so internal/providerhost declares them here while
// the provider is selected. [Of] answers both, so the comparison and
// internal/roundingscan read a provider's engine as they read a built-in one.
package roundingrules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"unicode"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
)

// ErrInvalid reports rounding conditions [Declare] refuses.
var ErrInvalid = errors.New("invalid rounding conditions")

// declared holds each engine's conditions, keyed by the engine's name in lower
// case. A value is a *declaration.
var declared sync.Map

type declaration struct{ rules descriptor.Rounding }

// Declare registers rules as the rounding conditions of the engine named by
// each of names, and returns the function that ends the registration. The
// release is safe to call more than once.
//
// It refuses, with an error wrapping [ErrInvalid]: a name the process registry
// describes, since a built-in dialect's conditions are its descriptor's; an
// empty name; rules that state no condition, which would read as an engine
// that refuses such a conversion itself and let the server round every value
// unread; a condition, a spelling or a name that is not one line of printable
// text, since a condition is written into a migration file's check directive;
// and rules [descriptor.Rounding.Validate] refuses. A name another
// registration holds with equal rules keeps that registration, which its own
// release ends; one it holds with other rules refuses the whole declaration.
func Declare(rules descriptor.Rounding, names ...string) (func(), error) {
	if err := check(rules); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(names))
	for _, name := range names {
		key := strings.ToLower(strings.TrimSpace(name))
		if key == "" {
			return nil, fmt.Errorf("%w: they need an engine name", ErrInvalid)
		}
		if _, described := platform.Lookup(key); described {
			return nil, fmt.Errorf("%w: %s is a dialect Ptah describes, whose descriptor states its conditions", ErrInvalid, key)
		}
		keys = append(keys, key)
	}
	entry := &declaration{rules: rules}
	var stored []string
	release := func() {
		for _, key := range stored {
			declared.CompareAndDelete(key, entry)
		}
	}
	for _, key := range keys {
		existing, loaded := declared.LoadOrStore(key, entry)
		if !loaded {
			stored = append(stored, key)
			continue
		}
		if !equal(existing.(*declaration).rules, rules) {
			release()
			return nil, fmt.Errorf("%w: %s is registered with other rounding conditions", ErrInvalid, key)
		}
	}
	return release, nil
}

// Lookup returns the conditions a provider declared for dialect, compared
// without regard to case or surrounding space, and whether any are declared.
// The caller only reads them.
func Lookup(dialect string) (descriptor.Rounding, bool) {
	entry, found := declared.Load(strings.ToLower(strings.TrimSpace(dialect)))
	if !found {
		return descriptor.Rounding{}, false
	}
	return entry.(*declaration).rules, true
}

// Of returns the rounding conditions of dialect and whether anything states
// them: the descriptor of a dialect the process registry describes, whose zero
// value says the engine refuses such a conversion itself, or else the
// conditions the provider of the engine declared ([Lookup]). False means
// nothing reads the values of such a change on dialect.
func Of(dialect string) (descriptor.Rounding, bool) {
	if described, found := platform.Lookup(dialect); found {
		return described.Rounding, true
	}
	return Lookup(dialect)
}

// check refuses rules a provider may not declare; see [Declare].
func check(rules descriptor.Rounding) error {
	conditions := []string{rules.Decimal, rules.Temporal, rules.RoundTrip, rules.Arrays}
	if !slices.ContainsFunc(conditions, func(condition string) bool { return condition != "" }) {
		return fmt.Errorf("%w: they state no condition", ErrInvalid)
	}
	texts := slices.Concat(conditions, []string{rules.TimeAndNumber}, rules.Wrappers, rules.Composites, rules.BuiltIns, rules.CatalogNames)
	for _, spellings := range []map[string]string{rules.CastTypes, rules.Domains, rules.Synonyms, rules.Readings} {
		for _, name := range slices.Sorted(maps.Keys(spellings)) {
			texts = append(texts, name, spellings[name])
		}
	}
	for _, text := range texts {
		if strings.ContainsFunc(text, func(r rune) bool { return !unicode.IsPrint(r) && r != ' ' }) {
			return fmt.Errorf("%w: %q is not one line of printable text", ErrInvalid, text)
		}
	}
	if err := rules.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return nil
}

// equal reports whether two sets of conditions state the same thing.
func equal(a, b descriptor.Rounding) bool {
	return a.Decimal == b.Decimal && a.Temporal == b.Temporal && a.RoundTrip == b.RoundTrip && a.TimeAndNumber == b.TimeAndNumber &&
		a.Arrays == b.Arrays &&
		maps.Equal(a.CastTypes, b.CastTypes) && maps.Equal(a.Domains, b.Domains) && maps.Equal(a.Synonyms, b.Synonyms) &&
		maps.Equal(a.Readings, b.Readings) && slices.Equal(a.Wrappers, b.Wrappers) && slices.Equal(a.Composites, b.Composites) &&
		slices.Equal(a.BuiltIns, b.BuiltIns) && slices.Equal(a.CatalogNames, b.CatalogNames)
}
