package chrefresh

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/sqlident"
)

// Canonical returns spec in the form the server stores, or an error naming what
// the server would have refused.
//
// The intervals are canonicalized ([CanonicalInterval]) and the dependencies
// are qualified with schema, because those are the two values the server
// rewrites: a comparison against what it stored has to start from the same
// place or a synchronized view reads as drifted forever.
func Canonical(spec *chschema.Schedule, schema string) (*chschema.Schedule, error) {
	if spec == nil {
		return nil, nil
	}
	mode := strings.ToUpper(strings.TrimSpace(spec.Mode))
	if mode != chschema.RefreshEvery && mode != chschema.RefreshAfter {
		return nil, fmt.Errorf("refresh mode %q: expected %s or %s", spec.Mode, chschema.RefreshEvery, chschema.RefreshAfter)
	}

	interval, err := CanonicalInterval(spec.Interval)
	if err != nil {
		return nil, err
	}
	canonical := &chschema.Schedule{
		Mode:     mode,
		Interval: interval,
		Append:   spec.Append,
	}

	if strings.TrimSpace(spec.Offset) != "" {
		// Measured: `AFTER 1 HOUR OFFSET 5 MINUTE` is a syntax error, so the
		// combination is refused here rather than sent.
		if mode != chschema.RefreshEvery {
			return nil, fmt.Errorf("refresh OFFSET belongs to %s and this schedule is %s", chschema.RefreshEvery, mode)
		}
		canonical.Offset, err = CanonicalInterval(spec.Offset)
		if err != nil {
			return nil, fmt.Errorf("refresh OFFSET: %w", err)
		}
	}
	if strings.TrimSpace(spec.Randomize) != "" {
		canonical.Randomize, err = CanonicalInterval(spec.Randomize)
		if err != nil {
			return nil, fmt.Errorf("refresh RANDOMIZE FOR: %w", err)
		}
	}
	canonical.DependsOn = qualifyDependencies(spec.DependsOn, schema)
	return canonical, nil
}

// qualifyDependencies spells every dependency with its schema, which is how the
// server stores one: measured, `DEPENDS ON mv_every` reads back as
// `DEPENDS ON ptah_test.mv_every`. A name the server prints in backquotes, such
// as the database my-app, is quoted, so two spellings of one view compare
// equal.
//
// A dependency that already names a schema keeps it, so a view may depend on
// one in another database. An empty schema leaves every dependency as written.
func qualifyDependencies(dependencies []string, schema string) []string {
	if len(dependencies) == 0 {
		return nil
	}
	qualified := make([]string, 0, len(dependencies))
	for _, dependency := range dependencies {
		trimmed := strings.TrimSpace(dependency)
		if trimmed == "" {
			continue
		}
		if schema != "" {
			database, view, found := SplitDependency(trimmed)
			if !found {
				database = sqlident.Quote(platform.ClickHouse, schema)
			}
			trimmed = chcolumn.ComparableIdentifier(database) + "." + chcolumn.ComparableIdentifier(view)
		}
		qualified = append(qualified, trimmed)
	}
	if len(qualified) == 0 {
		return nil
	}
	return qualified
}

// SplitDependency splits a written dependency at its first dot outside
// backquotes and double quotes into the database it names and the view, each as
// written. found is false for one that names no database. Inside a quoted part
// a backslash escapes the next character, as the server writes it.
func SplitDependency(written string) (database, view string, found bool) {
	var quote byte
	for i := 0; i < len(written); i++ {
		switch c := written[i]; {
		case quote != 0 && c == '\\':
			i++
		case quote != 0 && c == quote:
			quote = 0
		case quote == 0 && (c == '`' || c == '"'):
			quote = c
		case quote == 0 && c == '.':
			return written[:i], written[i+1:], true
		}
	}
	return "", written, false
}
