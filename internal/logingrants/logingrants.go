// Package logingrants writes the notes a command prints when a description it
// makes from a read leaves out grants: those to logins, and those on a name
// prefix. A MySQL or MariaDB read
// reads the grants to logins on host % ([ptah.run/catalog.Grant.Login]) for
// the revoke cover check and for convergence, and a description declares no
// login, so `ptah db read`, `ptah migrations checkpoint` and the compatibility
// inspect leave those grants out. Without the note the output reads as if
// no login held anything. A ClickHouse grant on every table whose name begins
// with a prefix ([ptah.run/catalog.Grant.Wildcard]) has no spelling in a
// declaration, and is left out and named the same way.
package logingrants

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/clickhouserbac"
)

// Report writes one note naming how many grants to logins schema holds and
// the logins, sorted, and one naming each wildcard grant it holds, sorted. It
// writes nothing for a kind schema holds none of.
//
// w may be nil, which is how the read surfaces spell "no diagnostics
// stream". Write errors are dropped: a diagnostic that fails to print must
// not fail a read that succeeded.
func Report(w io.Writer, schema *catalog.Database) {
	if w == nil || schema == nil {
		return
	}
	reportWildcards(w, schema.Grants)
	var logins []string
	count := 0
	for _, grant := range schema.Grants {
		if grant.Login {
			count++
			logins = append(logins, grant.Role)
		}
	}
	if count == 0 {
		return
	}
	slices.Sort(logins)
	logins = slices.Compact(logins)
	noun := "grants"
	if count == 1 {
		noun = "grant"
	}
	_, _ = fmt.Fprintf(w, "note: grants to logins are not captured, since no statement here creates a login: %d %s to %s\n",
		count, noun, strings.Join(logins, ", "))
}

// reportWildcards writes the note on the wildcard grants among grants.
func reportWildcards(w io.Writer, grants []catalog.Grant) {
	var wildcards []string
	for _, grant := range grants {
		if grant.Wildcard && !grant.IsPartialRevoke {
			wildcards = append(wildcards, fmt.Sprintf("%s on %s to %s", grant.Privilege, clickhouserbac.DescribeLive(grant), grant.Role))
		}
	}
	if len(wildcards) == 0 {
		return
	}
	slices.Sort(wildcards)
	_, _ = fmt.Fprintf(w, "note: wildcard grants are not captured, since a declaration names one table or one database: %s\n",
		strings.Join(wildcards, ", "))
}
