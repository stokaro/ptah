package postgres

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/planner/columnchange"
)

// WithLockPolicies returns a planner that limits exclusive locks during
// PostgreSQL column validation and materialized view replacement.
func (p *Planner) WithLockPolicies(notNull, materialized bool) *Planner {
	cp := *p
	if p.targetDialect() == DialectName {
		cp.notNullLockSafe = notNull && p.capabilities().Has(capability.AddConstraintNotValid)
		cp.materializedLockSafe = materialized
	}
	return &cp
}

// temporaryName stays within PostgreSQL's identifier limit even for names
// at that limit. A collision stops CREATE before anything can be dropped.
func temporaryName(kind, name string) string {
	digest := sha256.Sum256([]byte(name))
	return fmt.Sprintf("ptah_%s_%x", kind, digest[:10])
}

func (p *Planner) notNullProof(table difftypes.TableDiff, column difftypes.ColumnDiff, removed difftypes.ConstraintRemovals, semantics identifier.Semantics) string {
	if !p.notNullLockSafe || !columnchange.WasTrue(column.Changes["nullable"]) || column.Desired.Nullable {
		return ""
	}
	for _, check := range table.Current.Constraints {
		if check.CheckClause == nil || check.NotValid || !provesNotNull(*check.CheckClause, column.ColumnName) {
			continue
		}
		// A namesake on another table cannot invalidate this proof.
		proof := difftypes.ConstraintIdentityFor(semantics, table.TableName, check.Name)
		if !slices.ContainsFunc(removed, func(drop difftypes.ConstraintRemovalInfo) bool {
			return difftypes.ConstraintIdentityFor(semantics, drop.TableName, drop.Name) == proof
		}) {
			return ""
		}
	}
	return temporaryName("not_null", column.ColumnName)
}

func provesNotNull(clause, column string) bool {
	w := lintscan.Words(clause, lintscan.ForDialect(DialectName))
	if len(w) > 0 && w[0] == "CHECK" {
		w = w[1:]
	}
	for len(w) >= 2 && w[0] == "(" && w[len(w)-1] == ")" {
		w = w[1 : len(w)-1]
	}
	if len(w) != 4 || w[1] != "IS" || w[2] != "NOT" || w[3] != "NULL" {
		return false
	}
	if strings.HasPrefix(w[0], `"`) {
		return w[0] == `"`+strings.ReplaceAll(column, `"`, `""`)+`"`
	}
	return strings.ToLower(w[0]) == column
}
