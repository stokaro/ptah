// Package crdbast defines owned CockroachDB operations for common AST
// extension envelopes. Its versioned payloads carry data without rendering or
// I/O.
package crdbast

import (
	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbdiff"
)

// AlterRowTTLKind identifies an in-place change to a table's row-level TTL.
const AlterRowTTLKind schemaext.Kind = "ptah.run/cockroachdb/alter-row-ttl"

// AlterRowTTL retains the complete transition, so the statements it lowers to
// are a function of the two states alone: `RESET (ttl)` for a removal, and
// otherwise `SET` of every parameter the new policy names followed by `RESET`
// of the parameters it stops naming.
type AlterRowTTL struct {
	Change crdbdiff.RowTTL `json:"change"`
}

// Kind returns the stable operation identity.
func (*AlterRowTTL) Kind() schemaext.Kind { return AlterRowTTLKind }

// CloneExtension returns independent operands; a nil receiver remains typed nil.
func (v *AlterRowTTL) CloneExtension() ast.ExtensionPayload {
	if v == nil {
		return (*AlterRowTTL)(nil)
	}
	return &AlterRowTTL{Change: *v.Change.CloneChange().(*crdbdiff.RowTTL)}
}

// Reasons a row-level TTL change gives.
const (
	expiresRowsReason = "the TTL job deletes the rows already past their time under the new expiry on its next run, and restoring a prior policy does not recover them"
	removedTTLReason  = "without a row-level TTL every row is kept, including the rows already past their time, and no job deletes them"
	keepsExpiryReason = "the change puts no row past its time: ttl_expire_after applies to rows as they are written, a new one gives the rows the table holds its full interval, and the other parameters set when and how the job deletes"
)

// Effect reports what the change does to the rows the table holds. Which rows
// have expired is decided by ttl_expiration_expression when the policy names
// one, and otherwise by the hidden crdb_internal_expiration column that
// ttl_expire_after fills when a row is written. Measured on CockroachDB
// v26.4.2:
//
//   - An expression that is set or changed is evaluated over the rows the
//     table holds, and the next run of the TTL job deletes every row it puts
//     in the past, so the change is destructive.
//   - An expression removed while ttl_expire_after stays hands the decision to
//     the column, whose stored values can already be in the past, so that
//     change is destructive too.
//   - A ttl_expire_after that is set fills the column with the full interval
//     from the statement for every row, and one that changes leaves the stored
//     values alone, so neither puts a row past its time.
//
// A removed policy keeps every row. The remaining parameters set when and how
// fast the job deletes, not which rows have expired. Every change other than
// a destructive one is behavioral. An invalid change reports no effect.
func (v *AlterRowTTL) Effect() schemaext.Effect {
	if v == nil || crdbdiff.Validate(&v.Change) != nil {
		return schemaext.Effect{}
	}
	before, after := v.Change.Before, v.Change.After
	switch {
	case after == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: removedTTLReason}
	case after.Policy.ExpirationExpression != "" && (before == nil || before.Policy.ExpirationExpression != after.Policy.ExpirationExpression),
		after.Policy.ExpirationExpression == "" && before != nil && before.Policy.ExpirationExpression != "" && before.Policy.ExpireAfter != "":
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: expiresRowsReason}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: keepsExpiryReason}
	}
}
