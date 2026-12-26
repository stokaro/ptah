package sqlserver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	mssql "github.com/microsoft/go-mssqldb"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/sqlserverbatch"
)

// transactionMark marks a transaction with a row of a temporary table: the row
// stays on the session exactly when that transaction is committed.
//
// Measured on SQL Server 2022: the table needs no permission, NOCOUNT and
// XACT_ABORT do not change the answers, and the row goes with every rollback, the
// server's own included.
type transactionMark struct{}

// placeMark creates the table once for a session and adds the row. It takes no
// argument, because a temporary table that a batch with arguments creates ends
// with that batch.
const placeMark = `IF OBJECT_ID(N'tempdb..#ptah_transaction') IS NULL CREATE TABLE #ptah_transaction (id BIGINT NOT NULL);
INSERT INTO #ptah_transaction (id) VALUES (CURRENT_TRANSACTION_ID());
SELECT CURRENT_TRANSACTION_ID();`

func (transactionMark) Place(ctx context.Context, tx migratorext.Queryer) (string, error) {
	var id int64
	if err := tx.QueryRowContext(ctx, placeMark).Scan(&id); err != nil {
		return "", fmt.Errorf("mark the transaction of the migration: %w", err)
	}
	return strconv.FormatInt(id, 10), nil
}

// Holds is false once the transaction ended, because the driver then refuses a
// query until the rollback.
func (transactionMark) Holds(ctx context.Context, tx migratorext.Queryer, mark string) bool {
	var id int64
	err := tx.QueryRowContext(ctx, "SELECT CURRENT_TRANSACTION_ID()").Scan(&id)
	return err == nil && strconv.FormatInt(id, 10) == mark
}

const readMark = `IF OBJECT_ID(N'tempdb..#ptah_transaction') IS NULL SELECT 0
ELSE SELECT COUNT(*) FROM #ptah_transaction WHERE id = ?`

// committed reports whether the row of mark is on session. It asks after the
// rollback, so the row is there only when something committed it.
func committed(ctx context.Context, session migratorext.Queryer, mark string) bool {
	var rows int
	err := session.QueryRowContext(ctx, sqlutil.Rebind(platform.SQLServer, readMark), mark).Scan(&rows)
	return err == nil && rows > 0
}

// survivors reads what stays of a body whose transaction a statement can end.
type survivors struct{}

// The errors of a statement that ended the transaction around it: a procedure
// that returned with another number of open transactions than it was called
// with, and a trigger that left none.
const (
	transactionCount = 266
	endedInTrigger   = 3609
)

// Kept says that a rollback took the whole body where that is known: the
// transaction of the body was open until the rollback, or the server ended it
// and no code was there to go on.
//
// Once a procedure or a trigger ran COMMIT, or ran ROLLBACK and wrote after it,
// some of its rows stay and the rollback reports no error. The row of the mark
// proves a COMMIT. Nothing proves that code wrote after its own ROLLBACK, so
// what such code left is not known either.
func (survivors) Kept(ctx context.Context, _ migratorext.Queryer, evidence migratorext.RollbackEvidence) (kept int, known bool) {
	if evidence.MarkHolds {
		return 0, true
	}
	if evidence.SessionKnown && evidence.Mark != "" && committed(ctx, evidence.Session, evidence.Mark) {
		return 0, false
	}
	return 0, !otherCodeRan(evidence)
}

// otherCodeRan reports whether a statement of the body ran code of the database,
// or an answer comes from such code. An error names the procedure or the trigger
// that raised it.
func otherCodeRan(evidence migratorext.RollbackEvidence) bool {
	statements := slices.Concat(evidence.Ran, evidence.Unanswered)
	if evidence.Refused != "" {
		statements = append(statements, evidence.Refused)
	}
	if evidence.Unread || slices.ContainsFunc(statements, sqlserverbatch.RunsOtherCode) {
		return true
	}
	answer, ok := errors.AsType[mssql.Error](evidence.Failure)
	if !ok {
		return false
	}
	return slices.ContainsFunc(slices.Concat([]mssql.Error{answer}, answer.All), func(one mssql.Error) bool {
		return one.Number == transactionCount || one.Number == endedInTrigger ||
			one.ProcName != "" && !sqlserverbatch.Describes(strings.Split(one.ProcName, "."))
	})
}
