package sqlserver

import (
	"context"
	"database/sql"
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
	err := tx.QueryRowContext(ctx, placeMark).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("mark the transaction of the migration: the session returns no rows, "+
			"for example after SET NOEXEC ON in an earlier file: %w", err)
	}
	if err != nil {
		return "", fmt.Errorf("mark the transaction of the migration: %w", err)
	}
	return strconv.FormatInt(id, 10), nil
}

// State reads the ID of the transaction the session is in. Once the server ended
// the transaction, the driver refuses a query until the rollback.
func (transactionMark) State(ctx context.Context, tx migratorext.Queryer, mark string) migratorext.MarkState {
	var id int64
	switch err := tx.QueryRowContext(ctx, "SELECT CURRENT_TRANSACTION_ID()").Scan(&id); {
	case err != nil:
		return migratorext.MarkUnread
	case strconv.FormatInt(id, 10) == mark:
		return migratorext.MarkHeld
	default:
		return migratorext.MarkReplaced
	}
}

// AskAfter is true for a statement that runs other code. Every query sets
// @@ROWCOUNT and @@ERROR, so the question is left out where a later statement of
// the file reads one of them. The next statement can also read them in a body
// the file does not show, so a statement that runs other code itself is not
// asked about in advance: the question after it covers both.
func (transactionMark) AskAfter(statement string, later []string) bool {
	if len(later) > 0 && sqlserverbatch.RunsOtherCode(later[0]) {
		return false
	}
	return sqlserverbatch.RunsOtherCode(statement) && !slices.ContainsFunc(later, sqlserverbatch.ReadsLastResult)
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
// proves a COMMIT, and a session in another transaction proves that such code
// began it. Nothing proves that code wrote after its own ROLLBACK, so what such
// code left is not known either.
func (survivors) Kept(ctx context.Context, _ migratorext.Queryer, evidence migratorext.RollbackEvidence) (kept int, known bool) {
	switch {
	case evidence.MarkState == migratorext.MarkHeld:
		return 0, true
	case evidence.MarkState == migratorext.MarkReplaced,
		evidence.Mark != "" && committed(ctx, evidence.Session, evidence.Mark):
		return 0, false
	default:
		return 0, !otherCodeRan(evidence)
	}
}

// otherCodeRan reports whether a statement of the body ran code of the database
// that can have ended the transaction, or an answer comes from such code. An
// error names the procedure or the trigger that raised it.
func otherCodeRan(evidence migratorext.RollbackEvidence) bool {
	statements := slices.Concat(evidence.Ran[min(evidence.Held, len(evidence.Ran)):], evidence.Unanswered)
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
