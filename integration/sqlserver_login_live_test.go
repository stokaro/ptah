//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"time"

	qt "github.com/frankban/quicktest"
)

// sqlServerExecer is the part of a connection dropSQLServerLogin uses.
// *sql.DB and *dbschema.DatabaseConnection both have it.
type sqlServerExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// dropSQLServerLogin drops login through admin once the server has ended
// every session of the login, and fails c when a session is still there after
// 30 seconds, naming it. admin connects as a principal that may drop the login
// and see every session on the server.
//
// The server ends a session after its connection closes, not when it closes.
// The driver closes the socket, and the session stays in sys.dm_exec_sessions,
// dormant and with no row in sys.dm_exec_connections, for a few milliseconds
// more. A DROP LOGIN sent in that window fails with error 15434, "the user is
// currently logged in". The wait ends no session itself: a session still there
// after 30 seconds belongs to a connection something left open, and the error
// names it where a KILL would hide it. A principal that cannot see another
// login's sessions sees none, so the batch also retries a drop refused with
// 15434 until the same deadline.
func dropSQLServerLogin(c *qt.C, admin sqlServerExecer, login string) {
	c.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, err := admin.ExecContext(ctx, dropSQLServerLoginBatch, login)
	c.Check(err, qt.IsNil)
}

// dropSQLServerLoginBatch drops the login @p1 names once no session of it is
// left, retrying a drop the server refuses with 15434, and fails after 30
// seconds naming the sessions it can see. DROP LOGIN takes no variable, so
// the batch quotes the name and runs the statement it builds.
const dropSQLServerLoginBatch = `DECLARE @deadline datetime2 = DATEADD(second, 30, SYSUTCDATETIME());
DECLARE @drop nvarchar(300) = N'DROP LOGIN ' + QUOTENAME(@p1);
WHILE 1 = 1
BEGIN
	IF NOT EXISTS (SELECT 1 FROM sys.dm_exec_sessions WHERE login_name = @p1)
	BEGIN
		BEGIN TRY
			EXEC (@drop);
			BREAK;
		END TRY
		BEGIN CATCH
			IF ERROR_NUMBER() <> 15434 THROW;
		END CATCH;
	END;
	IF SYSUTCDATETIME() > @deadline
	BEGIN
		DECLARE @message nvarchar(2048) = CONCAT(N'login ', @p1, N' could not be dropped within 30 seconds; its sessions: ',
			COALESCE((SELECT STRING_AGG(CONCAT(N'session ', session_id, N' (', status, N', ', program_name, N', pid ', host_process_id, N')'), N', ')
				FROM sys.dm_exec_sessions WHERE login_name = @p1), N'none visible'));
		THROW 50000, @message, 1;
	END;
	WAITFOR DELAY '00:00:00.010';
END;`
