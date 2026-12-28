package atlasmigrate

// White-box testing required: the rollback logger is private. Cancel on the
// second rollback without depending on a timer or a server-specific sleep.

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

type cancelRollbackLog struct{ cancel context.CancelFunc }

func (w cancelRollbackLog) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("Rolling back migration")) && bytes.Contains(p, []byte("version=1")) {
		w.cancel()
	}
	return len(p), nil
}

func TestDownExecuteCanceledAfterCommittedRollback(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite:///:memory:")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	files := fstest.MapFS{
		"1_a.sql":      {Data: []byte("CREATE TABLE a(id integer);")},
		"1_a.down.sql": {Data: []byte("DROP TABLE a;")},
		"2_b.sql":      {Data: []byte("CREATE TABLE b(id integer);")},
		"2_b.down.sql": {Data: []byte("DROP TABLE b;")},
	}
	up, err := PrepareApply(ctx, conn, ApplyOptions{Dir: "m", FS: files, ExecOrder: migrator.ExecOrderLinear, TxMode: migrator.MigrationTxModeFile})
	c.Assert(err, qt.IsNil)
	_, err = up.Execute(ctx)
	c.Assert(err, qt.IsNil)
	down, err := PrepareDown(ctx, conn, DownOptions{Dir: "m", FS: files})
	c.Assert(err, qt.IsNil)
	down.mig = down.mig.WithLogger(slog.New(slog.NewTextHandler(cancelRollbackLog{cancel}, nil)))
	result, err := down.Execute(ctx)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(result.RevertedVersions, qt.DeepEquals, []int64{2})
}
