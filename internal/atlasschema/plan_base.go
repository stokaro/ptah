package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/serverwide"
	"ptah.run/migration/migrator"
)

// PlanBase owns a claimed dev database until the caller finishes reading
// the plan fingerprint. The live target never participates in this workflow.
type PlanBase struct {
	Conn     *dbschema.DatabaseConnection
	Context  context.Context
	baseline devclean.Baseline
	// run is what --from declares and the statements a verification replays,
	// and kinds the objects of the whole server it tells apart.
	run   serverwide.Run
	kinds []schemaext.ServerObjectKind
	close func() error
}

// Close restores the dev database before releasing the lock.
func (b *PlanBase) Close() error { return b.close() }

// PlanBaseOptions describes the project inputs for materializing --from.
type PlanBaseOptions struct {
	DevURL         string
	ProjectURL     string
	ConnectTimeout time.Duration
	Disposable     bool
	Runtime        engine.SchemaRuntime
	Roots          []string
	Load           func(context.Context, *dbschema.DatabaseConnection) (*schemamodel.Database, error)
}

// OpenPlanBase builds the starting schema with the same planner as schema
// apply. Planning then fingerprints the catalog read back from this database.
func OpenPlanBase(ctx context.Context, opts PlanBaseOptions) (*PlanBase, error) {
	if strings.TrimSpace(opts.DevURL) == "" {
		return nil, errors.New("--dev-url is required to build the --from schema")
	}
	resolved, release, err := devdocker.Resolve(ctx, opts.DevURL, devdocker.Options{DeclaredDisposable: opts.Disposable})
	if err != nil {
		return nil, err
	}
	// File-based plans should work without access to the project target.
	// Compare configured endpoints here without trying to open the target.
	if opts.ProjectURL != "" {
		same, err := atlasurl.SameDatabaseEndpoint(resolved, opts.ProjectURL)
		if err != nil {
			release()
			return nil, fmt.Errorf("compare --dev-url with the configured target: %w", err)
		}
		if same {
			release()
			return nil, errors.New("--dev-url identifies the configured target database")
		}
	}
	connectCtx := ctx
	if opts.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		connectCtx, cancel = context.WithTimeout(ctx, opts.ConnectTimeout)
		defer cancel()
	}
	conn, err := dbschema.ConnectToServer(connectCtx, resolved)
	if err != nil {
		release()
		return nil, fmt.Errorf("connect to --dev-url: %w", err)
	}
	disconnect := func() { dbschema.CloseAndWarn(conn); release() }
	lock, err := devlock.Acquire(ctx, conn, 0)
	if err != nil {
		disconnect()
		return nil, err
	}
	guarded, settle := lock.Guard(ctx)
	finish := func(err error) error {
		err = errors.Join(settle(err), lock.Release())
		disconnect()
		return err
	}
	baseline, err := devclean.Claim(guarded, conn)
	if err != nil {
		return nil, finish(err)
	}
	base := &PlanBase{Conn: conn, Context: guarded, baseline: baseline}
	base.close = sync.OnceValue(func() error {
		if !devlock.MayClean(guarded) {
			return finish(nil)
		}
		cleanup, cancel := devclean.CleanupContext(guarded, devclean.CleanupGrace)
		defer cancel()
		return finish(devclean.Reset(cleanup, conn, baseline))
	})
	if err := base.load(opts); err != nil {
		return nil, errors.Join(fmt.Errorf("build --from schema on dev database: %w", err), base.Close())
	}
	return base, nil
}

func (b *PlanBase) load(opts PlanBaseOptions) error {
	desired, err := opts.Load(b.Context, b.Conn)
	if err != nil {
		return err
	}
	// The dev server stands for a target that holds what --from declares, so
	// every read of it leaves out the other objects of that server.
	if b.run, err = (serverwide.Run{}).Declaring(desired.FeatureObjects); err != nil {
		return err
	}
	b.kinds = opts.Runtime.Codecs().ServerObjectKinds()
	b.Context = b.run.ReadContext(b.Context, b.kinds)
	computation, err := computeApplyPlan(b.Context, b.Conn, ApplyOptions{Runtime: opts.Runtime, Desired: desired, ProjectRoots: opts.Roots, baseline: b.baseline})
	if err != nil {
		return err
	}
	// What the dev server does not show of an object it holds is said by the
	// comparison of the two states, which reads the object from it again.
	if err := computation.undecided.Unknown().Err(); err != nil {
		return err
	}
	statements, err := computation.executionPlan().Statements()
	if err != nil {
		return err
	}
	return b.replay(statements)
}

// Verify rehearses the saved SQL on this private copy of --from, so a
// second connection cannot accidentally claim or empty the starting schema. An
// object compared in part is named on diagnostics.
func (b *PlanBase) Verify(plan PlanFile, desired *schemamodel.Database, runtime PlanRuntime, policy DiffPolicy, diagnostics io.Writer) error {
	if plan.HasNative() || plan.HasInputReferences() {
		return errors.New("checking a saved plan on a materialized --from requires SQL statements")
	}
	if err := b.replay(plan.StatementSQL()); err != nil {
		return err
	}
	b.run = b.run.And(b.Conn.Info().Dialect, plan.StatementSQL())
	b.Context = b.run.ReadContext(b.Context, b.kinds)
	return VerifyAppliedPlanState(b.Context, b.Conn, desired, plan, "", runtime, policy, diagnostics)
}

func (b *PlanBase) replay(statements []string) error {
	if len(statements) == 0 {
		return nil
	}
	if err := checkPlanStatements(statements, b.Conn.Info().Dialect); err != nil {
		return err
	}
	guard, err := devclean.NewDevReplayGuardFor(b.Context, b.Conn)
	if err != nil {
		return err
	}
	guard = guard.WithSchemaStateReturned(b.baseline.ReturnsSchemaState()).WithPublications(b.baseline.Publications).
		WithSurvivors(b.baseline.Survivors).WithDatabaseRoles(b.baseline.DatabaseRoles)
	if err := guardPlanRehearsal(statements, guard, b.Conn.Info()); err != nil {
		return err
	}
	rewritten := rewriteRehearsedStatements(statements, guard.RewriteStatement)
	return b.Conn.WithUntrustedSQLSession(b.Context, func(session *dbschema.DatabaseConnection) error {
		return applyStatements(b.Context, session, migrator.MigrationTxModeNone, rewritten)
	})
}
