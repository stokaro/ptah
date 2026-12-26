package atlasschema

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/planeffect"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/internal/txrequire"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/safety"
)

func (c applyComputation) executionTransactions() [][]plangraph.Transaction {
	result := make([][]plangraph.Transaction, len(c.units))
	for i, requirements := range c.transactions {
		result[i] = slices.Clone(requirements)
	}
	return slices.Insert(result, c.dataIndex(), make([][]plangraph.Transaction, len(c.dataStatements))...)
}

// checkOwnerTransactions judges owner requirements against the transaction the
// execution on conn opens. On a target whose schema statements run unwrapped,
// the all and file modes open none, so a forbidden transaction holds there and
// a required one cannot. Without a connection the mode alone decides, which
// refuses every forbidden transaction those modes name.
func checkOwnerTransactions(requirements [][]plangraph.Transaction, mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection) error {
	return checkOwnerTransactionsOpening(requirements, mode, conn == nil || sqliterebuild.OpensTransaction(conn))
}

// checkOwnerTransactionsOpening is checkOwnerTransactions once it is known
// whether the all and file modes open a transaction on the target.
func checkOwnerTransactionsOpening(requirements [][]plangraph.Transaction, mode migrator.MigrationTxMode, opensTransaction bool) error {
	if !hasOwnerTransactions(requirements) {
		return nil
	}
	switch mode {
	case migrator.MigrationTxModeNone:
		return txrequire.CheckRequirements(requirements, false)
	case migrator.MigrationTxModeAll, migrator.MigrationTxModeFile:
		return txrequire.CheckRequirements(requirements, opensTransaction)
	default:
		return fmt.Errorf("%w: unknown schema apply transaction mode %q", ptaherr.ErrUnsupportedFeature, mode)
	}
}

// PreflightExecution checks the prepared operation requirements before rehearsal
// or confirmation. Changed SQL needs a fresh owner assessment when the original
// plan carries owner requirements; retaining its old facts would judge other SQL.
// Changed SQL Server text that leaves untold where a routine's body ends is
// refused too, since the server would take the statement after it into the body.
func (p ApplyRuntimePlan) PreflightExecution(sqlText string) error {
	original, err := p.SQL()
	if err != nil {
		return err
	}
	if sqlText != original && hasOwnerTransactions(p.plan.transactions) {
		return fmt.Errorf("%w: edited SQL with owner transaction requirements needs a new owner assessment", ptaherr.ErrUnsupportedFeature)
	}
	if sqlText != original && p.HasInputReferences() {
		return fmt.Errorf("%w: edited SQL with approved execution inputs needs a new provider plan", ptaherr.ErrUnsupportedFeature)
	}
	if sqlText != original {
		if err := sqlutil.VerifyRoutineBodiesEnd(sqlText, p.plan.target); err != nil {
			return fmt.Errorf("edited SQL: %w", err)
		}
	}
	if err := checkOwnerTransactions(p.plan.transactions, p.txMode, p.conn); err != nil {
		return err
	}
	return checkTransactionAvailable(p.txMode, p.conn)
}

// CheckStatements is [CheckApplyStatements] with the passwords the plan's statements
// read, for a dry run of them.
func (p ApplyRuntimePlan) CheckStatements(ctx context.Context, statements []string) error {
	return CheckApplyStatements(rolepassword.With(ctx, p.passwords), p.conn, statements)
}

// ExecuteSQL executes the prepared SQL or an edit that PreflightExecution can
// assess. It repeats preflight at the execution boundary. An unchanged plan
// retains its statement boundaries, including provider execution units.
func (p ApplyRuntimePlan) ExecuteSQL(ctx context.Context, sqlText string) error {
	ctx = rolepassword.With(ctx, p.passwords)
	if err := p.PreflightExecution(sqlText); err != nil {
		return err
	}
	if p.dryRun {
		return nil
	}
	if p.conn == nil {
		return fmt.Errorf("schema apply execution requires database connection")
	}
	p.conn.SchemaWriter().SetDryRun(false)
	original, err := p.SQL()
	if err != nil {
		return err
	}
	if sqlText == original {
		return p.Execute(ctx)
	}
	statements := SplitApplyStatements(sqlText, p.conn.Info())
	rescan, err := p.editedRoundings(ctx, statements)
	if err != nil {
		return err
	}
	return applyStatementsRescanned(ctx, p.conn, p.txMode, statements, rescan)
}

// editedRoundings reads the column type changes edited statements make, from
// the statements themselves ([roundingscan.FromStatements]) against the schema
// the plan was computed on: the plan's own changes describe the statements
// before the edit, and an edit can add a conversion or change the type one
// converts to. It refuses the edit while a row holds a value one would change,
// and returns the changes for execution to read again. Where the caller asked
// for the changes, each is warned of instead and none is read.
func (p ApplyRuntimePlan) editedRoundings(ctx context.Context, statements []string) (roundingscan.Rescan, error) {
	info := p.conn.Info()
	derived, err := roundingscan.FromStatements(info.Dialect, statements, heldColumns(p.current, info, p.placed),
		heldDomains(p.current, info))
	if p.plan.roundingAllowed {
		roundingscan.Warn(ctx, info.Dialect, derived)
		return roundingscan.Rescan{Request: p.plan.roundingRequest}, nil
	}
	if err != nil {
		return roundingscan.Rescan{}, fmt.Errorf("read the edited SQL: %w", err)
	}
	if err := roundingscan.Refuse(ctx, p.conn, derived, p.plan.roundingRequest); err != nil {
		return roundingscan.Rescan{}, err
	}
	return roundingscan.Rescan{
		Changes: derived,
		Request: p.plan.roundingRequest,
		Since:   "The edited SQL found no such value when it was read; a row written since holds one",
	}, nil
}

// PreflightTransaction checks the owner requirements retained by a saved plan
// against the transaction mode opens on conn, and that conn can open that
// transaction. It does not replace target fingerprint verification or SQL-based
// preflight.
func (p PlanFile) PreflightTransaction(mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection) error {
	if err := renderer.ValidateAnnotations(p.Annotations, len(p.Statements)); err != nil {
		return err
	}
	if err := checkOwnerTransactions(p.OwnerTransactions(), mode, conn); err != nil {
		return err
	}
	return checkTransactionAvailable(mode, conn)
}

// OwnerTransactions returns independent requirements in StatementSQL order.
// A nil entry records no owner assessment for that statement.
func (p PlanFile) OwnerTransactions() [][]plangraph.Transaction {
	result := make([][]plangraph.Transaction, len(p.Statements))
	for i, statement := range p.Statements {
		result[i] = slices.Clone(statement.Transactions)
	}
	return result
}

// The same presence check protects edits before execution and rehearsal.
func hasOwnerTransactions(requirements [][]plangraph.Transaction) bool {
	return slices.ContainsFunc(requirements, func(statement []plangraph.Transaction) bool { return len(statement) > 0 })
}

// Execute runs a saved plan's exact SQL statements after checking owner transaction
// requirements. The caller must verify the target and approve the plan first.
//
// The rows of each record of [PlanFile.Roundings] are read again before the
// statement that converts its column. The records are the ones the target's
// verification read from the statements, with the column as the catalog
// spells it and one record for each conversion that changes a value, so they
// are not held to the statements again: a column converted twice has two
// conversions, and a statement may spell the column in another case. Each
// record is held to the type grammar before the read ([roundingscan.Refuse]).
// A plan computed with the request to round values reads no row
// ([PlanFile.rescanned]), as [PlanFile.ExecutionPlan] does.
func (p PlanFile) Execute(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrator.MigrationTxMode) error {
	if err := p.requireSQL(); err != nil {
		return err
	}
	if err := p.PreflightTransaction(mode, conn); err != nil {
		return err
	}
	if !p.HasChanges() {
		return nil
	}
	return applyStatementsRescanned(ctx, conn, mode, p.StatementSQL(), roundingscan.Rescan{
		Changes: p.rescanned(),
		Since: "The plan found no such value when it read the table; compute it again, with the request " +
			"to round them if they should change",
	})
}

// captureRenderedUnits snapshots the same operation contract used by execution,
// and the text form of its native units for display (see nativeTextForm).
func (c *applyComputation) captureRenderedUnits(
	ctx context.Context,
	service renderer.Service,
	info catalog.ServerInfo,
	plan planner.RenderedPlan,
	effects planeffect.Target,
) error {
	text, err := nativeTextForm(ctx, service, plan)
	if err != nil {
		return fmt.Errorf("generate schema apply operations: %w", err)
	}
	captured, err := captureApplyPlan(info, plan, text, &effects)
	if err != nil {
		return err
	}
	c.ApplyPlan = captured
	return nil
}

func (c applyComputation) executionAssessments() []safety.StatementAssessment {
	data := make([]safety.StatementAssessment, len(c.dataStatements))
	for i, statement := range c.dataStatements {
		data[i] = safety.StatementAssessment{NodeType: "managed-data", Severity: statement.severity, Reason: statement.reason}
	}
	return slices.Insert(slices.Clone(c.owned), c.dataIndex(), data...)
}
