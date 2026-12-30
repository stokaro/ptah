package generator

// One planned migration before it is written -- what it renders in each
// direction, and how a bidirectional plan is split into subplans.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/internal/migrationwrite"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/rebuildrating"
	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/tableref"
	"ptah.run/internal/txrequire"
	"ptah.run/migration/diffpolicy"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/planner"
	"ptah.run/migration/safety"
	"ptah.run/migration/shadow"
)

type generatedMigrationSpec struct {
	Version int64
	Name    string
	// Native holds the files of a migration of a native migration format,
	// which the provider wrote; UpSQL and DownSQL are empty then.
	Native nativeBodies
	UpSQL  string
	// UpTriggers is the end of UpSQL that creates triggers, when the options
	// asked for them last ([generatedMigrationSpecOptions.TriggersLast]), and
	// empty otherwise or when the plan creates none.
	UpTriggers    string
	DownSQL       string
	Assessments   []safety.StatementAssessment
	NoTransaction bool
}

// nativeBodies are the up and down files of a migration of a native
// migration format, and zero for a migration written in SQL.
type nativeBodies struct {
	format, up, down string
}

// files returns spec's up and down files, each a name and its contents.
func (spec generatedMigrationSpec) files() (up, down migrationwrite.PublicationArtifact) {
	if spec.Native.format != "" {
		up.Name = migrationfile.NativeFileName(spec.Version, spec.Name, "up", spec.Native.format)
		down.Name = migrationfile.NativeFileName(spec.Version, spec.Name, "down", spec.Native.format)
		up.Contents, down.Contents = []byte(spec.Native.up), []byte(spec.Native.down)
		return up, down
	}
	up.Name = migrationfile.FileName(spec.Version, spec.Name, "up")
	down.Name = migrationfile.FileName(spec.Version, spec.Name, "down")
	up.Contents, down.Contents = []byte(spec.UpSQL), []byte(spec.DownSQL)
	return up, down
}

func planGeneratedMigrationSpecs(
	ctx context.Context,
	runtime Runtime,
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	dbSchema *catalog.Database,
	info catalog.ServerInfo,
	version int64,
	migrationName string,
	policy DiffPolicy,
	qualifier migrationwrite.Qualifier,
) ([]generatedMigrationSpec, []safety.StatementAssessment, error) {
	// Apply the diff policy once, up front, BEFORE any concurrent-index split.
	// The split separates an index redefinition's added and removed entries into
	// different sub-diffs; if the skip filter ran per sub-diff after the split,
	// it would mistake the orphaned removal for a genuine standalone drop and
	// skip it, silently discarding the redefinition. Filtering here keeps the
	// added/removed pair together, and downstream planning runs with an empty
	// planner-level skip. The omitted changes are surfaced as leading comments.
	var skipped []diffpolicy.SkippedChange
	if skipSet := diffpolicy.NewSkipSet(policy.SkipChangeKinds...); !skipSet.Empty() {
		diff, skipped = diffpolicy.ApplyForDialect(diff, skipSet, info.Dialect)
	}

	bidirectional, err := PlanBidirectionalSchemaDiff(ctx, BidirectionalSchemaPlanOptions{
		Runtime:       runtime,
		Diff:          diff,
		DesiredSchema: desired,
		CurrentSchema: dbSchema,
		Dialect:       info.Dialect,
		Capabilities:  info.Capabilities,
		Policy:        bidirectionalPlanPolicy(policy),
	})
	if err != nil {
		return nil, nil, err
	}
	upNodes := bidirectional.Forward.Nodes
	if len(upNodes) == 0 {
		return nil, nil, nil
	}
	// Only a mix of transactional and autocommit statements needs a split.
	var nodeGroups splitMigrationNodes
	if bidirectional.Forward.RequiresNoTransaction {
		nodeGroups = splitNoTransactionNodes(info.Dialect, upNodes)
	}
	if len(nodeGroups.transactional) == 0 {
		spec, assessments, err := buildGeneratedMigrationSpec(ctx, runtime, generatedMigrationSpecOptions{
			Plan:                 bidirectional,
			Qualifier:            qualifier,
			Version:              version,
			Name:                 migrationName,
			AllowValueRounding:   policy.AllowValueRounding,
			ValueRoundingRequest: policy.ValueRoundingRequest,
		})
		if err != nil || spec.UpSQL == "" {
			return nil, assessments, err
		}
		return withSkipComments([]generatedMigrationSpec{spec}, skipped), assessments, nil
	}
	if err := refuseSplitDeclaredRenames(diff); err != nil {
		return nil, nil, err
	}
	// A standalone feature change whose owner plans only statements a
	// transaction must not hold gets a file of its own, before the rest when
	// it creates and after it when it removes; see [splitOwnerAutocommitDiff].
	// What is left must split the ordinary way, or the plan is refused.
	owners := ownerAutocommitGroups{leading: featureOnlyDiff(diff, nil), rest: diff, trailing: featureOnlyDiff(diff, nil)}
	if containsUnsplittableNoTransactionNode(nodeGroups.noTransaction) {
		if owners, err = splitOwnerAutocommitDiff(ctx, runtime, bidirectional, diff); err != nil {
			return nil, nil, err
		}
		rest, err := bidirectionalSubplan(ctx, runtime, bidirectional, owners.rest)
		if err != nil {
			return nil, nil, err
		}
		if containsUnsplittableNoTransactionNode(splitNoTransactionNodes(info.Dialect, rest.Forward.Nodes).noTransaction) {
			return nil, nil, txrequire.UnsplittableMixError(nodeGroups.noTransaction)
		}
	}

	// Two splits, composed, and the order of the files they produce is the
	// order the statements have to run in. Enum values are pulled out first and
	// LEAD, because `ALTER TYPE ... ADD VALUE` must be committed before any
	// statement that uses the value -- PostgreSQL answers 55P04 otherwise. The
	// concurrent indexes come out of what is left and FOLLOW, because an index
	// is built after the table it indexes.
	//
	// A plan with no enum additions produces exactly the two files it produced
	// before: the leading group has no changes and is skipped.
	ordered := []migrationDiffGroup{{owners.leading, "_autocommit"}}
	ordered = append(ordered, migrationDiffGroups(bidirectional, owners.rest)...)
	ordered = append(ordered, migrationDiffGroup{owners.trailing, "_autocommit_removals"})

	specs := make([]generatedMigrationSpec, 0, len(ordered))
	allAssessments := make([]safety.StatementAssessment, 0)
	var notes []string
	for _, group := range ordered {
		if !group.diff.HasChanges() {
			continue
		}
		plan, err := bidirectionalSubplan(ctx, runtime, bidirectional, group.diff)
		if err != nil {
			return nil, nil, err
		}
		spec, assessments, err := buildGeneratedMigrationSpec(ctx, runtime, generatedMigrationSpecOptions{
			Plan:                 plan,
			Qualifier:            qualifier,
			Version:              version,
			Name:                 migrationName + group.suffix,
			AllowValueRounding:   policy.AllowValueRounding,
			ValueRoundingRequest: policy.ValueRoundingRequest,
		})
		if note, ok := errors.AsType[*NotesOnlyError](err); ok {
			notes = append(notes, note.Notes...)
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		if spec.UpSQL == "" {
			continue
		}
		specs = append(specs, spec)
		allAssessments = append(allAssessments, assessments...)
		version++
	}
	if err := attachPlannerNotes(specs, notes); err != nil {
		return nil, nil, err
	}
	return withSkipComments(specs, skipped), allAssessments, nil
}

// Keep the notes with the first executable group, after its directives.
// Without a file to carry them, return the notes directly to the caller.
func attachPlannerNotes(specs []generatedMigrationSpec, notes []string) error {
	if len(notes) == 0 {
		return nil
	}
	if len(specs) == 0 {
		return &NotesOnlyError{Notes: notes}
	}
	specs[0].UpSQL += "\n" + strings.Join(notes, "\n") + "\n"
	return nil
}

func bidirectionalPlanPolicy(policy DiffPolicy) BidirectionalPlanPolicy {
	createMode := ConcurrentIndexAutomatic
	if policy.ConcurrentIndex {
		createMode = ConcurrentIndexAll
	} else if policy.ConcurrentIndexCreateDisabled {
		createMode = ConcurrentIndexDisabled
	}
	dropMode := ConcurrentIndexDisabled
	if policy.ConcurrentIndexDrop {
		dropMode = ConcurrentIndexAll
	}
	return BidirectionalPlanPolicy{
		Create: createMode, Drop: dropMode, OnlineAlter: policy.OnlineAlter,
		NotNullLockSafe:      policy.NotNullLockSafe,
		MaterializedLockSafe: policy.MaterializedLockSafe,
		Clauses:              policy.Clauses,
		AllowTableRebuild:    policy.AllowTableRebuild,
		RecreateMovedTables:  policy.RecreateMovedTables,
		SkipCheckScan:        policy.SkipCheckScan, Statements: planstyle.Statements,
	}
}

// withSkipComments prepends the diff-policy omission comments to the first
// generated spec so the audit trail is visible in the migration. When every
// change was skipped there is no spec to attach to and the comments are dropped
// along with the (empty) migration.
func withSkipComments(specs []generatedMigrationSpec, skipped []diffpolicy.SkippedChange) []generatedMigrationSpec {
	if len(specs) == 0 || len(skipped) == 0 {
		return specs
	}
	var block strings.Builder
	for _, change := range skipped {
		block.WriteString(sqlutil.LineComment(change.Comment()))
		block.WriteByte('\n')
	}
	specs[0].UpSQL = block.String() + specs[0].UpSQL
	return specs
}

type generatedMigrationSpecOptions struct {
	Plan      *BidirectionalSchemaPlan
	Version   int64
	Name      string
	Qualifier migrationwrite.Qualifier
	// AllowValueRounding writes each migration direction with a note in place of the
	// check of each column type change that keeps fewer digits after the
	// point; see [DiffPolicy.AllowValueRounding].
	AllowValueRounding bool
	// ValueRoundingRequest is how the caller asks for AllowValueRounding, which
	// a refusal to write a check names; see [DiffPolicy.ValueRoundingRequest].
	ValueRoundingRequest string
	// TriggersLast writes the CREATE TRIGGER statements of the up file after
	// every other statement and reports them in
	// [generatedMigrationSpec.UpTriggers], so a checkpoint can put the rows it
	// carries before them: a trigger created first fires on each carried row.
	TriggersLast bool
}

// roundingBlock is what the file of direction carries before its statements
// for each column type change of diff that keeps fewer digits after
// the point: a check that reads the rows on the database the file runs on, or
// with the rounding allowed a note that none does. A table the qualifier
// moves is read in the schema the statements name.
//
// A change whose check cannot be written refuses the migration, in either
// direction: on an engine whose values this build cannot read, such as a
// provider's engine, the down file of a widening narrows the column back, and
// a down file without its check would convert the values unread. The refusal
// names the file and how to ask for the note instead.
func (opts generatedMigrationSpecOptions) roundingBlock(diff *difftypes.SchemaDiff, direction string) (string, error) {
	changes := roundingscan.Changes(diff, opts.Plan.Dialect)
	if !opts.Qualifier.IsZero() {
		for i := range changes {
			if ref, parsed := tableref.Parse(changes[i].Table); parsed {
				changes[i].Table = tableref.Canonical(opts.Qualifier.Name(), ref.Name)
			}
		}
	}
	if opts.AllowValueRounding {
		return roundingcheck.Allowed(opts.Plan.Dialect, changes), nil
	}
	block, err := roundingcheck.Checked(opts.Plan.Dialect, changes)
	if err != nil {
		return "", fmt.Errorf("the %s file: %w%s", direction, err, opts.roundingAdvice())
	}
	return block, nil
}

// roundingAdvice is how a refusal to write a check names the request for a
// note in place of it, and empty where the caller names no request.
func (opts generatedMigrationSpecOptions) roundingAdvice() string {
	if opts.ValueRoundingRequest == "" {
		return ""
	}
	return "; ask for the change with " + opts.ValueRoundingRequest +
		" to write the file with a note that no check reads the rows"
}

func buildGeneratedMigrationSpec(ctx context.Context, runtime Runtime, opts generatedMigrationSpecOptions) (generatedMigrationSpec, []safety.StatementAssessment, error) {
	if opts.Plan == nil {
		return generatedMigrationSpec{}, nil, fmt.Errorf("bidirectional migration plan is nil")
	}
	upNodes := opts.Plan.Forward.Nodes
	if err := opts.Qualifier.ApplyToPlan(opts.Plan.Dialect, opts.Plan.DesiredSchema, upNodes); err != nil {
		return generatedMigrationSpec{}, nil, err
	}
	assessments, err := safety.AssessRenderedWithCapabilities(
		ctx, runtime,
		upNodes,
		opts.Plan.Dialect,
		opts.Plan.Capabilities,
	)
	if err != nil {
		return generatedMigrationSpec{}, nil, fmt.Errorf("error assessing migration safety: %w", err)
	}
	rebuildrating.Refine(opts.Plan.Dialect, opts.Plan.CurrentSchema, assessments)
	rounding, err := opts.roundingBlock(opts.Plan.Forward.Diff, "up")
	if err != nil {
		return generatedMigrationSpec{}, nil, err
	}
	upDirectiveOpts := generatedDirectiveOptions{skipTimeouts: opts.Plan.Forward.RequiresNoTransaction, preamble: rounding}
	var triggerNodes []ast.Node
	if opts.TriggersLast {
		upNodes, triggerNodes = splitTriggers(upNodes)
	}
	upSQL, upTriggers, err := renderGeneratedMigrationSQL(
		ctx, runtime,
		upNodes, triggerNodes,
		opts.Plan.Dialect,
		opts.Plan.Capabilities,
		"UP",
		upDirectiveOpts,
	)
	if err != nil {
		return generatedMigrationSpec{}, nil, fmt.Errorf("error generating up migration SQL: %w", err)
	}
	if upSQL == "" {
		return generatedMigrationSpec{}, assessments, nil
	}
	if opts.Plan.Forward.RequiresNoTransaction {
		upSQL = withNoTransactionDirective(upSQL)
	}

	reverseRounding, err := opts.roundingBlock(opts.Plan.Reverse.Diff, "down")
	if err != nil {
		return generatedMigrationSpec{}, nil, err
	}
	downSQL, err := renderGeneratedDownMigrationSQL(ctx, runtime, opts.Plan, opts.Qualifier, reverseRounding)
	if err != nil {
		return generatedMigrationSpec{}, nil, fmt.Errorf("error generating down migration SQL: %w", err)
	}
	if opts.Plan.Reverse.RequiresNoTransaction {
		downSQL = withNoTransactionDirective(downSQL)
	}

	return generatedMigrationSpec{
		Version:       opts.Version,
		Name:          opts.Name,
		UpSQL:         upSQL,
		UpTriggers:    upTriggers,
		DownSQL:       downSQL,
		Assessments:   assessments,
		NoTransaction: opts.Plan.Forward.RequiresNoTransaction || opts.Plan.Reverse.RequiresNoTransaction,
	}, assessments, nil
}

func bidirectionalSubplan(
	ctx context.Context,
	runtime Runtime,
	full *BidirectionalSchemaPlan,
	diff *difftypes.SchemaDiff,
) (*BidirectionalSchemaPlan, error) {
	createRefs := selectIndexRefOccurrences(
		diff.IndexAdditions(),
		indexRefSet(full.Forward.ConcurrentIndexRefs),
	)
	dropRefs := selectIndexRefOccurrences(
		diff.IndexRemovals(),
		indexRefSet(full.Forward.ConcurrentIndexDropRefs),
	)
	return planBidirectionalSchemaDiffWithRefs(ctx, BidirectionalSchemaPlanOptions{
		Runtime:       runtime,
		Diff:          diff,
		DesiredSchema: full.DesiredSchema,
		CurrentSchema: full.CurrentSchema,
		Dialect:       full.Dialect,
		Capabilities:  full.Capabilities,
		Policy:        full.Policy,
	}, full.Dialect, full.Capabilities, createRefs, dropRefs)
}

func renderGeneratedDownMigrationSQL(
	ctx context.Context,
	service renderer.Service,
	plan *BidirectionalSchemaPlan,
	qualifier migrationwrite.Qualifier,
	preamble string,
) (string, error) {
	priorSchema := plan.PriorSchema
	nodes := plan.Reverse.Nodes
	if err := qualifier.ApplyToPlan(plan.Dialect, priorSchema, nodes); err != nil {
		return "", err
	}
	output, err := renderer.Render(ctx, service, renderer.Request{Target: plan.Dialect, Capabilities: plan.Capabilities, Nodes: nodes, Form: renderer.FormText})
	if err != nil {
		return "", err
	}
	statements, err := generatedStatements(output, plan.Dialect)
	if err != nil {
		return "", err
	}
	if !hasActualSQLStatements(statements) {
		return emptyGeneratedDown(statements, plan.Dialect), nil
	}
	header := fmt.Sprintf(
		"-- Migration rollback\n-- Generated on: %s\n-- Direction: DOWN\n\n",
		time.Now().Format(time.RFC3339),
	) + leftOut(ctx, output.Omissions) + preamble
	directives := generatedDirectiveOptions{skipTimeouts: plan.Reverse.RequiresNoTransaction, indexesOnNewTables: onlyNewTableIndexes(nodes)}
	return withGeneratedTimeoutDirectivesForOptions(
		header+joinScriptStatements(statements, plan.Dialect),
		plan.Dialect,
		directives,
	), nil
}

// emptyGeneratedDown is the down file of a reverse plan with no statement to
// run. The reverse planned every forward change: a change its owner cannot
// undo refuses the plan, and a change whose rollback leaves what the forward
// change left, such as a secret value the server never returns, runs nothing
// and says so in a note. So the file states that it has no rollback on
// purpose, in the form `migrations down` reads, and keeps the notes, which say
// what the rollback leaves. A down file nobody decided on carries no such
// statement, and `migrations down` refuses it.
func emptyGeneratedDown(notes []string, dialect string) string {
	body := "-- No rollback operations needed\n"
	if len(notes) > 0 {
		body = joinScriptStatements(notes, dialect) + "\n"
	}
	return fmt.Sprintf(
		"-- Migration rollback\n-- Generated on: %s\n-- Direction: DOWN\n-- +ptah %s\n\n%s",
		time.Now().Format(time.RFC3339), migrationfile.DirectiveEmptyRollback, body,
	)
}

// renderGeneratedMigrationSQL renders nodes and then tail as one migration
// file of direction, and returns it with the statements tail rendered, which
// end it. The generated timeouts are decided on every statement of the file,
// tail included.
func renderGeneratedMigrationSQL(
	ctx context.Context,
	service renderer.Service,
	nodes, tail []ast.Node,
	dialect string,
	caps capability.Capabilities,
	direction string,
	directiveOpts generatedDirectiveOptions,
) (script, tailScript string, err error) {
	statements, omissions, err := renderGeneratedStatements(ctx, service, nodes, dialect, caps)
	if err != nil {
		return "", "", err
	}
	tailStatements, tailOmissions, err := renderGeneratedStatements(ctx, service, tail, dialect, caps)
	if err != nil {
		return "", "", err
	}
	all := slices.Concat(statements, tailStatements)
	if !hasActualSQLStatements(all) {
		if len(all) > 0 {
			return "", "", &NotesOnlyError{Notes: all}
		}
		return "", "", nil
	}
	header := fmt.Sprintf("-- Migration generated from schema differences\n-- Generated on: %s\n-- Direction: %s\n\n",
		time.Now().Format(time.RFC3339), direction) + leftOut(ctx, slices.Concat(omissions, tailOmissions)) + directiveOpts.preambleBlock()
	directiveOpts.indexesOnNewTables = onlyNewTableIndexes(nodes)
	script = withGeneratedTimeoutDirectivesForOptions(header+joinScriptStatements(all, dialect), dialect, directiveOpts)
	if len(tailStatements) > 0 {
		tailScript = joinScriptStatements(tailStatements, dialect)
	}
	return script, tailScript, nil
}

// renderGeneratedStatements renders nodes as the statements of a migration
// file, with what the target left out of them. No node renders nothing.
func renderGeneratedStatements(
	ctx context.Context,
	service renderer.Service,
	nodes []ast.Node,
	dialect string,
	caps capability.Capabilities,
) ([]string, []renderer.Omission, error) {
	if len(nodes) == 0 {
		return nil, nil, nil
	}
	rawSQL, err := renderer.Render(ctx, service, renderer.Request{Target: dialect, Capabilities: caps, Nodes: nodes, Form: renderer.FormText})
	if err != nil {
		return nil, nil, err
	}
	statements, err := generatedStatements(rawSQL, dialect)
	if err != nil {
		return nil, nil, err
	}
	return statements, rawSQL.Omissions, nil
}

// splitTriggers separates the CREATE TRIGGER nodes from the rest, each part
// in its order. A trigger node renders the trigger whole: its comment, and on
// PostgreSQL the function a trigger body defines, so no other node needs it.
func splitTriggers(nodes []ast.Node) (rest, triggers []ast.Node) {
	for _, node := range nodes {
		if _, trigger := node.(*ast.CreateTriggerNode); trigger {
			triggers = append(triggers, node)
			continue
		}
		rest = append(rest, node)
	}
	return rest, triggers
}

func shadowCandidatesFromSpecs(specs []generatedMigrationSpec) []shadow.Candidate {
	candidates := make([]shadow.Candidate, 0, len(specs))
	for _, spec := range specs {
		candidates = append(candidates, shadow.Candidate{
			Version: spec.Version,
			Name:    spec.Name,
			UpSQL:   spec.UpSQL,
			DownSQL: spec.DownSQL,
		})
	}
	return candidates
}

func migrationFilesFromPairs(pairs []MigrationFilePair) *MigrationFiles {
	if len(pairs) == 0 {
		return nil
	}
	return &MigrationFiles{
		Files: pairs,
	}
}

// generatedStatements is the statements a migration file holds, each without
// its terminator, which the file writer adds. A fragment that is one execution
// unit, as an executable provider renders it, is one statement the owner's
// executor reads back: the host keeps its bytes and its boundary rather than
// split it with a host grammar, and drops only the terminator every such unit
// ends with. Other output is split by the dialect's grammar one fragment at a
// time, as [planner.RenderedPlan] splits a plan it runs. Split as one script,
// a SQL Server trigger or routine whose body is not a BEGIN ... END block
// takes every later fragment into its body, as the server would.
func generatedStatements(output renderer.Result, dialect string) ([]string, error) {
	if !output.ExecutableUnits {
		return planner.RenderedPlan{Result: output, Dialect: dialect}.Statements()
	}
	fragments, err := output.SQLFragments()
	if err != nil {
		return nil, err
	}
	statements := make([]string, 0, len(fragments))
	for _, fragment := range fragments {
		if statement := strings.TrimSuffix(strings.TrimSpace(fragment), ";"); strings.TrimSpace(statement) != "" {
			statements = append(statements, statement)
		}
	}
	return statements, nil
}

// leftOut raises a run warning for each declaration the statements of a
// generated file leave out, and returns the same text as comments that open the
// file's statements, so a reviewer who reads only the file sees it too. It is
// empty when the statements leave nothing out.
func leftOut(ctx context.Context, omissions []renderer.Omission) string {
	omissionnote.Report(ctx, rundiag.Stream(ctx), omissions)
	comments := omissionnote.Comments(omissions)
	if len(comments) == 0 {
		return ""
	}
	return strings.Join(comments, "\n") + "\n\n"
}

// NotesOnlyError reports changes with planner notes but no executable SQL.
// [PlanMigration] and [GenerateMigration] return no files for such a plan.
type NotesOnlyError struct {
	// Notes contains the rendered comments in plan order.
	Notes []string
}

// Error reports why the migration has no statements to write.
func (e *NotesOnlyError) Error() string {
	return "no executable migration statements:\n" + strings.Join(e.Notes, "\n")
}
