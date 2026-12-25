// Package safety classifies a schema diff into findings, each carrying a
// [ptah.run/migration/risk.Severity].
//
// It is an analysis rather than a vocabulary: it reads a comparison and decides
// which changes remove data, drop objects or tighten constraints. The scale
// those decisions are reported on belongs to migration/risk, which several
// other producers share (stokaro/ptah#2246 section 2.2).
//
// SQL text is read by the words every dialect shares. A statement only its
// owner recognizes, such as a dropped YDB topic, is the owner's to judge: the
// owner reports its judgment as ptah.run/core/lintext's FactSafetyEffect, and
// the classifier takes it in place of the words.
package safety

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/htmlstyle"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/notnullfill"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/internal/typechange"
	"ptah.run/migration/risk"
)

// Severity is the operational risk level for a schema change.
type Severity = risk.Severity

const (
	// Safe changes should not remove data or tighten existing constraints.
	Safe Severity = risk.Safe
	// Warning changes are data-dependent or may affect runtime behavior.
	Warning Severity = risk.Warning
	// Destructive changes remove data, database objects, or protections.
	Destructive Severity = risk.Destructive
)

// Finding summarizes one non-empty schema-diff category.
type Finding struct {
	Category string   `json:"category"`
	Count    int      `json:"count"`
	Severity Severity `json:"severity"`
}

// StatementAssessment classifies one generated migration statement. Index is
// 1-based in the slices [Assess], [AssessSQL], [AssessRendered], and
// [AssessRenderedWithCapabilities] return.
//
// Subject names the object the statement acts on, as the statement names it:
// the table, index, view, policy, role, sequence or owner object, or the
// object a grant is on. A statement that names several objects, such as a
// DROP TABLE of two tables, lists them joined with ", ". It is empty when the
// statement names no object, such as an anonymous block, and where the
// statement's words do not say which object it is. NodeType is the Go type of
// the node that produced the statement; it identifies the node for a program,
// not the object for a reader.
//
// Access and AccessReason carry the owner's access assessment for a statement
// whose owned operation declares one ([schemaext.AccessEffectSource]), and are
// empty for every other statement. They are reported apart from Severity,
// which already includes them: a widening or unknown access effect is
// Destructive and a narrowing is a Warning. An assessment the owner did not
// establish is reported as unknown, never as unchanged. A statement carrying
// several owned operations reports the strongest assessment, in the order
// unchanged, narrows, unknown, widens.
type StatementAssessment struct {
	// NativeKind identifies an assessed native operation. Statement is empty for it.
	NativeKind   schemaext.Kind   `json:"native_kind,omitempty"`
	Index        int              `json:"index"`
	NodeType     string           `json:"node_type"`
	Subject      string           `json:"subject,omitempty"`
	Statement    string           `json:"statement,omitempty"`
	Severity     Severity         `json:"severity"`
	Reason       string           `json:"reason"`
	Access       schemaext.Access `json:"access,omitempty"`
	AccessReason string           `json:"access_reason,omitempty"`
}

// Report is the machine-readable safety report envelope.
type Report struct {
	Highest     Severity              `json:"highest"`
	Destructive bool                  `json:"destructive"`
	Assessments []StatementAssessment `json:"assessments"`
}

// ClassifySchemaDiff returns severity findings for every non-empty diff
// category. A nil diff returns nil.
//
// Each category appears at most once, with counts summed across all modified
// tables and enums, and findings are sorted by severity (most severe first),
// then by category name, so the output is deterministic and diffable.
// functions_removed counts the procedures a diff removes with the functions,
// as functions_added and functions_modified count both.
//
// Every change a comparison reports is counted under at least one category,
// so a diff that has changes ([difftypes.SchemaDiff.HasChanges]) has
// findings, and every category is one [FindingCategories] lists. A modified table or enum type is counted by what changed in it:
// its columns, its values, its comment, or a change its feature owner reports.
//
// The categories are deliberately not disjoint: a change severe enough to
// deserve its own category is counted there as well as under the generic
// category that also covers it — a removal that takes a UNIQUE constraint's
// enforcement with it, or a column modification the server refuses to cast
// while rows hold values. Read the findings as reasons to look, not as a
// partition whose counts sum to a statement total.
//
// A feature change that cannot be snapshotted, an invalid access assessment
// included, is counted as Destructive rather than dropped, under its kind when
// it names a valid one. Encoding the same diff through the owners' codecs
// refuses that change instead, because a document must not carry an assessment
// its owner did not establish. Both fail closed. Comparison snapshots every
// change through its owner's codec, so only a diff assembled by hand reaches
// either path.
func ClassifySchemaDiff(diff *difftypes.SchemaDiff) []Finding {
	if diff == nil {
		return nil
	}

	var findings []Finding
	// A feature owner's changes are classified by what the owner reports,
	// under its change kind; see [featureCategories].
	appendFeatureFindings(&findings, diff.FeatureChanges)
	for _, view := range diff.ViewsModified {
		appendFeatureFindings(&findings, view.FeatureChanges)
	}
	for _, view := range diff.MaterializedViewsModified {
		appendViewFeatureFindings(&findings, view)
	}
	for _, table := range diff.TablesModified {
		appendFeatureFindings(&findings, table.FeatureChanges)
	}
	for _, category := range countedCategories {
		add(&findings, category.name, category.count(diff), category.severity)
	}

	findings = aggregate(findings)
	sort.SliceStable(findings, func(i, j int) bool {
		if findings[i].Severity != findings[j].Severity {
			return severityRank(findings[i].Severity) > severityRank(findings[j].Severity)
		}
		return findings[i].Category < findings[j].Category
	})
	return findings
}

// Highest returns the highest severity from findings. Empty or nil findings
// answer Safe. Severities compare by [risk.Rank], and Destructive is
// preferred over Error when both are present at the same rank, so a gate
// switching on the result sees the data-loss verdict.
func Highest(findings []Finding) Severity {
	highest := Safe
	for _, finding := range findings {
		if severityOutranks(finding.Severity, highest) {
			highest = finding.Severity
		}
	}
	return highest
}

// HasDestructive returns true when any finding is destructive.
func HasDestructive(findings []Finding) bool {
	for _, finding := range findings {
		if finding.Severity == Destructive {
			return true
		}
	}
	return false
}

// Classify returns the highest operational risk for a migration AST node.
func Classify(node ast.Node) Severity {
	return assessNode(node).Severity
}

// Assess returns per-statement risk classifications for generated AST nodes,
// in input order with 1-based Index. A node type the classifier does not
// recognize is reported Safe with the default reason, so an unknown construct
// never blocks a migration by accident. Each node is judged alone: a drop of a
// view or a trigger is destructive here even where the plan creates the object
// again, which [AssessSQL] and [AssessRendered] read from the plan's statements.
func Assess(nodes []ast.Node) []StatementAssessment {
	assessments := make([]StatementAssessment, 0, len(nodes))
	for i, node := range nodes {
		assessment := assessNode(node)
		assessment.Index = i + 1
		assessments = append(assessments, assessment)
	}
	return assessments
}

// AssessRendered returns per-rendered-SQL-statement risk classifications for
// generated AST nodes, using the dialect's default capability preset
// ([capability.ForDialect]). See [AssessRenderedWithCapabilities] for the
// assessment and error contract.
func AssessRendered(ctx context.Context, runtime RenderingRuntime, nodes []ast.Node, dialect string) ([]StatementAssessment, error) {
	return AssessRenderedWithCapabilities(ctx, runtime, nodes, dialect, capability.ForDialect(dialect))
}

// AssessRenderedWithCapabilities returns per-rendered-SQL-statement risk
// classifications using the same server-version capability set as planning and
// rendering on live database paths. The dialect accepts any spelling
// platform.NormalizeDialect resolves.
//
// The caller selects the runtime. All assessment units are rendered in one
// batch, in [renderer.FormText] since the statements judged are the text a
// migration holds, with node provenance retained in the reply, and the
// dialect's owner judges every rendered statement in one call more, as
// [AssessSQL] describes.
// A missing runtime, rendering or judging errors, incomplete replies, and
// cancellation return no assessments.
//
// There is one assessment per rendered statement, not per node, because a node
// can render into several statements on some dialects, and Index is 1-based
// over that flattened list. Each statement is classified from its own SQL, and
// the node-level verdict is folded into the statements it applies to — so a
// narrowing type change stays destructive where the SQL alone would not say so
// — never lowering a statement's own classification. A raw SQL node's verdict
// is a reading of its words, so it is not folded into a statement its owner
// judged: the owner's judgment takes the place of that reading.
//
// An owner operation's verdict, its access assessment included, applies to
// every statement its node renders when the node is that one operation
// ([ast.IsolatedExtension]), which is how the planners build them. A node
// carrying an owner operation beside other work ([ast.MixedExtension]) cannot
// say which of its statements the operation wrote, so each of them takes the
// node's verdict raised to Destructive, with an unknown access effect when the
// operation makes an access claim. Raising never lowers what the node
// established: a known widening stays a widening.
//
// The ALTER ... OWNER TO of a view node that gives the view back to the role
// that owned it before the drop ([ast.CreateViewNode.OwnerRestored]) carries
// the reason of an owner given back rather than the reason of a change of
// owner its words read as; see [RestoredOwnerReason].
//
// The plan's statements are read together once each is classified: a drop of
// a view or a trigger that a later statement creates again is judged as
// [AssessSQL] judges it, over the node's verdict, unless an owner judged the
// statement or wrote it.
func AssessRenderedWithCapabilities(
	ctx context.Context,
	runtime RenderingRuntime,
	nodes []ast.Node,
	dialect string,
	caps capability.Capabilities,
) ([]StatementAssessment, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	target := platform.NormalizeDialect(dialect)
	if target == "" {
		target = dialect
	}
	units, err := assessmentUnits(ctx, runtime, nodes, target, caps)
	if err != nil {
		return nil, err
	}
	result, err := renderer.Render(ctx, runtime, renderer.Request{Target: target, Capabilities: caps, Nodes: units, Form: renderer.FormText})
	if err != nil {
		return nil, err
	}
	_, err = result.SQLFragments()
	if err != nil {
		return nil, err
	}
	rendered := make([][]string, len(units))
	var all []string
	for i := range units {
		statements := renderedFragmentStatements(result, i, dialect)
		rendered[i] = statements
		all = append(all, statements...)
	}
	judgments, err := judgeStatements(ctx, runtime, target, all)
	if err != nil {
		return nil, err
	}
	var assessments []StatementAssessment
	ownWords := make([]bool, 0, len(all))
	for i, node := range units {
		nodeAssessment := assessNode(node)
		placement := ast.PlacementOf(node)
		if placement == ast.MixedExtension {
			nodeAssessment = mixedVerdict(node)
		}
		known := nodeKnowledge{keepsNullability: keepsNullability(node), settlesCollation: settlesCollation(node)}
		fills := fillsNullRows(node)
		_, raw := node.(*ast.RawSQLNode)
		for _, statement := range rendered[i] {
			judged := judgments[len(assessments)]
			assessment := assessStatement(statement, target, known, judged)
			assessment.NodeType = nodeAssessment.NodeType
			assessment.Subject = renderedSubject(node, nodeAssessment.Subject, statement, target)
			ownedText := raw && judged != nil
			if !ownedText && (placement != ast.NoExtension || len(rendered[i]) == 1 || isTypeChangeSQL(statement)) {
				raiseAssessment(&assessment, nodeAssessment)
			}
			if restoresOwner(node) {
				assessment.Reason = RestoredOwnerReason(assessment.Reason)
			}
			if fills {
				judgeNullFillPair(&assessment, statement, target)
			}
			assessment.Index = len(assessments) + 1
			assessments = append(assessments, assessment)
			ownWords = append(ownWords, judged == nil && placement == ast.NoExtension)
		}
	}
	applyReplacements(assessments, all, target, ownWords)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return assessments, nil
}

// renderedSubject names one rendered statement of a node. Raw SQL is named by
// each statement it renders, read the way the target reads it; every other
// node by what it acts on, and by the statement's words where the node names
// nothing.
func renderedSubject(node ast.Node, nodeSubject, statement, target string) string {
	if _, raw := node.(*ast.RawSQLNode); !raw && nodeSubject != "" {
		return nodeSubject
	}
	return statementSubject(statement, target)
}

// assessmentUnits is nodes, with each ALTER TABLE that carries several
// operations, and a column's NULL rows filled by its target's renderer, split
// into one ALTER TABLE per operation. Rendered one operation at a time, each
// fill and SET NOT NULL is assessed with the operation that wrote it, so the
// SET NOT NULL of a column that is filled is not confused with the one of a
// column that is not. A plan that fills carries one column modification per
// ALTER TABLE, so this changes nothing about the statements a planned node
// reports.
//
// The renderer says whether it fills: an ALTER TABLE is split only when its
// render holds the fill, an UPDATE, which is what the PostgreSQL family
// writes. MySQL's MODIFY, SQL Server's ALTER COLUMN and Oracle's MODIFY carry
// the whole definition in one statement, write no UPDATE, and stay whole.
func assessmentUnits(
	ctx context.Context, runtime RenderingRuntime, nodes []ast.Node, target string, caps capability.Capabilities,
) ([]ast.Node, error) {
	var candidates []ast.Node
	for _, node := range nodes {
		if alter, ok := node.(*ast.AlterTableNode); ok && len(alter.Operations) >= 2 &&
			slices.ContainsFunc(alter.Operations, operationFillsNullRows) {
			candidates = append(candidates, node)
		}
	}
	if len(candidates) == 0 {
		return nodes, nil
	}
	rendered, err := renderer.Render(ctx, runtime, renderer.Request{Target: target, Capabilities: caps, Nodes: candidates, Form: renderer.FormText})
	if err != nil {
		return nil, err
	}
	fragments, err := rendered.SQLFragments()
	if err != nil {
		return nil, err
	}
	filled := make(map[ast.Node]bool, len(candidates))
	for i, node := range candidates {
		filled[node] = slices.ContainsFunc(sqlutil.SplitSQLStatementsForDialect(fragments[i], target), func(statement string) bool {
			return hasWordPrefix(rawWords(sqlutil.StripCommentsForDialect(statement, target)), "UPDATE")
		})
	}
	units := make([]ast.Node, 0, len(nodes))
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok || !filled[node] {
			units = append(units, node)
			continue
		}
		for _, operation := range alter.Operations {
			unit := *alter
			unit.Operations = []ast.AlterOperation{operation}
			unit.OneStatement = nil
			units = append(units, &unit)
		}
	}
	return units, nil
}

// fillsNullRows reports whether node is an ALTER TABLE whose one operation
// fills a column's NULL rows before SET NOT NULL, as the PostgreSQL family
// renders it.
//
// The dialect is not asked here. Only a PostgreSQL-family renderer writes the
// UPDATE and the SET NOT NULL judgeNullFillPair recognizes; MySQL's MODIFY,
// SQL Server's ALTER COLUMN and Oracle's MODIFY carry the whole definition in
// one statement that matches neither, and keep the verdict they have.
func fillsNullRows(node ast.Node) bool {
	alter, ok := node.(*ast.AlterTableNode)
	return ok && len(alter.Operations) == 1 && operationFillsNullRows(alter.Operations[0])
}

func operationFillsNullRows(operation ast.AlterOperation) bool {
	modify, ok := operation.(*ast.ModifyColumnOperation)
	return ok && notnullfill.FillsNullRows(modify)
}

// judgeNullFillPair judges the two statements a filled SET NOT NULL renders
// as, each for what it does (stokaro/ptah#3660).
//
// Read by its words alone, the fill is an UPDATE of the column's NULL rows. The SET NOT NULL
// after it reads as a statement that can fail on a NULL row, and the fill
// before it has just removed those rows. So the fill is a warning for the rows
// it rewrites, and the SET NOT NULL is safe. A NULL another session writes
// between the two still fails it, the window every fill-then-constrain
// migration has; the report judges the plan's statements, not concurrent
// writers.
//
// The fill is the one UPDATE the PostgreSQL renderer writes for a column
// modification, which is how it is told from the other statements here;
// [notnullfill.FillsNullRows] decided that the operation writes it.
func judgeNullFillPair(assessment *StatementAssessment, statement, target string) {
	words := rawWords(sqlutil.StripCommentsForDialect(statement, target))
	switch {
	case hasWordPrefix(words, "UPDATE"):
		assessment.Severity = Warning
		assessment.Reason = "UPDATE rewrites the column's NULL rows with its declared default before SET NOT NULL"
	case hasWordSequence(words, "SET", "NOT", "NULL"):
		assessment.Severity = Safe
		assessment.Reason = "SET NOT NULL follows the UPDATE that fills the column's NULL rows"
	case addsNotNullConstraint(words):
		assessment.Severity = Safe
		assessment.Reason = "ADD CONSTRAINT ... NOT NULL follows the UPDATE that fills the column's NULL rows"
	}
}

// AssessSQL returns a best-effort classification of rendered SQL statements
// for a target, one per statement, in input order with 1-based Index.
//
// A statement whose effect only its owner knows is classified by the owner's
// judgment ([lintext.FactSafetyEffect]), which takes the place of the reading
// of its words: a behavioral impact is a Warning and a destructive one
// Destructive. With a target, which accepts any name the runtime registers,
// the target's splitter judges every statement in one call, and a target whose
// splitter judges no safety effect leaves every statement to its words. Where
// the owner's lexing reads one statement as several, each piece is classified
// on its own, a piece the owner did not judge by its words, and the most
// severe piece decides. With
// an empty target, every owner that registers an annotator judges the
// statements, in one call, over a split that knows no dialect. Where several
// owners judge one statement, the most severe impact wins and their reasons
// are joined in target name order. A statement an owner declined to judge,
// because its own lexing reads the text otherwise, is Destructive, with the
// decline's reason after the judgments: its effect under that reading is not
// established.
//
// Every other statement is classified by its words, insensitive to its casing
// and layout, so the same statement classifies the same however it is spelled;
// one matching no known destructive or warning shape is reported Safe with the
// default reason. A drop of a view or a trigger that a later statement creates
// again, under the same name and for a trigger on the same table, replaces the
// object, and is rated as the drift report rates the change, a warning; with
// CASCADE it stays destructive, since it also drops the objects that depend on
// the dropped one.
//
// On a target whose text is T-SQL, such as sqlserver, a statement's words are
// read statement by statement as the server runs them. The text is cut where
// the migrator cuts it ([sqlutil.SplitSQLStatementsForDialect]), and every
// statement the server finds in each piece is classified, those an IF, a WHILE
// or a BEGIN ... END block runs included; the most severe decides. T-SQL needs
// no separator between statements, so `CREATE TABLE a (id int) TRUNCATE TABLE
// x` is destructive for its TRUNCATE. Text whose statement boundaries Ptah
// cannot find is Destructive, since what it runs is not established. The
// assessments stay one per input statement.
//
// Each assessment names the object its statement acts on in Subject, read
// from the statement's leading words as the target's lexer splits them.
//
// A missing context or runtime wraps [schemaext.ErrInvalidValue]; a target
// without a splitter wraps [ptah.run/core/ptaherr.ErrUnsupportedDialect]. A
// runtime error or cancellation returns no assessments.
func AssessSQL(ctx context.Context, runtime Runtime, target string, statements []string) ([]StatementAssessment, error) {
	judgments, err := judgeStatements(ctx, runtime, target, statements)
	if err != nil {
		return nil, err
	}
	assessments := make([]StatementAssessment, 0, len(statements))
	ownWords := make([]bool, 0, len(statements))
	for i, statement := range statements {
		assessment := assessStatement(statement, target, nodeKnowledge{}, judgments[i])
		assessment.Subject = statementSubject(statement, target)
		assessment.Index = i + 1
		assessments = append(assessments, assessment)
		ownWords = append(ownWords, judgments[i] == nil)
	}
	applyReplacements(assessments, statements, target, ownWords)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return assessments, nil
}

// assessStatement classifies one statement on target, knowing whether its
// operation leaves the column's nullability alone (see [assessRawSQL]). A
// statement no owner judged is read by its words (see [assessText]). One an
// owner judged a piece of is read piece by piece, as the owner's split reads
// it: a judged piece by the owner's judgment, and any other by its words, so
// the judgment of one piece does not hide what another does. The most severe
// piece decides.
func assessStatement(statement, target string, known nodeKnowledge, pieces []statementPiece) StatementAssessment {
	assessment := StatementAssessment{
		NodeType:  "sql",
		Statement: strings.TrimSpace(statement),
		Severity:  Safe,
		Reason:    safeReason,
	}
	if pieces == nil {
		return assessText(statement, target, assessment, known)
	}
	for _, piece := range pieces {
		verdict := StatementAssessment{Severity: Safe, Reason: safeReason}
		if piece.judgment != nil {
			verdict.Severity, verdict.Reason = piece.judgment.severity, piece.judgment.reason
		} else {
			verdict = assessText(piece.sql, target, verdict, known)
		}
		raiseAssessment(&assessment, verdict)
	}
	return assessment
}

// assessText classifies sql, the text of one statement on target, by its
// words with its comments set aside (see [assessRawSQL]), so a comment does
// not hide the words a statement starts with.
//
// T-SQL needs no separator between two statements, and a block, an IF or a
// WHILE runs the statements written in it, so the words a T-SQL statement
// starts with need not be what it runs: `CREATE TABLE a (id int) TRUNCATE
// TABLE x` is two statements, and `IF ... BEGIN DELETE FROM x END` deletes.
// On a target whose text is T-SQL (sqlserverbatch.Reads), sql is cut where
// the migrator cuts it ([sqlutil.SplitSQLStatementsForDialect]), and each
// statement the server runs from each piece, as sqlserverbatch.Leaves walks
// them, is classified by its words; the most severe decides. A piece whose
// statement boundaries the reader cannot find is destructive, since what it
// runs is not established.
func assessText(sql, target string, assessment StatementAssessment, known nodeKnowledge) StatementAssessment {
	if !sqlserverbatch.Reads(target) {
		return assessRawSQL(sqlutil.StripCommentsForDialect(sql, target), assessment, known)
	}
	for _, piece := range sqlutil.SplitSQLStatementsForDialect(sql, target) {
		// The renderer's batch that changes a default is an EXEC of text the
		// rating reads by its parts, and the walk below would read that
		// text's own statements instead.
		if judged, ok := assessSQLServerDefaultBatch(
			sqlutil.StripCommentsForDialect(piece, target),
			StatementAssessment{Severity: Safe, Reason: safeReason},
			known,
		); ok {
			raiseAssessment(&assessment, judged)
			continue
		}
		statements, err := sqlserverbatch.Read(piece)
		if err != nil {
			raiseAssessment(&assessment, StatementAssessment{Severity: Destructive, Reason: unreadableReason(err)})
			continue
		}
		for _, statement := range sqlserverbatch.Leaves(statements) {
			raiseAssessment(&assessment, assessRawSQL(
				sqlutil.StripCommentsForDialect(statement, target),
				StatementAssessment{Severity: Safe, Reason: safeReason},
				known,
			))
		}
	}
	return assessment
}

// unreadableReason is why T-SQL whose statement boundaries
// internal/sqlserverbatch cannot find is destructive: err says what the reader
// found.
func unreadableReason(err error) string {
	found := err.Error()
	if unreadable, ok := errors.AsType[*sqlserverbatch.UnreadableError](err); ok {
		found = unreadable.Reason
	}
	return "Ptah cannot find where the T-SQL statements in it begin and end (" + found +
		"), so what it runs is not established"
}

// safeReason is the reason of a statement nothing marks as risky.
const safeReason = "does not remove data or tighten constraints"

// collationChangeReason is why a change of a column's collation alone is a
// warning. A unique key rebuilt under the new collation can find duplicates:
// MySQL 8.4 answers a MODIFY from utf8mb4_bin to utf8mb4_general_ci on a
// UNIQUE column holding 'a' and 'A' with Error 1062, and PostgreSQL 18.6
// answers the change to a case-insensitive collation with `could not create
// unique index`.
const collationChangeReason = "the collation change rebuilds every index on the column, changes how its values " +
	"sort and compare, and fails where a unique key holds values the new collation finds equal"

// setsCollationReason is why a statement that writes a column's collation is a
// warning where nothing says whether the collation changes: MODIFY COLUMN
// restates a collation the column keeps, and so does a PostgreSQL TYPE clause
// on a column with a collation.
const setsCollationReason = "the statement sets a column's collation, which may change it: a changed collation " +
	"rebuilds every index on the column and fails where a unique key holds values the new collation finds equal"

// keptCollationReason is the reason of a statement that writes a column's
// collation where the node that rendered it says the collation is the one
// the column holds.
const keptCollationReason = "the statement restates the collation the column holds"

// tableCollationReason is why a change of a MySQL or MariaDB table's default
// collation is a warning. It rewrites no row, and the columns the table holds
// keep their collations, but every column later added or restated without a
// collation takes the new one: a plan that resets such columns rebuilds their
// indexes under it.
const tableCollationReason = "the statement changes the table's default collation: a column added or restated " +
	"without a collation takes it, and a unique key on such a column fails where it holds values the new collation finds equal"

// HighestAssessment returns the highest severity from statement assessments.
// Empty or nil assessments answer Safe; severities compare the way [Highest]
// documents.
func HighestAssessment(assessments []StatementAssessment) Severity {
	highest := Safe
	for _, assessment := range assessments {
		if severityOutranks(assessment.Severity, highest) {
			highest = assessment.Severity
		}
	}
	return highest
}

// HasDestructiveAssessment returns true when any statement is destructive:
// when [DestructiveAssessments] returns any.
func HasDestructiveAssessment(assessments []StatementAssessment) bool {
	return slices.ContainsFunc(assessments, isDestructive)
}

// DestructiveAssessments returns the assessments whose severity is
// [Destructive], in their order, in a new slice; assessments is not changed.
// It returns nil when none is.
func DestructiveAssessments(assessments []StatementAssessment) []StatementAssessment {
	var destructive []StatementAssessment
	for _, assessment := range assessments {
		if isDestructive(assessment) {
			destructive = append(destructive, assessment)
		}
	}
	return destructive
}

// isDestructive is the one test of whether an assessment is destructive, so
// a check that stops a plan and the list a refusal names cannot disagree.
func isDestructive(assessment StatementAssessment) bool {
	return assessment.Severity == Destructive
}

// NewReport returns a machine-readable safety report envelope.
func NewReport(assessments []StatementAssessment) Report {
	return Report{
		Highest:     HighestAssessment(assessments),
		Destructive: HasDestructiveAssessment(assessments),
		Assessments: assessments,
	}
}

// RenderJSON writes a machine-readable safety report.
func RenderJSON(w io.Writer, assessments []StatementAssessment) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(NewReport(assessments))
}

// RenderText writes a compact text table for statement assessments. The
// subject column prints `-` for an assessment with no Subject.
func RenderText(w io.Writer, assessments []StatementAssessment) error {
	if len(assessments) == 0 {
		_, err := fmt.Fprintln(w, "Safety: no executable migration statements")
		return err
	}
	_, err := fmt.Fprintln(w, "Safety classification:")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, "  #  severity      subject                  reason")
	if err != nil {
		return err
	}
	for _, assessment := range assessments {
		if _, err := fmt.Fprintf(w, "  %-2d %-12s %-24s %s\n", assessment.Index, assessment.Severity, reportSubject(assessment), assessment.Reason); err != nil {
			return err
		}
		if assessment.Access == "" {
			continue
		}
		if _, err := fmt.Fprintf(w, "     access %s: %s\n", assessment.Access, assessment.AccessReason); err != nil {
			return err
		}
	}
	return nil
}

// RenderHTML writes a standalone HTML safety report. Its subject column
// prints `-` for an assessment with no Subject, as [RenderText] does.
//
// The document fetches nothing: its appearance is inlined from
// internal/htmlstyle, the same declaration the exported schema document and
// the database test report read, so "destructive" is the same red on all
// three.
//
// The shell is written directly and only the rows go through a template, so
// nothing trusted has to be handed to html/template as pre-escaped markup.
func RenderHTML(w io.Writer, assessments []StatementAssessment) error {
	if _, err := io.WriteString(w, htmlstyle.Head("Ptah migration safety report", reportCSS)); err != nil {
		return err
	}
	tmpl, err := template.New("safety-report").Funcs(template.FuncMap{"subject": reportSubject}).Parse(reportBodyHTML)
	if err != nil {
		return err
	}
	body := struct {
		Assessments []StatementAssessment
		Counts      severityCounts
	}{assessments, countBySeverity(assessments)}
	if err := tmpl.Execute(w, body); err != nil {
		return err
	}
	footer := htmlstyle.Footer("Rendered by Ptah from the planned migration. " +
		"This file is self-contained: opening it fetches nothing.")
	_, err = io.WriteString(w, footer+"</div></body>\n</html>\n")
	return err
}

// reportCSS is what this report adds to the shared appearance: the three
// severity words mapped onto the shared severity colors, and the statement
// column.
//
// The mapping lives here rather than as a method on the assessment because
// Severity is a fact about the change and the color is a fact about this page.
const reportCSS = `
.tag.safe { background: var(--ok-soft); border-color: transparent; color: var(--ok); }
.tag.warning { background: var(--warn-soft); border-color: transparent; color: var(--warn); }
.tag.destructive { background: var(--danger-soft); border-color: transparent; color: var(--danger); }
td.stmt pre { color: var(--text-dim); }
`

// severityCounts is how many statements fall in each level, for the strip above
// the table.
//
// A reader opens a safety report to find out whether anything is destructive,
// and the old report made them read every row to answer that.
type severityCounts struct {
	Total       int
	Safe        int
	Warning     int
	Destructive int
}

func countBySeverity(assessments []StatementAssessment) severityCounts {
	counts := severityCounts{Total: len(assessments)}
	for _, assessment := range assessments {
		switch assessment.Severity {
		case Destructive:
			counts.Destructive++
		case Warning:
			counts.Warning++
		default:
			counts.Safe++
		}
	}
	return counts
}

const reportBodyHTML = `<body><div class="page">
<h1>Migration safety report</h1>
<div class="lede">Planned statements, classified by what they remove or tighten</div>
<div class="stats">
<div class="stat"><div class="stat-n">{{.Counts.Total}}</div><div class="stat-l">statements</div></div>
<div class="stat"><div class="stat-n">{{.Counts.Safe}}</div><div class="stat-l">safe</div></div>
<div class="stat"><div class="stat-n">{{.Counts.Warning}}</div><div class="stat-l">warning</div></div>
<div class="stat"><div class="stat-n">{{.Counts.Destructive}}</div><div class="stat-l">destructive</div></div>
</div>
<h2>Statements</h2>
<div class="card"><div class="scroller"><table>
<thead><tr><th>#</th><th>Severity</th><th>Subject</th><th>Reason</th><th>Statement</th></tr></thead>
<tbody>
{{range .Assessments}}
<tr>
<td class="num">{{.Index}}</td>
<td><span class="tag {{.Severity}}">{{.Severity}}</span></td>
<td class="name">{{subject .}}</td>
<td class="comment">{{.Reason}}{{if .Access}}<div class="access">access {{.Access}}: {{.AccessReason}}</div>{{end}}</td>
<td class="stmt"><pre>{{.Statement}}</pre></td>
</tr>
{{end}}
</tbody>
</table></div></div>
`

func assessNode(node ast.Node) StatementAssessment {
	assessment := StatementAssessment{
		NodeType: fmt.Sprintf("%T", node),
		Subject:  nodeSubject(node),
		Severity: Safe,
		Reason:   "does not remove data or tighten constraints",
	}
	if reason, dropped := destructiveDrop(node); dropped {
		assessment.Severity, assessment.Reason = Destructive, reason
		return assessment
	}

	switch n := node.(type) {
	case *ast.StatementList:
		return assessStatementList(n, assessment)
	case *ast.ExtensionStatement, *ast.ExtensionAlterOperation:
		verdict := classifyExtensionNode(node)
		assessment.Severity, assessment.Reason = verdict.severity, verdict.reason
		combineAccess(&assessment, verdict.access.Access, verdict.access.Reason)
	case *ast.AlterTableNode:
		// A typed nil ALTER TABLE carries no operation. A statement list that
		// holds one beside an owner operation is assessed as a whole when it
		// fails closed, so it must not be dereferenced.
		if n == nil {
			return assessment
		}
		return assessAlterTable(n, assessment)
	case *ast.DropTypeNode:
		assessment.Severity = Destructive
		assessment.Reason = "DROP TYPE removes an existing database type"
	case *ast.AlterTableDisableRLSNode:
		assessment.Severity = Destructive
		assessment.Reason = "DISABLE ROW LEVEL SECURITY removes an access-control protection"
	case *ast.AlterTableForceRLSNode:
		if n.NoForce {
			assessment.Severity = Destructive
			assessment.Reason = noForceReason
		}
	case *ast.RevokePrivilegeNode:
		assessment.Severity = Warning
		assessment.Reason = revokeReason
	case *ast.DenyPrivilegeNode:
		assessment.Severity = Warning
		assessment.Reason = denyReason
	case *ast.AlterOwnerNode, *ast.CreateViewNode, *ast.CreateMaterializedViewNode:
		assessment = assessOwnerChange(n, assessment)
	case *ast.RevokeRoleMembershipNode:
		assessment.Severity = Warning
		assessment.Reason = revokeMembershipReason
	case *ast.IndexNode:
		if n.Unique {
			assessment.Severity = Warning
			assessment.Reason = "CREATE UNIQUE INDEX can fail on existing duplicate values"
		}
	case *ast.DropIndexNode:
		if n.EnforcesUniqueConstraint {
			assessment.Severity = Destructive
			assessment.Reason = "DROP INDEX removes the uniqueness a UNIQUE constraint enforces"
			return assessment
		}
		assessment.Severity = Warning
		assessment.Reason = "DROP INDEX can affect query plans and constraints"
	case *ast.AlterTypeNode:
		return assessAlterType(n, assessment)
	case *ast.RawSQLNode:
		assessment.Statement = n.SQL
		return assessRawSQL(n.SQL, assessment, nodeKnowledge{})
	}
	return assessment
}

// destructiveDrop is the reason of a statement that drops an object and always
// removes data or behavior with it, and false for any other node.
func destructiveDrop(node ast.Node) (reason string, dropped bool) {
	switch n := node.(type) {
	case *ast.DropTableNode:
		return "DROP TABLE removes the table and all rows", true
	case *ast.DropFunctionNode:
		if n.IsProcedure() {
			return dropProcedureReason, true
		}
		return dropFunctionReason, true
	case *ast.DropRoleNode:
		return "DROP ROLE removes an existing database principal", true
	case *ast.DropPolicyNode:
		return "DROP POLICY removes an access-control protection", true
	case *ast.DropSequenceNode:
		return dropSequenceReason, true
	case *ast.DropViewNode:
		return dropViewReason, true
	case *ast.DropMaterializedViewNode:
		return dropMaterializedViewReason, true
	case *ast.DropTriggerNode:
		return dropTriggerReason, true
	default:
		return "", false
	}
}

func assessStatementList(nodes *ast.StatementList, assessment StatementAssessment) StatementAssessment {
	if nodes != nil {
		for _, child := range nodes.Statements {
			raiseAssessment(&assessment, assessNode(child))
		}
	}
	return assessment
}

// assessAlterTable reads an owned operation through its owner's verdict and
// every other operation through classifyAlterOperation, which has no case for
// an owned one.
func assessAlterTable(n *ast.AlterTableNode, assessment StatementAssessment) StatementAssessment {
	for _, op := range n.Operations {
		if extension, ok := op.(*ast.ExtensionAlterOperation); ok {
			applyExtensionVerdict(&assessment, classifyExtensionNode(extension))
			continue
		}
		severity, reason := classifyAlterOperation(op)
		if severityRank(severity) > severityRank(assessment.Severity) {
			assessment.Severity = severity
			assessment.Reason = reason
		}
	}
	return assessment
}

func assessAlterType(n *ast.AlterTypeNode, assessment StatementAssessment) StatementAssessment {
	for _, op := range n.Operations {
		severity, reason := classifyTypeOperation(op)
		if severityRank(severity) > severityRank(assessment.Severity) {
			assessment.Severity = severity
			assessment.Reason = reason
		}
	}
	return assessment
}

func classifyAlterOperation(op ast.AlterOperation) (Severity, string) {
	switch o := op.(type) {
	case *ast.DropColumnOperation:
		return Destructive, "DROP COLUMN removes existing column data"
	case *ast.DropConstraintOperation:
		return Destructive, "DROP CONSTRAINT removes an existing data protection"
	case *ast.RenameColumnOperation:
		return Warning, "RENAME COLUMN can break deployed readers and writers"
	case *ast.RenameTableOperation:
		return Warning, "RENAME TABLE can break deployed readers and writers"
	case *ast.AddConstraintOperation:
		return Warning, "ADD CONSTRAINT can fail on existing rows"
	case *ast.AddColumnOperation:
		if o.Column != nil && !o.Column.Nullable {
			return Warning, "ADD COLUMN with NOT NULL can fail on existing rows"
		}
		return Safe, "ADD COLUMN is additive"
	case *ast.ModifyColumnOperation:
		return classifyModifyColumn(o)
	case *ast.AlterColumnOperation:
		return classifyAlterColumn(o)
	case *ast.AlterGeneratedColumnExpressionOperation:
		return Warning, "SET EXPRESSION rewrites generated column values"
	case *ast.ReplaceIndexOperation:
		return classifyReplaceIndex(o)
	case *ast.AlterIndexVisibilityOperation:
		return Warning, "ALTER INDEX changes which index the optimizer can use, and so query plans"
	case *ast.SetTableCollationOperation:
		return Warning, tableCollationReason
	default:
		return Safe, "does not remove data or tighten constraints"
	}
}

// classifyReplaceIndex judges an index dropped and added again in one
// statement, as a DROP INDEX and the CREATE INDEX after it are judged.
func classifyReplaceIndex(op *ast.ReplaceIndexOperation) (Severity, string) {
	unique := op.Index != nil && op.Index.Unique
	switch {
	case op.DropsUniqueConstraint && !unique:
		return Destructive, "the index rebuild removes the uniqueness a UNIQUE constraint enforces"
	case unique:
		return Warning, "rebuilding a UNIQUE index can fail on existing duplicate values"
	default:
		return Warning, "rebuilding an index can affect query plans and constraints"
	}
}

func classifyModifyColumn(op *ast.ModifyColumnOperation) (Severity, string) {
	if op == nil || op.Column == nil {
		return Warning, "column modification needs manual review"
	}
	if reason := lostByModification(op); reason != "" {
		return Destructive, reason
	}
	if op.PreviousType != "" && !sameType(op.PreviousType, op.Column.Type) {
		return Warning, fmt.Sprintf("column type changes from %s to %s", op.PreviousType, op.Column.Type)
	}
	// A modification that says which properties it changes is judged by
	// those. Judged by the column alone, every NOT NULL column reads as a SET
	// NOT NULL, and a plan whose only statement is SET DEFAULT is reported as
	// one that can fail on NULL rows (stokaro/ptah#3645).
	if !op.Column.Nullable && (!op.HasChanged || op.Changed.Nullability) {
		return Warning, "SET NOT NULL can fail when existing rows contain NULL"
	}
	if op.HasChanged && op.Changed.Default && !op.Changed.Type && !op.Changed.Nullability {
		return classifyDefaultChange(op.Column)
	}
	// A lossless character set change keeps every value, so the collation it
	// carries is the only risk left.
	if losslessCharsetChange(op.PreviousCharset, op.Charset) {
		return Warning, collationChangeReason
	}
	if op.HasChanged && op.Changed == (ast.ColumnProperties{Collation: true}) {
		return Warning, collationChangeReason
	}
	return Warning, "column modification needs manual review"
}

// lostByModification is why a column modification is destructive, and empty for one
// that is not.
func lostByModification(op *ast.ModifyColumnOperation) string {
	if op.RemovesCheckProtection {
		return "MODIFY COLUMN removes an existing CHECK protection"
	}
	if op.PreviousCharset != "" && op.Charset != "" && !losslessCharsetChange(op.PreviousCharset, op.Charset) {
		return fmt.Sprintf("the column's character set changes from %s to %s: the server converts every value, "+
			"and the statement fails on a character %s cannot hold, or loses it where the session is not strict",
			op.PreviousCharset, op.Charset, op.Charset)
	}
	if from, to, ok := typechange.VectorDimensionChange(op.PreviousType, op.Column.Type); ok {
		return fmt.Sprintf(
			"vector dimension changes from %d to %d: the server refuses the cast while any row holds a vector, "+
				"and every value has to be recomputed rather than converted", from, to)
	}
	if op.TypeNarrows || (!op.TypeNarrowingKnown && IsTypeNarrowing(op.PreviousType, op.Column.Type)) {
		return fmt.Sprintf("column type narrows from %s to %s", op.PreviousType, op.Column.Type)
	}
	if op.HasChanged && op.Changed.Identity && op.Column.IdentityGeneration == "" {
		return dropIdentityReason
	}
	if op.HasPreviousNullable && !op.PreviousNullable && op.Column.Nullable {
		return "DROP NOT NULL removes a column-level data protection"
	}
	return ""
}

// classifyDefaultChange judges a modification that changes only the default.
// Neither direction touches a stored row; dropping one changes what an INSERT
// that leaves the column out writes, and on a NOT NULL column makes it fail.
func classifyDefaultChange(column *ast.ColumnNode) (Severity, string) {
	if column.Default == nil {
		return Warning, dropDefaultReason
	}
	return Safe, "SET DEFAULT changes only rows inserted later"
}

// dropDefaultReason is why dropping a column's default is a warning, in the
// words the AST and the SQL-text classifiers both report. It holds for a serial
// column too: the statement leaves the sequence and every row in place, and an
// insert that leaves the column out then fails on NOT NULL or writes NULL. Where
// the plan drops the sequence as well, DROP SEQUENCE is what makes it destructive.
const dropDefaultReason = "DROP DEFAULT can break writers that leave the column out"

// dropIdentityReason is why dropping a column's identity is destructive, in the
// words the AST and the SQL-text classifiers both report. The server drops the
// identity's sequence with it, so it is judged as DROP SEQUENCE is: measured on
// PostgreSQL 17.11 no sequence remains, and an insert that leaves a NOT NULL column
// out then answers 23502.
const dropIdentityReason = "DROP IDENTITY removes the sequence that fills the column and its position; " +
	"an insert that leaves the column out fails, and one created again can hand out a key a row already holds"

// The reasons a change of generation is a warning: no row changes, and a writer
// that worked before the change can stop working after it.
const (
	generatedAlwaysReason    = "GENERATED ALWAYS refuses an insert that names the column"
	generatedByDefaultReason = "GENERATED BY DEFAULT accepts an insert that names the column, " +
		"and a value it names can collide with one the sequence hands out later"
)

// classifyAlterColumn judges an ALTER COLUMN action. Dropping the default and
// adding an identity that is generated always are judged by what an insert
// does after them, as the words of the statement are judged; an identity
// generated by default accepts every insert the column accepted before it.
// The other actions are left to the words of the statement they render, which
// name them.
func classifyAlterColumn(op *ast.AlterColumnOperation) (Severity, string) {
	switch {
	case op.Action == ast.AlterColumnDropDefault:
		return Warning, dropDefaultReason
	case op.Action == ast.AlterColumnAddIdentity && strings.EqualFold(strings.TrimSpace(op.IdentityGeneration), "ALWAYS"):
		return Warning, generatedAlwaysReason
	default:
		return Safe, "does not remove data or tighten constraints"
	}
}

func classifyTypeOperation(op ast.TypeOperation) (Severity, string) {
	switch op.(type) {
	case *ast.RenameEnumValueOperation:
		return Warning, "RENAME VALUE can break deployed readers and writers"
	case *ast.RenameTypeOperation:
		return Warning, "RENAME TYPE can break deployed readers and writers"
	case *ast.AddEnumValueOperation:
		return Warning, "ADD VALUE can affect cross-version enum compatibility"
	default:
		return Safe, "type change is additive"
	}
}

// nodeKnowledge is what the node that rendered a statement establishes and the
// statement's words cannot say. The zero value is a statement no node
// rendered.
type nodeKnowledge struct {
	// keepsNullability says the statement comes from a column modification
	// that states its changes and leaves nullability alone, so a NOT NULL it
	// restates is the column's existing constraint and not a new one.
	keepsNullability bool
	// settlesCollation says every column modification of the node states
	// whether the column's collation changes, so the node's own verdict rates
	// a COLLATE the statement writes, and the words do not.
	settlesCollation bool
}

// assessRawSQL classifies one statement by its words, which every dialect
// shares; a statement only its owner recognizes is the owner's to judge (see
// [AssessSQL]). known is what the node that rendered it establishes. The
// batch with which the SQL Server renderer changes a default is the exception
// ([assessSQLServerDefaultBatch]).
func assessRawSQL(sql string, assessment StatementAssessment, known nodeKnowledge) StatementAssessment {
	if judged, ok := assessSQLServerDefaultBatch(sql, assessment, known); ok {
		return judged
	}
	words := rawWords(sql)
	statements := lintscan.Split(sql, lintscan.ForDialect(""))

	if reason, found := destructivePrefixReason(words); found {
		assessment.Severity = Destructive
		assessment.Reason = reason
		return assessment
	}
	if reason, found := removesRowsReason(statements); found {
		assessment.Severity = Destructive
		assessment.Reason = reason
		return assessment
	}
	switch {
	case hasWordSequence(words, "DISABLE", "ROW", "LEVEL", "SECURITY"):
		assessment.Severity = Destructive
		assessment.Reason = "DISABLE ROW LEVEL SECURITY removes an access-control protection"
	case hasWordSequence(words, "NO", "FORCE", "ROW", "LEVEL", "SECURITY"):
		assessment.Severity = Destructive
		assessment.Reason = noForceReason
	case hasWordSequence(words, "DROP", "COLUMN"), dropsColumnWithoutKeyword(sql):
		assessment.Severity = Destructive
		assessment.Reason = "DROP COLUMN removes existing column data"
	case hasWordSequence(words, "DROP", "CONSTRAINT"):
		assessment.Severity = Destructive
		assessment.Reason = "DROP CONSTRAINT removes an existing data protection"
	case hasWordSequence(words, "DROP", "NOT", "NULL"):
		assessment.Severity = Destructive
		assessment.Reason = "DROP NOT NULL removes an existing data protection"
	case hasWordSequence(words, "DROP", "VALUE"), hasWordSequence(words, "DELETE", "FROM", "PG_ENUM"):
		assessment.Severity = Destructive
		assessment.Reason = "removing an enum value can invalidate existing rows"
	case replacesInPlace(words) != "":
		kind := replacesInPlace(words)
		assessment.Severity = modifiedSeverity(replaceableKinds[kind])
		assessment.Reason = inPlaceReplacementReason(kind)
	case accessChangeReason(words) != "":
		assessment.Severity = Warning
		assessment.Reason = accessChangeReason(words)
	case hasWordSequence(words, "RENAME", "COLUMN"), hasWordSequence(words, "RENAME", "TO"):
		assessment.Severity = Warning
		assessment.Reason = "rename can break deployed readers and writers"
	case hasWordSequence(words, "SET", "NOT", "NULL"):
		assessment.Severity = Warning
		assessment.Reason = "SET NOT NULL can fail when existing rows contain NULL"
	case addsNotNullConstraint(words):
		assessment.Severity = Warning
		assessment.Reason = "ADD CONSTRAINT ... NOT NULL can fail when existing rows contain NULL"
	case !known.keepsNullability && restatesNotNull(sql):
		assessment.Severity = Warning
		assessment.Reason, _ = restatedNotNullReason(sql)
	case hasWordPrefix(words, "CREATE", "UNIQUE", "INDEX"):
		assessment.Severity = Warning
		assessment.Reason = "CREATE UNIQUE INDEX can fail on existing duplicate values"
	// Last, so a statement it rates would be safe without it, and a node's
	// verdict on the collation can take its place ([Fold]).
	case collationReason(sql, known) != "":
		assessment.Severity = Warning
		assessment.Reason = collationReason(sql, known)
	}
	for _, statement := range statements {
		raiseAssessment(&assessment, nextInsertVerdict(statement.Words))
	}
	return assessment
}

// removesRowsReason returns why a statement that removes rows no condition
// selects is destructive: a DELETE with no WHERE clause of its own, and a
// MERGE with a DELETE arm. Each is read by the scanner's words, so a comment
// neither hides the statement nor stands for its WHERE clause, and a WITH
// clause in front of it is set aside after its queries are read the same
// way, since a query a WITH clause defines may itself be a DELETE.
func removesRowsReason(statements []lintext.Statement) (string, bool) {
	for _, statement := range statements {
		if reason, found := removesRows(statement.Words); found {
			return reason, true
		}
	}
	return "", false
}

// removesRows is [removesRowsReason] for the words of one statement or of one
// query a WITH clause defines. A WHERE counts only outside every parenthesis
// and bracket: one inside a subquery selects that subquery's rows, and
// [where] is a name.
func removesRows(words []string) (string, bool) {
	for _, query := range withQueries(words) {
		if reason, found := removesRows(query); found {
			return reason, true
		}
	}
	words = afterWithClause(words)
	switch {
	case hasWordPrefix(words, "DELETE") && !hasTopLevelWord(words, "WHERE"):
		return deleteWithoutWhereReason, true
	case hasWordPrefix(words, "MERGE") && hasTopLevelWord(words, "DELETE"):
		return mergeDeleteReason, true
	}
	return "", false
}

// hasTopLevelWord reports whether word is one of words outside every
// parenthesis and every bracket.
func hasTopLevelWord(words []string, word string) bool {
	depth := 0
	for _, w := range words {
		switch w {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		default:
			if depth == 0 && w == word {
				return true
			}
		}
	}
	return false
}

// withQueries returns the words of each query the WITH clause that words
// start with defines: what stands in the parentheses after AS, or after AS
// MATERIALIZED and AS NOT MATERIALIZED. Words that do not start with WITH
// define none.
func withQueries(words []string) [][]string {
	if !hasWordPrefix(words, "WITH") {
		return nil
	}
	var queries [][]string
	depth, start := 0, -1
	for i, word := range words {
		switch word {
		case "(":
			if depth == 0 && i > 0 && (words[i-1] == "AS" || words[i-1] == "MATERIALIZED") {
				start = i + 1
			}
			depth++
		case ")":
			depth--
			if depth != 0 {
				continue
			}
			if start >= 0 {
				queries = append(queries, words[start:i])
				start = -1
			}
			if i+1 < len(words) && words[i+1] != "," && words[i+1] != "AS" {
				return queries
			}
		}
	}
	return queries
}

// afterWithClause returns the scanner's words of a statement without the WITH
// clause it starts with: WITH, then each common table expression through the
// parenthesis that closes its query, separated by commas. A parenthesis
// followed by AS closes a list of column names, not the query. Words that do
// not start with WITH are returned as they are.
func afterWithClause(words []string) []string {
	if !hasWordPrefix(words, "WITH") {
		return words
	}
	depth := 0
	for i, word := range words {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 && i+1 < len(words) && words[i+1] != "," && words[i+1] != "AS" {
				return words[i+1:]
			}
		}
	}
	return nil
}

// collationReason is the reason a statement that sets a collation is rated a
// warning, and empty for one that sets none: a column's collation, unless the
// node that rendered the statement settles it, or the table's default
// collation.
func collationReason(sql string, known nodeKnowledge) string {
	switch {
	case !known.settlesCollation && setsColumnCollation(sql):
		return setsCollationReason
	case setsTableCollation(sql):
		return tableCollationReason
	default:
		return ""
	}
}

// setsTableCollation reports whether statement changes the default collation
// of a MySQL or MariaDB table: an ALTER TABLE with a clause of table options
// that names a COLLATE, CHARSET or CHARACTER SET option, which also selects
// the character set's default collation. The clause may stand alone or beside
// clauses that change columns, as in the statement a plan writes for a table
// and the columns that take its default:
// `ALTER TABLE t COLLATE utf8mb4_bin, MODIFY COLUMN n varchar(20)`. An option
// may be written `COLLATE x` or `COLLATE=x`. The clauses are read as
// [alterTableClauses] splits them, so the word inside a string literal, such
// as a table comment, is not an option.
func setsTableCollation(statement string) bool {
	for i, clause := range alterTableClauses(statement) {
		if i == 0 && len(clause) > 0 {
			clause = clause[1:]
		}
		if namesCollationOption(clause) {
			return true
		}
	}
	return false
}

// namesCollationOption reports whether clause is a clause of table options
// that names a collation or a character set. A clause that adds, alters,
// modifies, changes, retypes or converts a column is not one: its COLLATE or
// CHARACTER SET is the column's.
func namesCollationOption(clause []string) bool {
	option := false
	for j, word := range clause {
		if slices.Contains([]string{"ADD", "ALTER", "MODIFY", "CHANGE", "TYPE", "CONVERT"}, word) {
			return false
		}
		if isTableOptionWord(word, "COLLATE") || isTableOptionWord(word, "CHARSET") ||
			word == "CHARACTER" && j+1 < len(clause) && isTableOptionWord(clause[j+1], "SET") {
			option = true
		}
	}
	return option
}

// isTableOptionWord reports whether word is the table option name, alone or
// joined to its value by `=`.
func isTableOptionWord(word, name string) bool {
	return word == name || strings.HasPrefix(word, name+"=")
}

// setsColumnCollation reports whether statement writes the collation of a
// column that exists: a clause that restates or retypes a column with a
// COLLATE, which is PostgreSQL's ALTER [COLUMN] ... TYPE ... COLLATE and
// MySQL's MODIFY or CHANGE with a COLLATE, or MySQL's CONVERT TO CHARACTER SET,
// which gives every character column of the table a collation. The clauses are
// read as [alterTableClauses] splits them, so a COLLATE inside a string
// literal, such as a COMMENT or a DEFAULT, or a quoted identifier is not one. A
// COLLATE in a CREATE TABLE, in a new column or in a table's default options
// changes no column that holds rows.
func setsColumnCollation(statement string) bool {
	for _, clause := range alterTableClauses(statement) {
		if hasWordSequence(clause, "CONVERT", "TO") {
			return true
		}
		if !slices.Contains(clause, "COLLATE") {
			continue
		}
		if slices.Contains(clause, "MODIFY") || slices.Contains(clause, "CHANGE") ||
			slices.Contains(clause, "ALTER") && slices.Contains(clause, "TYPE") {
			return true
		}
	}
	return false
}

// settlesCollation reports whether node is an ALTER TABLE whose column
// modifications all state what they change, collation included; see
// [nodeKnowledge].
func settlesCollation(node ast.Node) bool {
	alter, ok := node.(*ast.AlterTableNode)
	if !ok || alter == nil || ast.PlacementOf(node) != ast.NoExtension {
		return false
	}
	modifies := false
	for _, operation := range alter.Operations {
		if modify, isModify := operation.(*ast.ModifyColumnOperation); isModify {
			if !modify.HasChanged {
				return false
			}
			modifies = true
		}
	}
	return modifies
}

// keepsCollation reports whether node settles the collation of every column
// it modifies and changes none of them.
func keepsCollation(node ast.Node) bool {
	if !settlesCollation(node) {
		return false
	}
	for _, operation := range node.(*ast.AlterTableNode).Operations {
		if modify, isModify := operation.(*ast.ModifyColumnOperation); isModify && modify.Changed.Collation {
			return false
		}
	}
	return true
}

// accessChangeReason is why a raw statement that changes who may reach an
// object is a warning: a REVOKE, a DENY, an OWNER TO, or an ALTER GROUP ...
// DROP USER. A saved plan file reaches the check as text, so a DENY there is
// rated as the node the plan built it from is.
// It is empty for any other statement.
func accessChangeReason(words []string) string {
	switch {
	case hasWordPrefix(words, "REVOKE"):
		return revokeReason
	case hasWordPrefix(words, "DENY"):
		return denyReason
	case hasWordPrefix(words, "ALTER") && hasWordSequence(words, "OWNER", "TO"):
		return ownerReason
	case hasWordPrefix(words, "ALTER", "GROUP") && hasWordSequence(words, "DROP", "USER"):
		return revokeMembershipReason
	}
	return ""
}

// assessOwnerChange rates a node that gives an object to a role: a change of
// owner, or a view a rebuild gives back to the role that owned it before the
// drop. A view node that names no owner keeps assessment as it is.
func assessOwnerChange(node ast.Node, assessment StatementAssessment) StatementAssessment {
	switch {
	case restoresOwner(node):
		assessment.Severity, assessment.Reason = Warning, restoreOwnerReason
	case givesOwnerAway(node):
		assessment.Severity, assessment.Reason = Warning, ownerReason
	}
	return assessment
}

// restoresOwner reports whether node gives a view it creates again back to
// the role that owned it before the plan dropped it. Nothing changes hands:
// the role that owned the view owns it again.
func restoresOwner(node ast.Node) bool {
	switch n := node.(type) {
	case *ast.CreateViewNode:
		return n.Owner != "" && n.OwnerRestored
	case *ast.CreateMaterializedViewNode:
		return n.Owner != "" && n.OwnerRestored
	}
	return false
}

// givesOwnerAway reports whether node gives an object to a role: an ALTER ...
// OWNER TO, or the CREATE of a view or a materialized view that names its
// owner, which the renderer follows with one.
func givesOwnerAway(node ast.Node) bool {
	switch n := node.(type) {
	case *ast.AlterOwnerNode:
		return true
	case *ast.CreateViewNode:
		return n.Owner != ""
	case *ast.CreateMaterializedViewNode:
		return n.Owner != ""
	}
	return false
}

// nextInsertVerdict judges an ALTER by what an insert does after it, which is all a
// change of a column's default or identity does: no stored row changes. It answers a
// zero assessment for any other statement. words are the scanner's, so a comment above
// the statement does not hide its ALTER and a string or a comment that holds these
// words is not read as them. A statement that is not an ALTER may hold them in a routine
// body, where they say nothing about what it does.
func nextInsertVerdict(words []string) StatementAssessment {
	switch {
	case !hasWordPrefix(words, "ALTER"):
		return StatementAssessment{}
	case hasWordSequence(words, "DROP", "IDENTITY"):
		return StatementAssessment{Severity: Destructive, Reason: dropIdentityReason}
	case hasWordSequence(words, "DROP", "DEFAULT"):
		return StatementAssessment{Severity: Warning, Reason: dropDefaultReason}
	case hasWordSequence(words, "SET", "GENERATED", "ALWAYS"), hasWordSequence(words, "ADD", "GENERATED", "ALWAYS"):
		return StatementAssessment{Severity: Warning, Reason: generatedAlwaysReason}
	case hasWordSequence(words, "SET", "GENERATED", "BY", "DEFAULT"):
		return StatementAssessment{Severity: Warning, Reason: generatedByDefaultReason}
	default:
		return StatementAssessment{}
	}
}

// notColumnDrops are the words that follow an ALTER TABLE's DROP when it
// drops something other than a column, in a dialect Ptah reads: an index, a
// key, a constraint, a partition or a projection, a YDB changefeed, a Spanner
// row deletion policy (`DROP ROW DELETION POLICY`, and `DROP TTL` in its
// PostgreSQL dialect), Oracle's unused columns, MariaDB's system versioning,
// and the property an ALTER COLUMN clause drops, such as its default. The
// list holds for every dialect, so a column named by one of these words and
// dropped without COLUMN is read as the other object.
var notColumnDrops = []string{
	"CHANGEFEED", "CHECK", "COLUMN", "CONSTRAINT", "DEFAULT", "DETACHED", "EXPRESSION", "FAMILY",
	"FOREIGN", "HIDDEN", "IDENTITY", "INDEX", "KEY", "MASKED", "NOT", "PART", "PARTITION", "PERIOD",
	"PERSISTED", "PRIMARY", "PROJECTION", "ROW", "ROWGUIDCOL", "SPARSE", "STATISTICS", "SUBPARTITION",
	"SYSTEM", "TTL", "UNIQUE", "UNUSED",
}

// dropsColumnWithoutKeyword reports whether an ALTER TABLE statement drops a
// column without the COLUMN keyword, which PostgreSQL, CockroachDB, MySQL,
// MariaDB and SQLite take as `DROP name` and `DROP IF EXISTS name`, and Oracle
// as `DROP (name, ...)`. Any word but those of [notColumnDrops] after DROP is
// the column's name. On SQL Server the same spelling drops the constraint it
// names, which is destructive as well.
//
// The statement is read as lint reads one with no dialect, so a DROP inside a
// string literal or a comment is not a DROP, and keywords are compared in
// ASCII alone: a column named with a letter that only uppercases to ASCII,
// such as U+017F, is no keyword.
func dropsColumnWithoutKeyword(sql string) bool {
	for _, statement := range lintscan.Split(sql, lintscan.ForDialect("")) {
		words := statement.SourceWords
		if len(words) < 2 || asciiUpper(words[0]) != "ALTER" || asciiUpper(words[1]) != "TABLE" {
			continue
		}
		for i := 2; i+1 < len(words); i++ {
			if asciiUpper(words[i]) == "DROP" && !slices.Contains(notColumnDrops, asciiUpper(words[i+1])) {
				return true
			}
		}
	}
	return false
}

// assessSQLServerDefaultBatch assesses sql, and reports whether it is the
// batch the SQL Server renderer writes to drop or replace a column's default.
// It is read here rather than by its owner. A default is a constraint the
// server named, so the batch reads the name from sys.default_constraints and
// drops the constraint, and read by its words that is a DROP CONSTRAINT,
// which removes a data protection. A default constrains
// no row. An owner's judgment can only raise a verdict to a warning or above
// (ptah.run/core/lintext.FactSafetyEffect), so it cannot say that replacing a
// default is safe, which is how setting one reads on every other engine.
// internal/sqlserverexec renders the batch and reads it back, byte for byte,
// for this assessment and for the dev replay guard alike; a batch that differs
// in any byte is read by its words. A dropped default reads as it does
// everywhere else, and a replaced one as the statements that add the new
// default: the expression is text the server reads as SQL, so a statement
// written into it is read as it would be on its own.
func assessSQLServerDefaultBatch(sql string, assessment StatementAssessment, known nodeKnowledge) (StatementAssessment, bool) {
	if _, drops := sqlserverexec.ReadDefaultDrop(sql); drops {
		assessment.Severity = Warning
		assessment.Reason = dropDefaultReason
		return assessment, true
	}
	replace, replaces := sqlserverexec.ReadDefaultReplace(sql)
	if !replaces {
		return assessment, false
	}
	add := sqlserverexec.AddDefault(replace.Table, replace.Column, replace.Name, replace.Expression)
	for _, statement := range lintscan.Split(add, lintscan.ForDialect("")) {
		raiseAssessment(&assessment, assessRawSQL(statement.SQL, StatementAssessment{Severity: Safe, Reason: safeReason}, known))
	}
	return assessment, true
}

// asciiUpper upper-cases the ASCII letters of word and leaves every other
// rune as it is, so a keyword comparison cannot match a name that only
// Unicode case mapping turns into the keyword.
func asciiUpper(word string) string {
	return strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' {
			return r - ('a' - 'A')
		}
		return r
	}, word)
}

// Fold raises target to source: the severity and its reason only rise, and
// the strongest access assessment either carries is kept. Index, NodeType,
// Subject, and Statement remain target's own. A caller uses it to attach an
// owner's verdict to the same statement classified from its text alone.
//
// One verdict replaces the reading of the words rather than raising it: a
// [ColumnVerdicts] verdict on a column's collation, folded into a statement
// rated only for the COLLATE it writes. The words cannot tell a changed
// collation from one the column keeps, and the node that rendered the
// statement can, so a restated collation is safe and a changed one carries
// the node's reason.
func Fold(target *StatementAssessment, source StatementAssessment) {
	if target.Reason == setsCollationReason && (source.Reason == collationChangeReason || source.Reason == keptCollationReason) {
		combineAccess(target, source.Access, source.AccessReason)
		target.Severity, target.Reason = source.Severity, source.Reason
		return
	}
	raiseAssessment(target, source)
}

// raiseAssessment folds source into target: the severity only rises, and the
// strongest access assessment either carries is kept.
func raiseAssessment(target *StatementAssessment, source StatementAssessment) {
	combineAccess(target, source.Access, source.AccessReason)
	if severityRank(source.Severity) <= severityRank(target.Severity) {
		return
	}
	target.Severity = source.Severity
	target.Reason = source.Reason
}

// isTypeChangeSQL reports whether a statement changes a column's type or
// restates its whole definition, the statements the node's own verdict is
// folded into when a node renders several. A restatement carries whatever
// the operation changes, so its words alone under-report it: SQL Server's
// ALTER COLUMN [c] INT NULL reads safe and may drop a NOT NULL.
func isTypeChangeSQL(statement string) bool {
	words := rawWords(statement)
	return hasWordSequence(words, "ALTER", "COLUMN") && hasWordSequence(words, "TYPE") ||
		hasWordSequence(words, "MODIFY", "COLUMN") ||
		hasWordSequence(words, "CHANGE", "COLUMN") ||
		restatesColumn(statement)
}

func add(findings *[]Finding, category string, count int, severity Severity) {
	if count == 0 {
		return
	}
	*findings = append(*findings, Finding{
		Category: category,
		Count:    count,
		Severity: severity,
	})
}

func aggregate(findings []Finding) []Finding {
	byCategory := make(map[string]Finding, len(findings))
	for _, finding := range findings {
		existing, ok := byCategory[finding.Category]
		if !ok {
			byCategory[finding.Category] = finding
			continue
		}
		existing.Count += finding.Count
		if severityRank(finding.Severity) > severityRank(existing.Severity) {
			existing.Severity = finding.Severity
		}
		byCategory[finding.Category] = existing
	}

	out := make([]Finding, 0, len(byCategory))
	for _, finding := range byCategory {
		out = append(out, finding)
	}
	return out
}

// narrowedTypes counts the columns whose new type cannot hold every value of the old
// one: what the comparison established on the engine, and what the `type` entry says
// when a diff assembled by hand carries no such answer.
func narrowedTypes(columns []difftypes.ColumnDiff) int {
	narrowed := 0
	for _, column := range columns {
		before, after, ok := strings.Cut(column.Changes["type"], " -> ")
		if column.TypeNarrows || (column.PreviousType == "" && ok && IsTypeNarrowing(before, after)) {
			narrowed++
		}
	}
	return narrowed
}

// convertedCharsets counts the columns whose character set changes with
// their collation, except a lossless change that [losslessCharsetChange]
// exempts. Such a column is still one of the columns modified.
func convertedCharsets(columns []difftypes.ColumnDiff) int {
	converted := 0
	for _, column := range columns {
		if column.CharsetChange != nil && !losslessCharsetChange(column.CharsetChange.Current, column.CharsetChange.Desired) {
			converted++
		}
	}
	return converted
}

// losslessCharsetChange reports whether a column's change from one character
// set to another keeps every value it holds: each character the source set
// holds, the target set holds too, in bytes as well as characters. Only the
// pairs listed here qualify. latin1 is not one of them, because its characters
// take up to two bytes in utf8mb4, so a TEXT column can outgrow its type. An
// unknown pair is not lossless.
func losslessCharsetChange(from, to string) bool {
	from, to = strings.ToLower(from), strings.ToLower(to)
	switch from {
	case "ascii":
		return to == "utf8mb3" || to == "utf8mb4"
	case "utf8mb3":
		return to == "utf8mb4"
	}
	return false
}

// removedIdentities counts the columns that lose an identity and take none, whose
// `identity` entry the comparator writes as "always -> ".
func removedIdentities(columns []difftypes.ColumnDiff) int {
	removed := 0
	for _, column := range columns {
		if strings.HasSuffix(column.Changes["identity"], " -> ") {
			removed++
		}
	}
	return removed
}

// vectorDimensionChanges counts the columns whose pgvector dimension changes.
//
// The transition is read from the diff's own `type` entry, which the comparator
// writes as "old -> new". A column whose entry cannot be split that way is not
// counted: reporting a change nobody can name would be worse than reporting
// none, and the generic columns_modified finding still covers it.
func vectorDimensionChanges(columns []difftypes.ColumnDiff) int {
	changed := 0
	for _, column := range columns {
		before, after, ok := strings.Cut(column.Changes["type"], " -> ")
		if !ok {
			continue
		}
		if _, _, isVector := typechange.VectorDimensionChange(before, after); isVector {
			changed++
		}
	}
	return changed
}

func severityRank(severity Severity) int {
	return risk.Rank(severity)
}

func severityOutranks(candidate, current Severity) bool {
	candidateRank := severityRank(candidate)
	currentRank := severityRank(current)
	return candidateRank > currentRank ||
		(candidateRank == currentRank && candidate == Destructive && current != Destructive)
}

// IsTypeNarrowing reports whether changing from oldType to newType can lose
// data by reducing the representable range, length or temporal precision.
//
// A type that declares no size or precision holds what its engine says, so a transition
// that declares one on one side only answers false here: such a type narrows on one
// engine and widens on another, and a planned operation carries the comparison's answer
// in [ast.ModifyColumnOperation.TypeNarrows].
func IsTypeNarrowing(oldType, newType string) bool {
	return typechange.IsNarrowing(oldType, newType)
}

func sameType(left, right string) bool {
	return typechange.Same(left, right)
}

func rawWords(sql string) []string {
	replacer := strings.NewReplacer("(", " ", ")", " ", ",", " ", ";", " ", "\n", " ", "\t", " ")
	clean := replacer.Replace(strings.ToUpper(sql))
	return strings.Fields(clean)
}

// addsNotNullConstraint reports whether words hold the spelling of SET NOT NULL that
// names the constraint, `ADD CONSTRAINT name NOT NULL column`, or its unnamed
// form. It fails on a NULL row as SET NOT NULL does, measured on PostgreSQL 18.6.
func addsNotNullConstraint(words []string) bool {
	for i := range words {
		if hasWordPrefix(words[i:], "ADD", "NOT", "NULL") {
			return true
		}
		if hasWordPrefix(words[i:], "ADD", "CONSTRAINT") && i+3 < len(words) && hasWordPrefix(words[i+3:], "NOT", "NULL") {
			return true
		}
	}
	return false
}

func hasWordPrefix(words []string, prefix ...string) bool {
	if len(words) < len(prefix) {
		return false
	}
	for i, word := range prefix {
		if words[i] != word {
			return false
		}
	}
	return true
}

func hasWordSequence(words []string, sequence ...string) bool {
	if len(sequence) == 0 || len(words) < len(sequence) {
		return false
	}
	for i := 0; i <= len(words)-len(sequence); i++ {
		matched := true
		for j, word := range sequence {
			if words[i+j] != word {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// replaceTableReason is why replacing a table is destructive.
const replaceTableReason = "CREATE OR REPLACE TABLE drops the existing table and all its rows"

// deleteWithoutWhereReason is why a DELETE with no WHERE clause is
// destructive: no condition selects the rows it removes, so in its plain form
// it removes every row of its table, as TRUNCATE does. A DELETE with a WHERE
// clause is left to the reading of its words, which finds nothing in it: the
// DELETE of a row the declaration no longer holds carries the data stage's
// verdict instead, which only the plan knows.
const deleteWithoutWhereReason = "DELETE without a WHERE clause removes every row it reaches, every row of its table in the plain form"

// mergeDeleteReason is why a MERGE with a DELETE arm is destructive: the arm,
// THEN DELETE or the DELETE WHERE an Oracle UPDATE arm carries, removes every
// target row it matches, and under WHEN NOT MATCHED BY SOURCE every target row
// the source does not hold.
const mergeDeleteReason = "MERGE with a DELETE arm removes the target rows the arm matches, " +
	"every row the source does not hold under WHEN NOT MATCHED BY SOURCE"

// destructivePrefixes are the statements whose leading words alone make them
// destructive, each with the reason it reports, in the order
// [destructivePrefixReason] tries them.
//
// The two replace forms are MariaDB's and ClickHouse's CREATE OR REPLACE TABLE
// and ClickHouse's REPLACE TABLE. Each drops the table it names and creates an
// empty one: measured on MariaDB 11.8.9 and 12.3.3 and on ClickHouse 26.9.3, a
// table holding two rows holds none after any of them. MySQL and PostgreSQL
// refuse both forms as a syntax error, so reading the words the same way on
// every dialect costs nothing. Without them the statement reads as a CREATE
// TABLE and is reported Safe, and an edited plan that swaps a CREATE TABLE for
// one keeps its destructive=false marker.
//
// CREATE OR REPLACE TEMPORARY TABLE is left out. It replaces only a temporary
// table of the session: measured on MariaDB 12.3.3, over a table holding two
// rows it leaves both rows there once the temporary table is dropped.
var destructivePrefixes = []struct {
	words  []string
	reason string
}{
	{words: []string{"DROP", "TABLE"}, reason: "DROP TABLE removes the table and all rows"},
	{words: []string{"DROP", "DATABASE"}, reason: "DROP DATABASE removes the database and every object in it"},
	{words: []string{"DROP", "SCHEMA"}, reason: "DROP SCHEMA removes the schema and every object in it"},
	{words: []string{"CREATE", "OR", "REPLACE", "TABLE"}, reason: replaceTableReason},
	{words: []string{"REPLACE", "TABLE"}, reason: replaceTableReason},
	{words: []string{"DROP", "TYPE"}, reason: "DROP TYPE removes an existing database type"},
	{words: []string{"DROP", "EXTENSION"}, reason: "DROP EXTENSION removes database objects owned by the extension"},
	{words: []string{"DROP", "FUNCTION"}, reason: dropFunctionReason},
	{words: []string{"DROP", "PROCEDURE"}, reason: dropProcedureReason},
	{words: []string{"DROP", "ROLE"}, reason: "DROP ROLE removes an existing database principal"},
	{words: []string{"DROP", "POLICY"}, reason: "DROP POLICY removes an access-control protection"},
	{words: []string{"DROP", "SEQUENCE"}, reason: dropSequenceReason},
	{words: []string{"DROP", "VIEW"}, reason: dropViewReason},
	{words: []string{"DROP", "MATERIALIZED", "VIEW"}, reason: dropMaterializedViewReason},
	{words: []string{"DROP", "TRIGGER"}, reason: dropTriggerReason},
	{words: []string{"TRUNCATE"}, reason: "TRUNCATE removes all rows from a table"},
}

// destructivePrefixReason returns the reason of the first [destructivePrefixes]
// entry the statement's words start with.
func destructivePrefixReason(words []string) (string, bool) {
	for _, prefix := range destructivePrefixes {
		if hasWordPrefix(words, prefix.words...) {
			return prefix.reason, true
		}
	}
	return "", false
}

// noForceReason is why NO FORCE ROW LEVEL SECURITY is destructive, in the
// words both the AST and the SQL-text classifiers report.
const noForceReason = "NO FORCE ROW LEVEL SECURITY exempts the table owner from its policies"

// The reasons for the removals the drift report counts, in the words both the
// AST and the SQL-text classifiers report. A sequence, a view, a materialized
// view and a trigger hold what no declaration gives back, so dropping one is
// destructive, as [ClassifySchemaDiff] rates the removal, unless the plan
// creates the view or the trigger again (see [replacements]); a privilege and
// a membership hold nothing stored, so taking one away is a warning.
const (
	dropFunctionReason         = "DROP FUNCTION removes executable database behavior"
	dropProcedureReason        = "DROP PROCEDURE removes executable database behavior, and every caller of the procedure fails"
	dropSequenceReason         = "DROP SEQUENCE removes the sequence and its position; one created again can hand out a key a row already holds"
	dropViewReason             = "DROP VIEW removes a definition the plan cannot restore, and every query that reads the view fails"
	dropMaterializedViewReason = "DROP MATERIALIZED VIEW removes the view and the rows it holds"
	dropTriggerReason          = "DROP TRIGGER removes executable behavior from every write to its table"
	revokeReason               = "REVOKE takes away access a role may rely on"
	denyReason                 = "DENY withholds a privilege from the grantee and every member of it, whatever grant gives it"
	revokeMembershipReason     = "removing a member from a role takes away the privileges it held through the role"
	ownerReason                = "OWNER TO gives the object to another role: the role that owned it loses an owner's privileges, " +
		"and a view then reads its tables with the new owner's privileges"
	restoreOwnerReason = "OWNER TO gives the view the plan creates again back to the role that owned it before the drop, " +
		"which the declaration does not name: the view reads its tables with that role's privileges, as it did before"
)

// rlsForceDirections counts the FORCE changes that turn the flag on and off.
func rlsForceDirections(changes difftypes.RLSForceChanges) (forced, unforced int) {
	for _, change := range changes {
		if change.Forced {
			forced++
			continue
		}
		unforced++
	}
	return forced, unforced
}

func renderedFragmentStatements(result renderer.Result, index int, dialect string) []string {
	fragment := result.Fragments[index].SQL
	if result.ExecutableUnits {
		if fragment == "" {
			return nil
		}
		return []string{fragment}
	}
	statements := sqlutil.SplitSQLStatementsForDialect(fragment, dialect)
	if len(statements) == 0 && strings.TrimSpace(fragment) != "" {
		return []string{strings.TrimSpace(fragment)}
	}
	return statements
}
