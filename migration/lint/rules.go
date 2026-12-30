package lint

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemaext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/mytype"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/internal/tableref"
)

// Rules returns the rules a lint run with runtime applies: the rules this
// package checks itself, then every rule an engine owner publishes through
// runtime, in code order. It runs nothing, so a catalog reads it to enumerate
// what a run can report.
//
// An owner's rule carries neither [Rule.CheckStatement] nor [Rule.CheckFile]:
// the owner checks it once per run, through [lintext.Runtime.CheckMigrations],
// and an analysis reads its findings from that answer. The slice is rebuilt
// on every call. A nil runtime, and a runtime that cannot list its rules, is
// an error.
func Rules(runtime lintext.Runtime) ([]Rule, error) {
	if runtime == nil {
		return nil, errors.New("lint rules require an engine runtime")
	}
	owned, err := ownerRules(runtime)
	if err != nil {
		return nil, err
	}
	return append(builtinRules(), owned...), nil
}

// ownerRules are the rules every owner in runtime publishes, as rules of this
// package that name the targets each judges as its dialects.
func ownerRules(runtime lintext.Runtime) ([]Rule, error) {
	published, err := runtime.LintRules("")
	if err != nil {
		return nil, fmt.Errorf("read the lint rules the engine owners publish: %w", err)
	}
	rules := make([]Rule, 0, len(published))
	for _, rule := range published {
		input, err := ruleInputOf(rule.Input)
		if err != nil {
			return nil, fmt.Errorf("lint rule %s: %w", rule.Name, err)
		}
		rules = append(rules, Rule{
			Name:          rule.Name,
			Title:         rule.Title,
			Severity:      Severity(rule.Severity),
			Dialects:      slices.Clone(rule.Targets),
			AppliesToDown: rule.AppliesToDown,
			Input:         input,
			Subsumes:      slices.Clone(rule.Subsumes),
			owned:         true,
		})
	}
	return rules, nil
}

// ruleInputOf is the input of this package that a published input names.
func ruleInputOf(input lintext.Input) (RuleInput, error) {
	switch input {
	case lintext.InputStatementText:
		return InputStatementText, nil
	case lintext.InputRoutineBody:
		return InputRoutineBody, nil
	case lintext.InputBaselineSchema:
		return InputBaselineSchema, nil
	case lintext.InputBaselineRefinement:
		return InputBaselineRefinement, nil
	default:
		return 0, fmt.Errorf("unknown input %q", input)
	}
}

func cloneRule(rule Rule) Rule {
	rule.Dialects = slices.Clone(rule.Dialects)
	return rule
}

func cloneRules(rules []Rule) []Rule {
	cloned := make([]Rule, len(rules))
	for i, rule := range rules {
		cloned[i] = cloneRule(rule)
	}
	return cloned
}

func builtinRules() []Rule {
	var rules []Rule
	rules = append(rules, dataSafetyRules()...)
	rules = append(rules, constraintDeletionRules()...)
	rules = append(rules, dataDependentRules()...)
	rules = append(rules, historyRules()...)
	rules = append(rules, migrationFormRules()...)
	rules = append(rules, compatibilityRules()...)
	rules = append(rules, uniqueRules()...)
	rules = append(rules, notNullRules()...)
	rules = append(rules, namingRules()...)
	rules = append(rules, complexityRules()...)
	rules = append(rules, injectionRules()...)
	rules = append(rules, sqliteRules()...)
	rules = append(rules, transactionControlRules()...)
	rules = append(rules, atlasGapRules()...)
	rules = append(rules, extensionRules()...)
	rules = append(rules, batchFlowRules()...)
	rules = append(rules, misreadFileRules()...)
	return rules
}

func validateRule(rule Rule) error {
	if !lintext.CanonicalName(rule.Name) {
		return fmt.Errorf("rule name %q must be a category and a rule joined by a slash, such as %s: "+
			"lowercase letters and digits joined by single hyphens", rule.Name, exampleRuleName)
	}
	if _, declared := lintnames.CategoryFor(lintnames.CategoryOf(rule.Name)); !declared {
		return fmt.Errorf("rule %s names a category that is not declared; the categories are %s",
			rule.Name, strings.Join(lintnames.CategoryNames(), ", "))
	}
	if strings.TrimSpace(rule.Title) == "" {
		return fmt.Errorf("rule %s title is required", rule.Name)
	}
	switch rule.Severity {
	case SeverityInfo, SeverityWarning, SeverityError:
	default:
		return fmt.Errorf("rule %s has unsupported severity %q", rule.Name, rule.Severity)
	}
	if rule.owned {
		// Its owner checks it and names its baseline subjects in the answer,
		// so it carries no function for the checks below to require.
		return nil
	}
	if (rule.CheckStatement != nil) == (rule.CheckFile != nil) {
		return fmt.Errorf("rule %s must set exactly one checker", rule.Name)
	}
	// A declaration nothing enforces is a comment. These two make the input a
	// property of the rule the analysis can act on: a rule asking for the
	// baseline must say which statements it wants it for, or it would ask for
	// every version and resolve nothing; a rule that reads text must not carry
	// the predicate, or a reader has to work out which of the two fields is the
	// real answer (stokaro/ptah#1632).
	switch rule.Input {
	case InputBaselineSchema, InputBaselineRefinement:
		if rule.BaselineSubjects == nil {
			return fmt.Errorf(
				"rule %s declares the %s input and must set BaselineSubjects to say which statements need it",
				rule.Name, rule.Input)
		}
	case InputRoutineBody, InputExtensionAssessment:
		// No subjects predicate: which statements need a body is not a choice
		// the rule makes, it is which of them define a routine, and the
		// analysis already knows that (stokaro/ptah#2357). Which need the dev
		// database's extension answers is which of them install an extension.
		if rule.BaselineSubjects != nil {
			return fmt.Errorf(
				"rule %s sets BaselineSubjects but declares the %s input; set Input to InputBaselineSchema",
				rule.Name, rule.Input)
		}
	case InputStatementText:
		if rule.BaselineSubjects != nil {
			return fmt.Errorf(
				"rule %s sets BaselineSubjects but declares the %s input; set Input to InputBaselineSchema",
				rule.Name, rule.Input)
		}
	default:
		return fmt.Errorf("rule %s has unsupported input %d", rule.Name, rule.Input)
	}
	return nil
}

// validateRules refuses a rule that fails [validateRule], a name two rules
// share without sharing one hazard, and a subsumption of a rule nobody
// registers. Rules share a name when they report one hazard on different
// engines: their dialects must not overlap and their default severities must
// match, so a name has one meaning and one default on every engine.
func validateRules(rules []Rule) error {
	seen := make(map[string]Rule, len(rules))
	for i, rule := range rules {
		if err := validateRule(rule); err != nil {
			return err
		}
		for _, other := range rules[:i] {
			if other.Name != rule.Name {
				continue
			}
			if other.Severity != rule.Severity {
				return fmt.Errorf("rule %s is registered at severities %s and %s; one name has one default severity",
					rule.Name, other.Severity, rule.Severity)
			}
			if overlap := sharedDialect(other.Dialects, rule.Dialects); overlap != "" {
				return fmt.Errorf("duplicate rule %s: two rules of one name judge %s", rule.Name, overlap)
			}
		}
		seen[rule.Name] = rule
	}
	// A subsumption naming a rule nobody registers would suppress nothing and
	// say nothing, so it is checked against the whole set rather than trusted.
	for _, rule := range rules {
		for _, code := range rule.Subsumes {
			if code == rule.Name {
				return fmt.Errorf("rule %s subsumes itself", rule.Name)
			}
			if _, ok := seen[code]; !ok {
				return fmt.Errorf("rule %s subsumes %s, which no rule registers", rule.Name, code)
			}
		}
	}
	return nil
}

// dataSafetyRules covers the DS family: statements that destroy data.
func dataSafetyRules() []Rule {
	return []Rule{
		tableDroppedRule(),
		columnDroppedRule(),
		columnDroppedWithReadersRule(),
		columnTypeChangedRule(),
		notNullDroppedRule(),
		constraintDroppedRule(),
		enumValueRemovedRule(),
		databaseObjectDroppedRule(),
		viewMayStoreRowsRule(),
		routineBodyNotAnalyzedRule(),
		statementNotParsedRule(),
		immutableRoutineReadsTheClockRule(),
		tableTruncatedRule(),
		rowsRemovedRule(),
		columnClearedRule(),
		partitionDroppedRule(),
		rlsDisabledRule(),
		rlsForceRemovedRule(),
	}
}

// constraintDeletionRules covers the CD family: dropping a constraint whose type
// is recoverable from the SQL, split by constraint type so operators get a
// precise per-type signal. The untyped ANSI DROP CONSTRAINT <name> form stays in
// integrity/drop-untyped-constraint (dataSafetyRules) because its type is not determinable from the SQL.
func constraintDeletionRules() []Rule {
	return []Rule{
		foreignKeyDroppedRule(),
		checkConstraintDroppedRule(),
		primaryKeyDroppedRule(),
	}
}

// tableDroppedAdvice is the remediation every destructive/drop-table finding carries, kept in one
// place because the named and unnamed message forms must not drift apart.
const tableDroppedAdvice = "take a verified backup first and consider a rename-and-retire window instead"

// tableDroppedRule reports destructive/drop-table on a DROP TABLE and on a statement that
// replaces a table ([lintkit.ReplacesTable]), which drops the named table and
// creates it empty, under a name that never mentions DROP.
func tableDroppedRule() Rule {
	return Rule{
		Name:     "destructive/drop-table",
		Title:    "table dropped",
		Severity: SeverityError,
		// The text recognizes a table rebuild, whose copy keeps the rows
		// (see [fileRebuilds]); the dev database's starting state refines
		// that, by showing a column the copy leaves out, and by showing that
		// a DROP TABLE IF EXISTS names a table that is not there.
		Input:            InputBaselineRefinement,
		BaselineSubjects: tableDropBaselineSubjects,
		// File-level: dropping a table this same migration created (the
		// create-staging/backfill/drop pattern) destroys no pre-existing
		// data and is exempt, and so is the drop that ends a table rebuild,
		// and an IF EXISTS drop of a table that is absent
		// ([withoutAbsentTables]).
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			rebuilds := fileRebuilds(file)
			var findings []Finding
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if rebuilds.Drops[i] {
					continue
				}
				if ref, isReplace := replacedTableRef(stmt.Words, stmt.sourceWords); isReplace {
					if !file.ownsTable(i, ref) && !lintkit.CreatesTemporaryTable(file.dialect, stmt.Words, lintkit.TableNameOf(file.dialect, ref)) {
						findings = append(findings, tableReplacedFinding(file.Path, stmt, ref))
					}
					continue
				}
				if change, checked := file.rebuildChanges[i]; checked {
					findings = append(findings, rebuildDropFindings(file.Path, stmt, change)...)
					continue
				}
				if tables, loses := lostTables(file, i); loses {
					findings = append(findings, tableDroppedFindings(file.Path, stmt, tables)...)
				}
			}
			return append(findings, tableRenamedFindings(file)...)
		},
	}
}

func rebuildDropFindings(path string, stmt *Statement, change lintkit.RebuildChange) []Finding {
	tables, _ := lintkit.DroppedTables(stmt.Words, stmt.sourceWords)
	findings := tableDroppedFindings(path, stmt, tables)
	for i, table := range tables {
		message := fmt.Sprintf("rebuilding table %s drops data from columns %s", table.Name, strings.Join(change.LostColumns, ", "))
		if change.UnknownColumns {
			message = fmt.Sprintf("cannot verify that rebuilding table %s preserves every column", table.Name)
		}
		findings[i].Message = message + "; " + tableDroppedAdvice
	}
	return findings
}

// exchangedTables reads ClickHouse's EXCHANGE TABLES a AND b, which swaps the
// names of two tables in one step.
func exchangedTables(w, sourceWords []string) (a, b lintkit.TableReference, ok bool) {
	if !lintkit.HasWordPrefix(w, "EXCHANGE", "TABLES") {
		return a, b, false
	}
	first, next := lintkit.TableRefAt(w, sourceWords, 2)
	if first.Normalized == "" || next >= len(w) || w[next] != "AND" {
		return a, b, false
	}
	second, _ := lintkit.TableRefAt(w, sourceWords, next+1)
	return first, second, second.Normalized != ""
}

// lostTables are the tables the statement at index takes away with rows from
// before the file ran: those of a DROP TABLE, and the one of ClickHouse's
// DETACH TABLE ... PERMANENTLY. A table the file itself made holds none
// ([File.ownsTable]), and one the starting state shows to be absent is not
// there ([withoutAbsentTables]). loses is false for a statement that takes away
// no such table. Where it is true and tables is empty, the statement names a
// table that was not read, which is not a safe one.
func lostTables(file *File, index int) (tables []lintkit.TableReference, loses bool) {
	stmt := &file.Statements[index]
	var complete bool
	if kind, at, detached := lintkit.DetachedForGood(stmt.Words); detached && kind == "TABLE" {
		table, _ := lintkit.TableRefAt(stmt.Words, stmt.sourceWords, at)
		tables, complete = []lintkit.TableReference{table}, table.Normalized != ""
	} else if lintkit.HasWordPrefix(stmt.Words, "DROP", "TABLE") {
		tables, complete = lintkit.DroppedTables(stmt.Words, stmt.sourceWords)
	} else {
		return nil, false
	}
	tables = slices.DeleteFunc(tables, func(table lintkit.TableReference) bool {
		unread := table.Normalized == "" || stmt.partial && lintscan.UnknownName(lintkit.TableNameOf(file.dialect, table).Last())
		complete = complete && !unread
		return unread || file.ownsTable(index, table)
	})
	tables = withoutAbsentTables(file, index, tables)
	return tables, !complete || len(tables) > 0
}

// tableRenamedFindings reports the table names a file retires by renaming them,
// on the compatibility surface only. See [renamedNames] for why a rename is
// classified as destructive there and as rollout/rename natively, and why the
// destructive form has to carry a DS code.
//
// One finding per retired table, ordered by logical name within the statement,
// exactly as [tableDroppedFindings] orders a DROP TABLE target list -- measured
// on `RENAME TABLE users TO accounts, pets TO animals`, which reports "pets"
// before "users". Across statements the source order is kept: two consecutive
// `ALTER TABLE ... RENAME TO` statements report in the order they are written,
// so the sort is per statement rather than per file.
func tableRenamedFindings(file *File) []Finding {
	if file.compatibility != CompatibilityProfileAtlas {
		return nil
	}
	var findings []Finding
	for _, rename := range renamesOfKind(fileRenames(file), SubjectTable) {
		ordered := slices.Clone(rename.names)
		slices.SortStableFunc(ordered, func(a, b renamedName) int {
			return strings.Compare(logicalObjectName(a.name), logicalObjectName(b.name))
		})
		for _, name := range ordered {
			message := "RENAME retires the table name; " + renameRetiredNameAdvice
			var subjects []Subject
			if name.name != "" {
				message = fmt.Sprintf("RENAME retires the table name %s; %s", name.name, renameRetiredNameAdvice)
				subjects = []Subject{{Kind: SubjectTable, Name: name.name}}
			}
			findings = append(findings, Finding{
				Rule:     "destructive/drop-table",
				Title:    "table dropped",
				Severity: SeverityError,
				File:     file.Path,
				Line:     rename.line,
				Message:  message,
				Context:  statementFindingContext(rename.statementIndex, subjects...),
			})
		}
	}
	return findings
}

// tableDroppedFindings reports one finding per table a single DROP TABLE
// destroys.
//
// `DROP TABLE a, b` destroys two tables independently, so it is two findings,
// not one finding that happens to carry two subjects. The collapsed shape was
// reported as one finding, and every renderer that reads a finding's primary
// subject then showed only the first table -- on a destructive-change analyzer,
// an operator reviewing a release was never told that `b` was going away
// either. Per-target findings also give each table its own message, which is
// what keeps the per-finding SARIF fingerprint (rule, file, line, message)
// distinct so a code-scanning consumer cannot dedupe the other tables away.
//
// Targets are ordered by their logical name -- unqualified and unquoted --
// compared byte-wise, which puts "Mid" and "Zeta" ahead of "alpha". The order a
// comma list is written in carries no meaning, so a stable one makes the report
// diffable, and this is the order measured from the destructive-change analyzer
// this tool is compatible with.
//
// A target list that could not be parsed to the end yields one subject-less
// finding: the statement is still destructive, and failing closed keeps it
// reported rather than letting an unreadable target silence the rule.
// orderedDropTargets returns a DROP TABLE target list ordered by logical name.
//
// A drop carries two consequences and each is reported per target: the rows it
// destroys, and the name deployed clients still query. A comma list's written
// order carries no meaning, so both reports have to derive the same sequence
// from it -- two sorts would agree until one of them was changed, and the
// symptom would be one statement reporting its tables in two different orders.
func orderedDropTargets(tables []lintkit.TableReference) []lintkit.TableReference {
	ordered := slices.Clone(tables)
	slices.SortStableFunc(ordered, func(a, b lintkit.TableReference) int {
		return strings.Compare(logicalObjectName(a.Name), logicalObjectName(b.Name))
	})
	return ordered
}

func tableDroppedFindings(filePath string, stmt *Statement, tables []lintkit.TableReference) []Finding {
	finding := func(message string, subjects ...Subject) Finding {
		return Finding{
			Rule:     "destructive/drop-table",
			Title:    "table dropped",
			Severity: SeverityError,
			File:     filePath,
			Line:     stmt.Line,
			Message:  message,
			Context:  statementFindingContext(stmt.Index, subjects...),
		}
	}
	loss := "DROP TABLE permanently deletes %s and every row in it; "
	if _, _, detached := lintkit.DetachedForGood(stmt.Words); detached {
		loss = "DETACH TABLE ... PERMANENTLY takes %s and its rows away from the server until an ATTACH TABLE names it; "
	}
	switch {
	case len(tables) == 0 && stmt.partial:
		return []Finding{finding(fmt.Sprintf(loss, "a table whose name is built at run time") + tableDroppedAdvice)}
	case len(tables) == 0:
		return []Finding{finding(fmt.Sprintf(loss, "the table") + tableDroppedAdvice)}
	}

	ordered := orderedDropTargets(tables)
	findings := make([]Finding, 0, len(ordered))
	for _, table := range ordered {
		findings = append(findings, finding(
			fmt.Sprintf(loss, "table "+table.Name)+tableDroppedAdvice,
			Subject{Kind: SubjectTable, Name: table.Name},
		))
	}
	return findings
}

// replacedTableRef reads the table a statement replaces
// ([lintkit.ReplacesTable]). isReplace is false for any other statement.
//
// A true isReplace with a zero tableReference means the target could not be
// parsed to the end. That is reported as an unnamed finding rather than
// treated as safe, the same fail-closed contract [droppedTablesNotCreated]
// documents for DROP TABLE.
func replacedTableRef(w, sourceWords []string) (ref lintkit.TableReference, isReplace bool) {
	at, isReplace := lintkit.ReplacesTable(w)
	if !isReplace {
		return lintkit.TableReference{}, false
	}
	ref, _ = lintkit.TableRefAt(w, sourceWords, at)
	return ref, true
}

// tableReplacedFinding reports the table a statement replaces and so
// destroys, in [tableDroppedRule]'s destructive/drop-table.
func tableReplacedFinding(filePath string, stmt *Statement, table lintkit.TableReference) Finding {
	verb := replacingVerb(stmt.Words)
	message := verb + " permanently deletes the table and every row in it; " + tableDroppedAdvice
	var subjects []Subject
	if table.Name != "" {
		message = fmt.Sprintf("%s permanently deletes table %s and every row in it; %s", verb, table.Name, tableDroppedAdvice)
		subjects = []Subject{{Kind: SubjectTable, Name: table.Name}}
	}
	return Finding{
		Rule:     "destructive/drop-table",
		Title:    "table dropped",
		Severity: SeverityError,
		File:     filePath,
		Line:     stmt.Line,
		Message:  message,
		Context:  statementFindingContext(stmt.Index, subjects...),
	}
}

// logicalObjectName reduces a source-spelled reference to the bare object name
// it denotes, so ordering compares what the reference means rather than how it
// was written: `public."Users"` and `"Users"` both order as `Users`. A
// reference that does not parse orders by its source text, which keeps the sort
// total instead of collapsing unparsable references onto one key.
func logicalObjectName(ref string) string {
	parsed, ok := tableref.Parse(ref)
	if !ok {
		return ref
	}
	return parsed.Name
}

// columnDroppedAdvice is the remediation every DROP COLUMN finding carries.
const columnDroppedAdvice = "deploy readers that no longer use the column first, then drop it in a later release"

// renameRetiredNameAdvice is the remediation every rename-derived DS finding
// carries. It is rollout/rename's advice, so the two classifications of one rename (see
// [renamedNames]) cannot drift into prescribing different remediations.
const renameRetiredNameAdvice = "application versions deployed against the old name fail instantly; prefer add-new/backfill/drop-old across releases"

// columnDroppedRule reports destructive/drop-column on a DROP COLUMN. It is file-level because a
// drop of a column the same file added, or of a column of a table it created,
// deletes no value that existed before the file ran, and the rename form
// consults the tables the file created; see [newColumnDrops].
func columnDroppedRule() Rule {
	return Rule{
		Name:     "destructive/drop-column",
		Title:    "column dropped",
		Severity: SeverityError,
		// The starting state shows a CREATE TABLE IF NOT EXISTS of a table
		// that is new, whose columns hold nothing yet ([createsAbsentTable]), and a DROP
		// COLUMN IF EXISTS of a column that is not there ([skipsColumn]).
		Input:            InputBaselineRefinement,
		BaselineSubjects: columnDropBaselineSubjects,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			own := newColumnDrops(file)
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if !lintkit.IsAlterTable(stmt.Words) {
					continue
				}
				subjects := withoutNewColumns(droppedColumnSubjects(file.dialect, stmt.Words, stmt.sourceWords), own[i])
				if len(subjects) == 0 {
					continue
				}
				findings = append(findings, Finding{
					Rule:     "destructive/drop-column",
					Title:    "column dropped",
					Severity: SeverityError,
					File:     file.Path,
					Line:     stmt.Line,
					Message:  "DROP COLUMN permanently deletes the column's data; " + columnDroppedAdvice,
					Context:  statementFindingContext(i, subjects...),
				})
			}
			findings = append(findings, rebuildColumnLossFindings(file)...)
			return append(findings, columnRenamedFindings(file)...)
		},
	}
}

// rebuildColumnLossFindings reports columns a SQLite table copy omits. Atlas
// compares the resulting schema, so the DROP TABLE in a replacement it folds
// ([atlasRebuildChanges]) stands for a column drop when the dev database
// supplies the old column list. The drop of any other copy is a table drop.
func rebuildColumnLossFindings(file *File) []Finding {
	if file.compatibility != CompatibilityProfileAtlas || !lintOf(file.dialect).AtlasRebuildColumnDiff {
		return nil
	}
	var findings []Finding
	losses := atlasRebuildChanges(file)
	for index := range file.Statements {
		loss, ok := losses[index]
		if !ok {
			continue
		}
		drop := &file.Statements[index]
		tables, _ := lintkit.DroppedTables(drop.Words, drop.sourceWords)
		if len(tables) != 1 {
			continue
		}
		for _, name := range loss.LostColumns {
			create := &file.Statements[loss.Create]
			findings = append(findings, Finding{
				Rule: "destructive/drop-column", Title: "column dropped", Severity: SeverityError,
				File: file.Path, Line: create.Line,
				Message: "DROP COLUMN permanently deletes the column's data; " + columnDroppedAdvice,
				Context: statementFindingContext(loss.Create, Subject{Kind: SubjectColumn, Name: name, Parent: tables[0].Normalized}),
			})
		}
	}
	return findings
}

// columnDroppedWithReadersRule names what breaks when a column goes.
//
// destructive/drop-column says a drop deletes data. It never said what else the column was
// holding up: `DROP COLUMN email` under a view that selects it reported destructive/drop-column
// alone, and the operator learned about the view when the migration ran, which
// is the whole failure #1270's criterion 9 records.
//
// It reads the starting state rather than the migration text, because a view
// body is not in the file that drops the column. On a run with no dev database
// it resolves nothing and says so through [Analysis.UnmetInputs], for the reason
// [RuleInput] gives: a rule that quietly finds less is worse than one that
// names its missing input.
func columnDroppedWithReadersRule() Rule {
	return Rule{
		Name:     "dependency/drop-column-in-use",
		Title:    "column dropped while something reads it",
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if !lintkit.IsAlterTable(stmt.Words) {
					continue
				}
				findings = append(findings, droppedColumnReaderFindings(file, stmt, i)...)
			}
			return findings
		},
		Input:            InputBaselineSchema,
		BaselineSubjects: droppedColumnStatements,
	}
}

// droppedColumnStatements names the statements this rule needs the starting
// state for.
func droppedColumnStatements(file *File) []int {
	var indexes []int
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if lintkit.IsAlterTable(stmt.Words) && len(droppedColumnSubjects(file.dialect, stmt.Words, stmt.sourceWords)) > 0 {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

// droppedColumnReaderFindings reports one finding per dropped column that
// something reads, naming every reader.
func droppedColumnReaderFindings(file *File, stmt *Statement, index int) []Finding {
	var findings []Finding
	for _, subject := range droppedColumnSubjects(file.dialect, stmt.Words, stmt.sourceWords) {
		readers := readersAtColumnDrop(file, index, subject.Name,
			file.dependents.readers(lintkit.NormalizeIdent(subject.Parent), lintkit.NormalizeIdent(subject.Name)))
		// A dependent whose reads are unknown may read this column or not.
		// The finding says so on the same channel, never by silence, and
		// fails closed at the rule's severity until the operator settles it.
		for _, dependent := range readersAtColumnDrop(file, index, subject.Name, file.dependents.undecided) {
			findings = append(findings, Finding{
				Rule:     "dependency/drop-column-in-use",
				Title:    "column dropped while something reads it",
				Severity: SeverityError,
				File:     file.Path,
				Line:     stmt.Line,
				Message: fmt.Sprintf("cannot judge whether dropping %s breaks %s %s: %s",
					subject.Name, dependent.Kind, dependent.Dependent, dependent.Undecided),
				Context: statementFindingContext(index, subject),
			})
		}
		if len(readers) == 0 {
			continue
		}
		findings = append(findings, Finding{
			Rule:     "dependency/drop-column-in-use",
			Title:    "column dropped while something reads it",
			Severity: SeverityError,
			File:     file.Path,
			Line:     stmt.Line,
			Message: fmt.Sprintf(
				"dropping %s breaks %s; drop or redefine %s first",
				subject.Name, describeReaders(readers), pluralize("it", "them", len(readers))),
			Context: statementFindingContext(index, subject),
		})
	}
	return findings
}

// describeReaders names the readers in the order the state supplied them,
// each with what it is.
func describeReaders(readers []lintext.BaselineDependent) string {
	parts := make([]string, 0, len(readers))
	for _, reader := range readers {
		parts = append(parts, reader.Kind+" "+reader.Dependent)
	}
	return strings.Join(parts, ", ")
}

// pluralize picks the singular or plural form for a count.
func pluralize(singular, plural string, count int) string {
	if count == 1 {
		return singular
	}
	return plural
}

// columnRenamedFindings reports the column names a file retires by renaming
// them, on the compatibility surface only. See [tableRenamedFindings].
//
// One finding per statement carrying every column it renames, in clause order
// -- the opposite shape from the table form above, and measured rather than
// assumed. `ALTER TABLE users RENAME COLUMN nick TO handle, RENAME COLUMN email
// TO mail` (MySQL grammar) is one diagnostic naming both columns, under a
// single suggested fix, in the order the clauses are written. That is the same
// shape a multi-clause DROP COLUMN produces, which is what the compatibility
// renderer's plural data-dependent/alter-column-type wording was measured and built for.
func columnRenamedFindings(file *File) []Finding {
	if file.compatibility != CompatibilityProfileAtlas {
		return nil
	}
	var findings []Finding
	for _, rename := range renamesOfKind(fileRenames(file), SubjectColumn) {
		findings = append(findings, Finding{
			Rule:     "destructive/drop-column",
			Title:    "column dropped",
			Severity: SeverityError,
			File:     file.Path,
			Line:     rename.line,
			Message:  columnRenamedMessage(rename.names),
			Context:  statementFindingContext(rename.statementIndex, renamedColumnSubjects(rename.names)...),
		})
	}
	return findings
}

// columnRenamedMessage names every column the statement retires, or none when
// the statement is recognizably a rename whose retired names could not be read.
// A partial list is never rendered: naming some of the retired columns reads as
// a complete answer and is not one.
func columnRenamedMessage(names []renamedName) string {
	spelled := make([]string, 0, len(names))
	for _, name := range names {
		if name.name == "" {
			return "RENAME retires the column name; " + renameRetiredNameAdvice
		}
		spelled = append(spelled, name.name)
	}
	if len(spelled) == 1 {
		return fmt.Sprintf("RENAME retires the column name %s; %s", spelled[0], renameRetiredNameAdvice)
	}
	return fmt.Sprintf("RENAME retires the column names %s; %s", strings.Join(spelled, ", "), renameRetiredNameAdvice)
}

// renamedColumnSubjects builds the finding's subjects, failing as a unit for the
// same reason [columnRenamedMessage] does.
func renamedColumnSubjects(names []renamedName) []Subject {
	subjects := make([]Subject, 0, len(names))
	for _, name := range names {
		if name.name == "" {
			return nil
		}
		subjects = append(subjects, Subject{Kind: SubjectColumn, Name: name.name, Parent: name.parent})
	}
	return subjects
}

// columnTypeChangedRule (data-dependent/alter-column-type) reads the statement text and lets the schema
// state the version starts from take away a finding it establishes to be
// wrong: a clause that restates the column's current type; see
// [typeUnchangedByState].
func columnTypeChangedRule() Rule {
	return Rule{
		Name:             "data-dependent/alter-column-type",
		Title:            "column type changed",
		Severity:         SeverityWarning,
		Input:            InputBaselineRefinement,
		BaselineSubjects: typeChangeStatements,
		CheckFile: func(file *File) []Finding {
			var findings []Finding
			changes := mysqlChangesByStatement(file)
			for _, index := range typeChangeStatements(file) {
				if typeUnchangedByState(file, index, changes[index]) {
					continue
				}
				stmt := &file.Statements[index]
				findings = append(findings, Finding{
					Rule:     "data-dependent/alter-column-type",
					Title:    "column type changed",
					Severity: SeverityWarning,
					File:     file.Path,
					Line:     stmt.Line,
					Message:  "changing a column type can truncate or reject existing values and may rewrite the table under a lock; verify the old-to-new value mapping on production data first",
					Context:  statementFindingContext(index),
				})
			}
			return findings
		},
	}
}

func notNullDroppedRule() Rule {
	return Rule{
		Name:     "integrity/drop-not-null",
		Title:    "not-null constraint dropped",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.DropsNotNull(stmt.Words) {
				return false, ""
			}
			return true, "DROP NOT NULL removes a column-level data protection; verify nullable values are accepted by every deployed reader and writer first"
		},
	}
}

// constraintDroppedRule (integrity/drop-untyped-constraint) is the untyped fallback for the ANSI
// DROP CONSTRAINT <name> form, whose constraint type is not recoverable from the
// SQL. The typed MySQL-family forms (DROP FOREIGN KEY / CHECK / PRIMARY KEY) are
// reported by the more specific CD family, so a statement is never double-flagged.
//
// The schema state the version starts from types the constraint, and the
// finding carries that type on one [SubjectConstraint] per dropped constraint.
// The rule, its message and its severity stay the same whatever the type, so
// the apply gate that blocks on this rule blocks on every DROP CONSTRAINT; the
// type is for a reader that maps the drop onto a per-type vocabulary, as the
// Atlas-compatible surface maps a dropped foreign key to its CD101.
func constraintDroppedRule() Rule {
	return Rule{
		Name:             "integrity/drop-untyped-constraint",
		Title:            "constraint dropped",
		Severity:         SeverityError,
		Input:            InputBaselineRefinement,
		BaselineSubjects: namedConstraintDropStatements,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			for _, i := range namedConstraintDrops(file) {
				stmt := &file.Statements[i]
				findings = append(findings, Finding{
					Rule:     "integrity/drop-untyped-constraint",
					Title:    "constraint dropped",
					Severity: SeverityError,
					File:     file.Path,
					Line:     stmt.Line,
					Message:  "dropping a constraint removes an existing data protection; verify the replacement safety invariant before applying",
					Context:  statementFindingContext(i, droppedConstraintSubjects(file, stmt)...),
				})
			}
			return findings
		},
	}
}

// namedConstraintDrops are the statements of an up file that drop a
// constraint by name with the ANSI DROP CONSTRAINT form, or by the lookup SQL
// Server writes for one the server named, leaving out one whose every
// constraint the file adds back ([constraintsAddedBack]).
func namedConstraintDrops(file *File) []int {
	return slices.DeleteFunc(namedConstraintDropStatements(file), func(index int) bool {
		return constraintsAddedBack(file, index)
	})
}

// namedConstraintDropStatements are the statements [namedConstraintDrops]
// reads, the ones the file adds back included. The starting state of each is
// read, since the state is what says whether an add-back restores the
// constraint.
func namedConstraintDropStatements(file *File) []int {
	if !file.IsUp {
		return nil
	}
	var drops []int
	for i := range file.Statements {
		w := file.Statements[i].Words
		// SQL Server drops a constraint the server named by a lookup of its
		// name, which no word of the statement spells as DROP CONSTRAINT.
		_, generated := sqlserverexec.ReadGeneratedDrop(file.Statements[i].SQL)
		if generated || dropsNamedConstraint(file.dialect, w) {
			drops = append(drops, i)
		}
	}
	return drops
}

// dropsNamedConstraint reports a statement w that drops a constraint by name:
// an ALTER TABLE with DROP CONSTRAINT, or on SQL Server with any constraint
// item of a DROP list, `DROP x` and `DROP COLUMN a, CONSTRAINT ck` among them,
// and an ALTER DOMAIN with DROP CONSTRAINT.
func dropsNamedConstraint(dialect string, w []string) bool {
	return len(constraintDropNames(dialect, w)) > 0 || lintkit.DropsDomainConstraint(w)
}

// droppedConstraints lists the constraints the clauses of stmt drop: DROP
// CONSTRAINT, DROP FOREIGN KEY and DROP CHECK by name, and DROP PRIMARY KEY.
// A drop whose name cannot be read is listed without one, which nothing adds
// back. On SQL Server they are the constraint items of the DROP lists.
//
// SQL Server drops several constraints in one clause, DROP CONSTRAINT a, b or
// DROP CONSTRAINT a, CONSTRAINT b, so a clause after a DROP CONSTRAINT that
// opens with CONSTRAINT, or with a word no other clause opens with, drops one
// more. Left out, the file that adds back a and not b would read as restoring
// every constraint the statement drops. A clause another engine refuses only
// lists one more drop to add back, which keeps the drop reported.
func droppedConstraints(dialect string, stmt *Statement) []constraintRef {
	var drops []constraintRef
	if lintOf(dialect).DropListKinds {
		for _, at := range constraintDropNames(dialect, stmt.Words) {
			name, _, _ := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, at)
			drops = append(drops, constraintRef{name: name.Normalized})
		}
		return drops
	}
	listing := false
	for _, start := range lintkit.ClauseStarts(stmt.Words) {
		w := stmt.Words[start:]
		var at int
		switch {
		case lintkit.HasWordPrefix(w, "DROP", "PRIMARY", "KEY"):
			drops = append(drops, constraintRef{primaryKey: true})
			listing = false
			continue
		case lintkit.HasWordPrefix(w, "DROP", "CONSTRAINT"):
			at, listing = lintkit.SkipIfExists(stmt.Words, start+2), true
		case lintkit.HasWordPrefix(w, "DROP", "FOREIGN", "KEY"):
			at, listing = lintkit.SkipIfExists(stmt.Words, start+3), false
		case lintkit.HasWordPrefix(w, "DROP", "CHECK"):
			at, listing = lintkit.SkipIfExists(stmt.Words, start+2), false
		case listing && lintkit.HasWordPrefix(w, "CONSTRAINT"):
			at = lintkit.SkipIfExists(stmt.Words, start+1)
		case listing && len(w) > 0 && !slices.Contains(clauseOpeners, w[0]):
			at = start
		default:
			listing = false
			continue
		}
		name, _, _ := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, at)
		drops = append(drops, constraintRef{name: name.Normalized})
	}
	return drops
}

// clauseOpeners are the words an ALTER TABLE clause opens with that do not
// continue a SQL Server DROP CONSTRAINT list ([droppedConstraints]).
var clauseOpeners = []string{
	"ADD", "ALGORITHM", "ALTER", "ATTACH", "CHANGE", "CHECK", "CLUSTER", "COLUMN", "CONVERT", "DETACH", "DISABLE",
	"DROP", "ENABLE", "FORCE", "INHERIT", "LOCK", "MODIFY", "NO", "NOCHECK", "NOT", "OF", "ORDER", "OWNER", "PERIOD",
	"RENAME", "REPLICA", "RESET", "SET", "VALIDATE", "WITH",
}

// droppedConstraintSubjects names each constraint an ALTER TABLE drops with
// DROP CONSTRAINT, with the kind the starting state records for it. A
// constraint the state does not hold, or a state nobody read, leaves the kind
// empty: the statement alone cannot tell a foreign key from a check.
func droppedConstraintSubjects(file *File, stmt *Statement) []Subject {
	if generated, ok := sqlserverexec.ReadGeneratedDrop(stmt.SQL); ok {
		kind := lintext.BaselineCheck
		switch {
		case generated.PrimaryKey:
			kind = lintext.BaselinePrimaryKey
		case generated.Unique:
			kind = lintext.BaselineUnique
		case len(generated.Columns) > 0:
			kind = lintext.BaselineForeignKey
		}
		return []Subject{{Kind: SubjectConstraint, Parent: sqlserverexec.QuoteQualifiedName(generated.Table), ConstraintType: kind}}
	}
	table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)
	lookup, resolvable := stateRef(file, table.Normalized)
	var subjects []Subject
	for _, at := range constraintDropNames(file.dialect, stmt.Words) {
		name, _, ok := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, at)
		if !ok {
			continue
		}
		subject := Subject{Kind: SubjectConstraint, Name: name.Name, Parent: table.Name}
		if resolvable {
			if held, found := file.baseline.TableConstraint(lookup, name.Normalized); found {
				subject.ConstraintType = held.Kind
			}
		}
		subjects = append(subjects, subject)
	}
	return subjects
}

// constraintDropNames are the indexes of the names the ALTER TABLE w drops a
// constraint by: after DROP CONSTRAINT, or on SQL Server the constraint items
// of its DROP lists.
func constraintDropNames(dialect string, w []string) []int {
	var names []int
	for _, drop := range lintkit.TableDrops(dialect, w) {
		if drop.Kind == lintkit.DropsConstraint {
			names = append(names, drop.At)
		}
	}
	return names
}

// alterTableDropRule builds an all-dialect, error-severity rule that fires when
// an ALTER TABLE statement of an up file matches the given typed
// constraint-drop predicate, unless the file adds back every constraint the
// statement drops ([constraintsAddedBack]). It is the DROP-side analogue of
// postgresAlterRule and backs the CD family.
func alterTableDropRule(code, title string, scan func([]string) bool, message string) Rule {
	matching := func(file *File) []int {
		if !file.IsUp {
			return nil
		}
		var indexes []int
		for i := range file.Statements {
			if lintkit.IsAlterTable(file.Statements[i].Words) && scan(file.Statements[i].Words) {
				indexes = append(indexes, i)
			}
		}
		return indexes
	}
	return Rule{
		Name:     code,
		Title:    title,
		Severity: SeverityError,
		// The starting state says whether a later statement adds the
		// constraint back ([constraintsAddedBack]).
		Input:            InputBaselineRefinement,
		BaselineSubjects: matching,
		CheckFile: func(file *File) []Finding {
			var findings []Finding
			for _, i := range matching(file) {
				stmt := &file.Statements[i]
				if constraintsAddedBack(file, i) {
					continue
				}
				findings = append(findings, Finding{
					Rule:     code,
					Title:    title,
					Severity: SeverityError,
					File:     file.Path,
					Line:     stmt.Line,
					Message:  message,
					Context:  statementFindingContext(i),
				})
			}
			return findings
		},
	}
}

// foreignKeyDroppedRule reports a foreign key an ALTER TABLE drops by kind,
// DROP FOREIGN KEY, unless the file adds it back with the definition the
// starting state holds ([constraintsAddedBack]).
//
// Only a drop the file adds a foreign key back for under the same name, on
// the same table, can be exempt, so only such a drop asks for the starting
// state: a file that drops a key and adds none back is reported from the
// statement alone, a run without a dev database is not told a baseline is
// missing for it, and a run with one replays no version for it.
func foreignKeyDroppedRule() Rule {
	const (
		code    = "integrity/drop-foreign-key"
		title   = "foreign key dropped"
		message = "dropping a foreign key removes referential-integrity enforcement; verify no application invariant relies on the database rejecting orphan rows before applying"
	)
	drops := func(file *File) []int {
		var indexes []int
		for i := range file.Statements {
			if lintkit.IsAlterTable(file.Statements[i].Words) && scanDropForeignKey(file.Statements[i].Words) {
				indexes = append(indexes, i)
			}
		}
		return indexes
	}
	return Rule{
		Name:     code,
		Title:    title,
		Severity: SeverityError,
		Input:    InputBaselineRefinement,
		BaselineSubjects: func(file *File) []int {
			if !file.IsUp {
				return nil
			}
			return slices.DeleteFunc(drops(file), func(index int) bool { return !foreignKeyAddedBackByName(file, index) })
		},
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			for _, i := range drops(file) {
				if constraintsAddedBack(file, i) {
					continue
				}
				findings = append(findings, Finding{
					Rule:     code,
					Title:    title,
					Severity: SeverityError,
					File:     file.Path,
					Line:     file.Statements[i].Line,
					Message:  message,
					Context:  statementFindingContext(i),
				})
			}
			return findings
		},
	}
}

// foreignKeyAddedBackByName reports whether a later statement of file adds a
// foreign key, to the table the statement at index drops one of, under a name
// the statement drops: the drops the starting state could exempt.
func foreignKeyAddedBackByName(file *File, index int) bool {
	stmt := &file.Statements[index]
	table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized
	var names []string
	for _, drop := range droppedConstraints(file.dialect, stmt) {
		names = append(names, drop.name)
	}
	return slices.ContainsFunc(addsToTheTableLater(file, index, table), func(add constraintRef) bool {
		return add.kind == lintext.BaselineForeignKey && add.name != "" && slices.Contains(names, add.name)
	})
}

func checkConstraintDroppedRule() Rule {
	return alterTableDropRule("integrity/drop-check", "check constraint dropped", scanDropCheck,
		"dropping a check constraint removes a value-validation guarantee; verify no data invariant depends on it before applying")
}

func primaryKeyDroppedRule() Rule {
	return alterTableDropRule("integrity/drop-primary-key", "primary key dropped", lintkit.ScanDropPrimaryKey,
		"dropping a primary key removes row-uniqueness and identity enforcement and can break replication; verify a replacement key exists before applying")
}

func enumValueRemovedRule() Rule {
	return Rule{
		Name:     "destructive/remove-enum-value",
		Title:    "enum value removed",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.RemovesEnumValue(stmt.Words) {
				return false, ""
			}
			return true, "removing an enum value can invalidate existing rows; backfill rows away from the value before changing the enum"
		},
	}
}

// routineBodyNotAnalyzedRule says that a migration carried a routine whose body
// this linter did not read.
//
// It reports nothing about the body, deliberately, and that is the point. A
// DROP TABLE inside a procedure body runs when somebody calls the procedure and
// never at migration time, so the rules correctly stay silent about it
// (migration/lint/compound_routine_body_test.go). Silence about the body and
// silence about the whole file are different facts, and until this rule the
// operator could not tell them apart: a migration whose only statement was a
// function dropping a table inside its body reported no findings and exit 0,
// which reads as "checked and safe" rather than "not checked".
//
// #1270 asks for exactly this distinction: "No supported code object is
// silently skipped and reported as clean when analysis was incomplete."
//
// Info severity, so nothing about the migration changes. It ends when routine
// analysis exists (stokaro/ptah#2356, stokaro/ptah#2357).
// definerRoutineWithoutSearchPathRule reports a SECURITY DEFINER routine that
// does not pin its search_path.
//
// Such a routine runs with its owner's privileges and resolves unqualified
// names through whatever the CALLER set, so a caller who puts a schema of their
// own first decides which table the owner's routine writes to. It is the
// classic PostgreSQL privilege-escalation shape.
//
// PRV02 already reports every definer routine (internal/schemasecurity), and
// two differences separate this from it: PRV02 needs a live server and never sees a
// migration directory, and it cannot tell a pinned routine from an unpinned one
// because nothing read proconfig. Its own suggestion asked for what it could
// not check.
//
// Anchored on the header, and that is the whole difficulty. A routine body is
// words, and a `BEGIN ATOMIC` body carrying its own SET satisfied a scan of the
// statement while the header carried none -- the rule's answer would have
// depended on how the author quoted a body it has no business reading
// (stokaro/ptah#2356).
// nonDeterministicCalls are the calls whose result changes between two
// invocations with the same arguments.
//
// A call list rather than reference resolution, and the boundary is stated
// rather than assumed: deciding whether a body reads a TABLE needs references
// parsed out of statement text, which #1270 records as the prerequisite the
// rest waits on and whose lexical shortcut #1280/#1281 measured as wrong.
// These are resolvable from tokens alone.
var nonDeterministicCalls = []string{
	"NOW", "RANDOM", "CLOCK_TIMESTAMP", "TIMEOFDAY", "STATEMENT_TIMESTAMP",
	"NEXTVAL", "UUID_GENERATE_V4", "GEN_RANDOM_UUID",
	"SYSDATE", "RAND", "UUID", "GETDATE", "SYSDATETIME", "NEWID",
}

// immutableRoutineReadsTheClockRule reports a routine declared IMMUTABLE or
// DETERMINISTIC whose body calls something that is neither.
//
// The tree states the hazard twice, in the two packages that had to decide what
// the value means off PostgreSQL: "a DETERMINISTIC function is what a
// function-based index may be built from, and one that reads a table is not
// that" (internal/oracleroutine), and "IMMUTABLE must be DETERMINISTIC -- that
// axis is load-bearing for the optimizer and for replication, and misstating it
// is a lie the server acts on" (internal/mysqlroutine). The same package records
// a routine declared NOT DETERMINISTIC NO SQL whose body reads a table being
// created and answering on MySQL 26.7.0: the engine does not defend itself.
//
// Ptah carried both halves and related them nowhere -- Volatility and Body sit
// beside each other on both models and the comparison writes them as
// independent properties (stokaro/ptah#2357).
//
// The body is read through Statement.Routine rather than Words, because a
// `$$`-quoted body is one word: a rule scanning Words would answer differently
// depending on how the author quoted it.
func immutableRoutineReadsTheClockRule() Rule {
	return Rule{
		Name:     "correctness/immutable-calls-volatile",
		Title:    "immutable routine calls something that is not",
		Severity: SeverityWarning,
		Input:    InputRoutineBody,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if stmt.Routine == nil || !declaresImmutability(stmt.Words) {
				return false, ""
			}
			call, found := firstNonDeterministicCall(stmt.Routine.BodyWords)
			if !found {
				return false, ""
			}
			return true, "the routine is declared immutable and its body calls " + call +
				", whose result changes between two calls with the same arguments; " +
				"an index built on it returns rows that no longer match"
		},
		AppliesToDown: true,
	}
}

// declaresImmutability reports whether a routine header promises that the
// routine answers the same way every time.
//
// Read from the header for the reason the definer rule is: a body is words, and
// one mentioning IMMUTABLE would otherwise answer for a header that does not.
func declaresImmutability(w []string) bool {
	header, ok := lintkit.RoutineHeaderWords(w)
	if !ok {
		return false
	}
	if lintkit.ContainsWord(header, "IMMUTABLE") {
		return true
	}
	// MySQL and MariaDB spell it DETERMINISTIC, and NOT DETERMINISTIC is the
	// opposite promise rather than a weaker one.
	for i, word := range header {
		if word != "DETERMINISTIC" {
			continue
		}
		if i > 0 && header[i-1] == "NOT" {
			return false
		}
		return true
	}
	return false
}

// firstNonDeterministicCall names the first such call a body makes.
//
// A word match over the tokenized body, where a string literal is one verbatim
// token and a comment is gone, so `EXECUTE 'SELECT now()'` and a commented-out
// call do not fire it.
func firstNonDeterministicCall(bodyWords []string) (string, bool) {
	for i, word := range bodyWords {
		switch word {
		case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIME", "LOCALTIMESTAMP":
			return strings.ToLower(word), true
		}
		if i+1 < len(bodyWords) && bodyWords[i+1] == "(" && slices.Contains(nonDeterministicCalls, word) {
			return strings.ToLower(word), true
		}
	}
	return "", false
}

// carrierNoun names a statement that runs others, as a message calls it.
func carrierNoun(stmt *Statement) string {
	if firstWordIs(stmt, "DO") {
		return "DO block"
	}
	return "statement"
}

func routineBodyNotAnalyzedRule() Rule {
	return Rule{
		Name:     "coverage/routine-body",
		Title:    "routine body not analyzed",
		Severity: SeverityInfo,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if stmt.carrier != nil && stmt.carrier.unread != "" {
				return true, "this " + carrierNoun(stmt) + " " + stmt.carrier.unread + ", and the server runs it with the migration" +
					"; that part is not analyzed, so a clean result here says nothing about what it does"
			}
			kind, ok := lintkit.RoutineDefinitionKind(stmt.Words)
			if !ok {
				return false, ""
			}
			return true, "this migration defines a " + kind +
				"; its body is not analyzed, so a clean result here says nothing about what the body does"
		},
		AppliesToDown: true,
	}
}

// statementNotParsedRule keeps a run from reading clean over text nothing read.
// The rules still scan the statement's tokens, so a DROP in it is reported, but
// nothing says it is SQL at all until a server runs it.
func statementNotParsedRule() Rule {
	return Rule{
		Name:     "coverage/unparsed-statement",
		Title:    "statement not parsed",
		Severity: SeverityInfo,
		CheckStatement: func(stmt *Statement) (bool, string) {
			// What a carrier runs is read from its own text, and
			// coverage/routine-body reports the part that is not.
			if stmt.unparsed == "" || stmt.carrier != nil {
				return false, ""
			}
			return true, "the SQL parser could not read this statement (" + stmt.unparsed +
				") and no server ran it, so a clean result here says nothing about it"
		},
		AppliesToDown: true,
	}
}

func databaseObjectDroppedRule() Rule {
	return Rule{
		Name:     "destructive/drop-object",
		Title:    "database object dropped",
		Severity: SeverityError,
		// The starting state shows an IF EXISTS drop of an object that is not
		// there, which removes nothing ([skipsStatement]).
		Input:            InputBaselineRefinement,
		BaselineSubjects: objectDropBaselineSubjects,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			objects := objectsOf(file)
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if !dropsDatabaseObject(file.dialect, stmt) || skipsStatement(file, i) || objects.Kept(i) != lintkit.NotKept {
					continue
				}
				findings = append(findings, Finding{
					Rule:     "destructive/drop-object",
					Title:    "database object dropped",
					Severity: SeverityError,
					File:     file.Path,
					Line:     stmt.Line,
					Message:  "dropping a database object removes existing schema behavior, principals or data; verify all dependent code and data paths are retired first",
					Context:  statementFindingContext(i, droppedSchemaSubjects(file, stmt)...),
				})
			}
			return findings
		},
	}
}

// viewMayStoreRowsRule reports a view that a file drops and creates again where
// DROP VIEW also drops a materialized view with the rows it holds, as
// ClickHouse's does ([lintkit.Objects.MayDropStoredRows]).
func viewMayStoreRowsRule() Rule {
	const name, title = "coverage/view-storage", "dropped view may store rows"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityInfo,
		CheckFile: func(file *File) []Finding {
			if !file.IsUp {
				return nil
			}
			var findings []Finding
			objects := objectsOf(file)
			for i := range file.Statements {
				if !objects.MayDropStoredRows(i) || skipsStatement(file, i) {
					continue
				}
				findings = append(findings, Finding{
					Rule:     name,
					Title:    title,
					Severity: SeverityInfo,
					File:     file.Path,
					Line:     file.Statements[i].Line,
					Message: "the file creates this view again, and nothing here says whether it is a materialized view; " +
						"one that stores its own rows loses them with this DROP VIEW, so look at its definition before the migration runs",
					Context: statementFindingContext(i),
				})
			}
			return findings
		},
	}
}

// dropsDatabaseObject reports a statement destructive/drop-object reports: a drop of an object
// whose loss removes behavior, principals or data ([lintkit.LostObject]). A
// drop that loses state only one engine's objects hold -- a YDB topic's
// messages, say -- is that engine's owner's to recognize, and comes as a
// [lintext.FactStatefulDrop] effect. An owner that judged a statement to
// change behavior alone is taken at its word, as the safety rating takes it.
func dropsDatabaseObject(dialect string, stmt *Statement) bool {
	return lintkit.LostObject(dialect, stmt.Words) != "" && !changesBehaviorAlone(stmt) ||
		stmt.hasEffect(lintext.FactStatefulDrop) || scanPrincipalDrop(stmt.Words, stmt.Target) ||
		losesPart(stmt.Words)
}

// losesPart reports a statement that keeps an object and removes a part of it
// that no DROP of its own names: an attribute of a composite type, the sequence
// of an identity column, or a file of a database.
func losesPart(w []string) bool {
	return lintkit.DropsAttribute(w) || lintkit.DropsIdentity(w) || lintkit.RemovesStorage(w)
}

// changesBehaviorAlone reports a statement its dialect's owner judged to have
// an effect that is not destructive.
func changesBehaviorAlone(stmt *Statement) bool {
	return slices.ContainsFunc(stmt.effects, func(effect lintext.Effect) bool {
		return effect.Fact == lintext.FactSafetyEffect && effect.Impact != schemaext.Destructive
	})
}

// objectsOf says which drops of file take away nothing from before it ran.
func objectsOf(file *File) lintkit.Objects {
	return lintkit.ObjectsOf(file.dialect, file.sessionStart, objectStatements(file))
}

// objectStatements are the statements of file as [lintkit.ObjectsOf] reads them.
func objectStatements(file *File) []lintkit.ObjectStatement {
	statements := make([]lintkit.ObjectStatement, 0, len(file.contract))
	for i := range file.contract {
		statements = append(statements, lintkit.ObjectStatement{Statement: &file.contract[i], Partial: file.Statements[i].partial})
	}
	return statements
}

// dropsSchema reports a DROP SCHEMA, or a DROP DATABASE on an engine where a
// schema is a database and the two are one statement.
func dropsSchema(dialect string, w []string) bool {
	return lintkit.HasWordPrefix(w, "DROP", "SCHEMA") ||
		lintkit.HasWordPrefix(w, "DROP", "DATABASE") && describedDialects.Get(dialect).schemaIsDatabase
}

// objectDropBaselineSubjects are the statements destructive/drop-object reads the starting state
// for: the drops it reports that hold a change only that state decides
// ([stateMayDecide]), and the schema drops, whose tables that state lists.
func objectDropBaselineSubjects(file *File) []int {
	var subjects []int
	for _, change := range file.changed {
		if dropsDatabaseObject(file.dialect, &file.Statements[change.StatementIndex]) && stateMayDecide(file, change) {
			subjects = append(subjects, change.StatementIndex)
		}
	}
	if file.IsUp {
		for i := range file.Statements {
			if dropsSchema(file.dialect, file.Statements[i].Words) {
				subjects = append(subjects, i)
			}
		}
	}
	slices.Sort(subjects)
	return slices.Compact(subjects)
}

// droppedSchemaSubjects names the schemas a statement drops ([dropsSchema]), each
// followed by the tables the starting state shows it holding, less the tables
// an earlier statement of the file drops. It names nothing for any other
// statement. A state nobody read, or one that names no schema, lists no table,
// so a schema reads as holding none there.
func droppedSchemaSubjects(file *File, stmt *Statement) []Subject {
	w := stmt.Words
	if !dropsSchema(file.dialect, w) {
		return nil
	}
	dropped := tablesDroppedBefore(file, stmt.Index)
	var subjects []Subject
	for j := lintkit.SkipIfExists(w, 2); j < len(w); {
		name, next, ok := lintkit.IdentifierAt(w, stmt.sourceWords, j)
		if !ok {
			break
		}
		subjects = append(subjects, Subject{Kind: SubjectSchema, Name: name.Name})
		for _, table := range file.baseline.SchemaTables(name.Normalized) {
			if !slices.Contains(dropped, name.Normalized+"."+lintkit.NormalizeIdent(table)) {
				subjects = append(subjects, Subject{Kind: SubjectTable, Name: table, Parent: name.Name})
			}
		}
		if next >= len(w) || w[next] != "," {
			break
		}
		j = next + 1
	}
	return subjects
}

// tablesDroppedBefore lists the schema-qualified tables, in the linter's
// normalized form, that a DROP TABLE before statement index of the file drops.
func tablesDroppedBefore(file *File, index int) []string {
	var dropped []string
	for i := range min(index, len(file.Statements)) {
		w := file.Statements[i].Words
		if !lintkit.HasWordPrefix(w, "DROP", "TABLE") {
			continue
		}
		for j := lintkit.SkipIfExists(w, 2); j < len(w); {
			ref, next := lintkit.TableRefAt(w, w, j)
			if ref.Normalized == "" {
				break
			}
			dropped = append(dropped, ref.Normalized)
			if next >= len(w) || w[next] != "," {
				break
			}
			j = next + 1
		}
	}
	return dropped
}

func tableTruncatedRule() Rule {
	const name, title = "destructive/truncate-table", "table truncated"
	return Rule{
		Name:     name,
		Title:    title,
		Severity: SeverityError,
		CheckFile: func(file *File) []Finding {
			return existingTableFindings(file, name, title, func(stmt *Statement) rowLoss {
				if !lintkit.HasWordPrefix(stmt.Words, "TRUNCATE") {
					return rowLoss{}
				}
				return rowLoss{
					text: "TRUNCATE deletes all rows from the table; take a verified backup first and require an explicit destructive apply",
					from: truncatedTables(stmt),
				}
			})
		},
	}
}

// truncatedTables are the tables a TRUNCATE names. An empty reference among
// them is what it empties beside those: with CASCADE every table that
// references one of them, and a table that was not read.
func truncatedTables(stmt *Statement) []lintkit.TableReference {
	w := stmt.Words
	at := 1
	if at < len(w) && w[at] == "TABLE" {
		at++
	}
	var tables []lintkit.TableReference
	for at = lintkit.SkipIfExists(w, at); ; at++ {
		if at < len(w) && w[at] == "ONLY" {
			at++
		}
		table, next := lintkit.TableRefAt(w, stmt.sourceWords, at)
		tables = append(tables, table)
		if next < len(w) && w[next] == "*" {
			next++
		}
		if table.Normalized == "" || next >= len(w) || w[next] != "," {
			break
		}
		at = next
	}
	if cascades(w) {
		tables = append(tables, lintkit.TableReference{})
	}
	return tables
}

func rlsDisabledRule() Rule {
	return Rule{
		Name:     "security/disable-row-level-security",
		Title:    "row-level security disabled",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.DisablesRowSecurity(stmt.Words) {
				return false, ""
			}
			return true, "DISABLE ROW LEVEL SECURITY removes an access-control protection; verify replacement authorization before applying"
		},
	}
}

// rlsForceRemovedRule reports the other way to take row-level security away
// from a table. NO FORCE leaves the policies in force for every role but the
// table's owner, which then reads and writes past all of them -- and the owner
// is often the role an application connects as. security/disable-row-level-security does not cover it: its
// title says row-level security is disabled, and here it stays enabled.
func rlsForceRemovedRule() Rule {
	return Rule{
		Name:     "security/no-force-row-level-security",
		Title:    "row-level security no longer forced",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.UnforcesRowSecurity(stmt.Words) {
				return false, ""
			}
			return true, "NO FORCE ROW LEVEL SECURITY exempts the table owner from every policy on the table; verify the owner is not a role the policies must hold before applying"
		},
	}
}

// dataDependentRules covers changes whose safety depends on existing row data.
const notNullWithoutDefaultAdvice = "fails or blocks on populated tables; add it nullable, backfill, then enforce NOT NULL in a later migration"

func fillsRequiredColumns(policy descriptor.Lint) bool {
	return policy.TypeRestatements == "mytype"
}

func dataDependentRules() []Rule {
	return []Rule{
		{
			Name: "data-dependent/implicit-fill", Title: "implicit values assigned to existing rows", Severity: SeverityWarning,
			Dialects:  lintDialects(fillsRequiredColumns),
			CheckFile: func(file *File) []Finding { return addedRequiredColumns(file, "data-dependent/implicit-fill") },
		},
		{
			Name:     "data-dependent/add-not-null-column",
			Title:    "non-nullable column added without a default",
			Severity: SeverityWarning,
			// File-level: adding a NOT NULL column to a table this same migration
			// created targets an empty table, so the add cannot fail on existing
			// rows and is exempt — the ADD-side analogue of the create-then-drop
			// exemption in destructive/drop-table (tableDroppedRule).
			CheckFile: notNullWithoutDefaultFindings,
			// The ADD COLUMN half reads text. The rename half cannot: the
			// retired column's type, nullability and default live in an earlier
			// file or the base schema, never in the RENAME statement. Declaring
			// the stronger of the two inputs is what puts this rule's files in
			// [Analysis.BaselineVersions] and, on a run that supplies no
			// baseline, in [Analysis.UnmetInputs].
			Input: InputBaselineSchema,
			BaselineSubjects: func(file *File) []int {
				return unionSubjects(file, renameAddSideStatements, ifNotExistsCreates)
			},
		},
	}
}

func notNullWithoutDefaultFindings(file *File) []Finding {
	if !file.IsUp {
		return nil
	}
	return append(addedRequiredColumns(file, "data-dependent/add-not-null-column"), renamedColumnAddFindings(file)...)
}

func addedRequiredColumns(file *File, rule string) []Finding {
	implicit := rule == "data-dependent/implicit-fill"
	if !file.IsUp {
		return nil
	}
	var findings []Finding
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if !lintkit.IsAlterTable(stmt.Words) {
			continue
		}
		policy := lintkit.AddedColumnPolicy{
			BareList:         lintOf(file.dialect).BareAddColumnList,
			IncludeGenerated: file.compatibility == CompatibilityProfileAtlas,
		}
		subjects := reportSubjects(lintkit.NonNullableAddedColumnSubjects(stmt.Words, stmt.sourceWords, policy))
		if len(subjects) == 0 {
			continue
		}
		if file.emptyTable(i, lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)) {
			continue
		}
		for _, subject := range subjects {
			var value string
			var skip bool
			if target := lintOf(file.dialect); fillsRequiredColumns(target) {
				value, skip = mytype.ImplicitFill(target, stmt.Words, stmt.sourceWords, subject.Name)
			}
			if skip || implicit != (value != "") {
				continue
			}
			if !implicit {
				findings = append(findings, notNullWithoutDefaultFindingsFor(file.Path, stmt.Line, i, []Subject{subject})...)
				continue
			}
			if !filledLater(file, i, subject) {
				findings = append(findings, Finding{
					Rule: rule, Title: "implicit values assigned to existing rows", Severity: SeverityWarning,
					File: file.Path, Line: stmt.Line, Context: statementFindingContext(i, subject),
					Message: fmt.Sprintf("adding non-nullable column %s on %s implicitly sets existing rows with %s", subject.Name, subject.Parent, value),
				})
			}
		}
	}
	return findings
}

// Only a full-table assignment fills every row. A WHERE or LIMIT may leave
// rows with the implicit value.
func filledLater(file *File, at int, column Subject) bool {
	for i := at + 1; i < len(file.Statements); i++ {
		stmt := &file.Statements[i]
		w := stmt.Words
		if !lintkit.HasWordPrefix(w, "UPDATE") || slices.Contains(w, "WHERE") || slices.Contains(w, "LIMIT") {
			continue
		}
		table, next := lintkit.TableRefAt(w, stmt.sourceWords, 1)
		if table.Normalized == lintkit.NormalizeIdent(column.Parent) && next+3 < len(w) && w[next] == "SET" && lintkit.NormalizeIdent(w[next+1]) == lintkit.NormalizeIdent(column.Name) && w[next+2] == "=" && w[next+3] != "DEFAULT" {
			return true
		}
	}
	return false
}

// renamedColumnAddFindings reports the add side of a column rename, on the
// compatibility surface only.
//
// That surface models a rename structurally, as the retirement of one name plus
// the introduction of another (see [renamedNames]); the retirement is already
// reported as destructive, and this is its other half. If the retired column
// rejected NULL and had no default, the introduced name is a non-nullable column
// with no default, which is exactly what data-dependent/add-not-null-column is about. Measured against the
// pinned community binary v1.3.0 on PostgreSQL 16: `CREATE TABLE users (id int
// NOT NULL)` in one file and `ALTER TABLE users RENAME COLUMN id TO oid` in the
// next reports BOTH the drop of "id" and the add of an `integer` column "oid",
// and exits 1.
//
// The native surface deliberately does not get this. It models a rename as a
// rename, and a rename does not fail on a populated table -- saying it would
// there would be a claim about the statement that is not true of the statement
// Ptah's own analyzer describes. On the compatibility surface the drop-plus-add
// model is the contract, so the claim follows the model.
//
// It needs facts the statement does not carry: the retired column's type,
// nullability and default live in an earlier file or the base schema. They come
// from [Options.Baseline], so a run without a dev database reports nothing here
// rather than guessing. A rename this file's own CREATE TABLE exempts is already
// gone from [fileRenames], which is the same exemption the loop above applies to
// a plain ADD COLUMN and is measured the same way.
func renamedColumnAddFindings(file *File) []Finding {
	var findings []Finding
	for _, rename := range renameAddSideCandidates(file) {
		for _, name := range rename.names {
			subject, ok := renamedColumnAddSubject(file, name)
			if !ok {
				continue
			}
			findings = append(findings, Finding{
				Rule:     "data-dependent/add-not-null-column",
				Title:    "non-nullable column added without a default",
				Severity: SeverityWarning,
				File:     file.Path,
				Line:     rename.line,
				Message: fmt.Sprintf(
					"RENAME introduces NOT NULL column %s without a DEFAULT, which %s",
					subject.Name,
					notNullWithoutDefaultAdvice,
				),
				Context: statementFindingContext(rename.statementIndex, subject),
			})
		}
	}
	return findings
}

// renamedColumnAddSubject resolves the column a rename introduces against the
// schema state its version starts from, and reports whether that column is the
// non-nullable, default-less shape data-dependent/add-not-null-column covers.
//
// Every unresolved case returns false: an unreadable rename, a column the
// baseline does not carry, or no baseline at all. Reporting requires having
// established the column's shape, and a run that has not established it must not
// claim the migration will fail on data.
func renamedColumnAddSubject(file *File, name renamedName) (Subject, bool) {
	if name.introduced == "" || name.normalized == "" {
		return Subject{}, false
	}
	column, ok := file.baseline.Column(name.owner.Normalized, name.normalized)
	if !ok || !column.NotNull || column.HasDefault {
		return Subject{}, false
	}
	return Subject{
		Kind:     SubjectColumn,
		Name:     name.introduced,
		Parent:   name.parent,
		DataType: column.DataType,
	}, true
}

// notNullWithoutDefaultFindingsFor reports one finding per column an ALTER
// TABLE adds, for the same reason [tableDroppedFindings] does: each added
// column fails independently against existing rows, and a single finding
// carrying several of them left every column past the first unreported.
//
// Source order is preserved rather than sorted. A DROP TABLE comma list names
// tables whose written order means nothing, but ADD COLUMN clauses are the
// column order the operator wrote and will read the failure in -- and it is the
// order measured from the analyzer this tool is compatible with, which orders
// these by clause and dropped tables by name.
func notNullWithoutDefaultFindingsFor(filePath string, line, statementIndex int, subjects []Subject) []Finding {
	findings := make([]Finding, 0, len(subjects))
	for _, subject := range subjects {
		findings = append(findings, Finding{
			Rule:     "data-dependent/add-not-null-column",
			Title:    "non-nullable column added without a default",
			Severity: SeverityWarning,
			File:     filePath,
			Line:     line,
			Message: fmt.Sprintf(
				"adding NOT NULL column %s without a DEFAULT %s",
				subject.Name,
				notNullWithoutDefaultAdvice,
			),
			Context: statementFindingContext(statementIndex, subject),
		})
	}
	return findings
}

// migrationFormRules covers the MF family: file-level migration hygiene.
func migrationFormRules() []Rule {
	return []Rule{
		{
			// MF101P, MF102P: Ptah's own rules inside the Atlas MF family, so
			// the suffix the identifier convention asks for; the bare codes
			// are the Atlas checks unique.go reports (stokaro/ptah#2942).
			Name:      "file-form/missing-down",
			Title:     "missing down migration",
			Severity:  SeverityWarning,
			wholeFile: true,
			CheckFile: func(file *File) []Finding {
				// A repeatable migration has no down file: a rollback refuses a
				// database that recorded one.
				if !file.IsUp || file.HasPair || file.Repeatable {
					return nil
				}
				return []Finding{{
					Rule:     "file-form/missing-down",
					Title:    "missing down migration",
					Severity: SeverityWarning,
					File:     file.Path,
					Message:  "no matching .down.sql exists; a failed deploy cannot be rolled back mechanically",
				}}
			},
		},
		{
			Name:      "file-form/empty-migration",
			Title:     "empty migration",
			Severity:  SeverityWarning,
			wholeFile: true,
			CheckFile: func(file *File) []Finding {
				if !file.IsUp || len(file.Statements) > 0 {
					return nil
				}
				return []Finding{{
					Rule:     "file-form/empty-migration",
					Title:    "empty migration",
					Severity: SeverityWarning,
					File:     file.Path,
					Message:  "the migration contains no executable statements; delete it or fill it in",
				}}
			},
		},
		{
			Name:      "file-form/refused-file",
			Title:     "file a run refuses the directory for",
			Severity:  SeverityError,
			wholeFile: true,
			CheckFile: func(file *File) []Finding {
				if file.RunRefusal == "" {
					return nil
				}
				return []Finding{{
					Rule:     "file-form/refused-file",
					Title:    "file a run refuses the directory for",
					Severity: SeverityError,
					File:     file.Path,
					Message:  file.RunRefusal,
				}}
			},
		},
		{
			Name:      "file-form/file-name",
			Title:     "non-conventional file name",
			Severity:  SeverityWarning,
			wholeFile: true,
			CheckFile: func(file *File) []Finding {
				// file-form/refused-file reports a file a run refuses the directory for.
				if file.WellFormedName || file.RunRefusal != "" {
					return nil
				}
				message := "file name does not match NNNNNNNNNN_description.(up|down).sql; the migrator will not pick it up"
				if file.Direction != "" {
					// Defense in depth: unreachable while the migrator's
					// parser matches the strict convention (#245 fixed its
					// lenient regexp), but if they ever diverge again a name
					// the migrator would RUN despite its odd spelling is more
					// surprising than one it skips, so say so.
					message = fmt.Sprintf("ambiguous file name: the migrator runs this as a %s migration even though it does not end in .%s.sql; rename it to NNNNNNNNNN_description.%s.sql", file.Direction, file.Direction, file.Direction)
				}
				return []Finding{{
					Rule:     "file-form/file-name",
					Title:    "non-conventional file name",
					Severity: SeverityWarning,
					File:     file.Path,
					Message:  message,
				}}
			},
		},
	}
}

// compatibilityRules covers the BC family: changes that break deployed code.
func compatibilityRules() []Rule {
	return []Rule{
		{
			Name:     "rollout/rename",
			Title:    "rename breaks deployed code",
			Severity: SeverityWarning,
			// The starting state shows a CREATE TABLE IF NOT EXISTS of a
			// table that is new, which no deployed client read ([createsAbsentTable]).
			Input:            InputBaselineRefinement,
			BaselineSubjects: ifNotExistsCreates,
			// File-level so the same-file-created exemption in [fileRenames]
			// applies: renaming an object this migration itself introduced
			// breaks no deployed reader. One finding per statement regardless of
			// how many names the statement renames -- the advice is the same for
			// all of them and is about the statement, not about each name.
			CheckFile: func(file *File) []Finding {
				if file.compatibility == CompatibilityProfileAtlas {
					// The compatibility surface classifies the same event as a
					// destructive change instead; see [renamedNames].
					return nil
				}
				var findings []Finding
				for _, rename := range fileRenames(file) {
					findings = append(findings, Finding{
						Rule:     "rollout/rename",
						Title:    "rename breaks deployed code",
						Severity: SeverityWarning,
						File:     file.Path,
						Line:     rename.line,
						Message:  "renames are not backwards compatible: " + renameRetiredNameAdvice,
						Context:  statementFindingContext(rename.statementIndex),
					})
				}
				return findings
			},
		},
	}
}

func sqliteRules() []Rule {
	return []Rule{
		{
			Name:     "rewrite/set-not-null",
			Title:    "not-null constraint added without a default",
			Severity: SeverityWarning,
			Dialects: lintDialects(func(described descriptor.Lint) bool { return described.SetNotNullRebuilds }),
			// The ALTER TABLE spelling reads text. A table rebuild that makes
			// a column NOT NULL is the other spelling, and whether the column
			// was nullable is in the starting state, not in the file.
			Input:            InputBaselineSchema,
			BaselineSubjects: notNullRebuildSubjects,
			CheckFile: func(file *File) []Finding {
				if !file.IsUp {
					return nil
				}
				var findings []Finding
				for i := range file.Statements {
					stmt := &file.Statements[i]
					if !lintkit.IsAlterTable(stmt.Words) || !lintkit.ScanSetNotNull(stmt.Words) {
						continue
					}
					findings = append(findings, Finding{
						Rule: "rewrite/set-not-null", Title: "not-null constraint added without a default", Severity: SeverityWarning,
						File: file.Path, Line: stmt.Line,
						Message: "SQLite cannot safely enforce NOT NULL on existing nullable data without a staged rebuild and backfill",
						Context: statementFindingContext(i),
					})
				}
				return append(findings, rebuildNotNullFindings(file)...)
			},
		},
	}
}

// rebuildCopy is a table rebuild: the CREATE TABLE of its copy and the DROP
// TABLE of the table it replaces, as statement indexes.
type rebuildCopy struct {
	create, drop int
}

// notNullRebuildCopies are the table rebuilds rewrite/set-not-null compares
// with the old table, in file order.
//
// On the Atlas profile they are the replacements the community binary folds
// into one table change ([lintkit.AtlasReplacements]), whatever the copy
// writes: the binary reads the change from the schemas on each side, so a
// `new_t` copy that makes a column NOT NULL reports LT101 there. A copy under
// another name is a new table and a drop there, and changes no column.
//
// Elsewhere they are the copies the rebuild matcher reads, under any name:
// whether the copy loses a column is destructive/drop-column's question, and
// a NULL row makes the copy fail either way.
func notNullRebuildCopies(file *File) []rebuildCopy {
	if !file.IsUp {
		return nil
	}
	var copies []rebuildCopy
	if file.compatibility == CompatibilityProfileAtlas {
		for _, replacement := range lintkit.AtlasReplacements(file.dialect, file.sessionStart, file.contract, file.baseline) {
			copies = append(copies, rebuildCopy{create: replacement.Create, drop: replacement.Drop})
		}
		return copies
	}
	for drop, change := range lintkit.RebuildChanges(file.dialect, file.sessionStart, file.contract, baselineColumns(file)) {
		copies = append(copies, rebuildCopy{create: change.Create, drop: drop})
	}
	slices.SortFunc(copies, func(a, b rebuildCopy) int { return a.create - b.create })
	return copies
}

// notNullRebuildSubjects are the statements whose rebuild rewrite/set-not-null
// compares with the starting state: the CREATE TABLE of each Atlas-profile
// replacement, which the text alone finds, and elsewhere the DROP TABLE that
// ends each rebuild's steps, since the native matcher needs the old table's
// columns before it reads a copy at all.
func notNullRebuildSubjects(file *File) []int {
	if !file.IsUp {
		return nil
	}
	if file.compatibility != CompatibilityProfileAtlas {
		return lintkit.RebuildCandidates(file.dialect, file.sessionStart, file.contract)
	}
	var creates []int
	for _, copied := range notNullRebuildCopies(file) {
		creates = append(creates, copied.create)
	}
	return creates
}

// rebuildNotNullFindings reports the columns a table rebuild makes NOT NULL
// without a DEFAULT: the copy declares the column NOT NULL, and the starting
// state shows the old column accepts NULL. The copy writes each row of the
// old table into the new one, so a row that holds NULL there and is written
// as NULL fails the copy (NOT NULL constraint failed). A column the copy gives
// a DEFAULT is the shape the community binary was measured silent on, on
// v1.4.0, and is not reported; a column the starting state does not show is
// not judged.
func rebuildNotNullFindings(file *File) []Finding {
	var findings []Finding
	for _, copied := range notNullRebuildCopies(file) {
		drop := &file.Statements[copied.drop]
		tables, _ := lintkit.DroppedTables(drop.Words, drop.sourceWords)
		if len(tables) != 1 {
			continue
		}
		create := &file.Statements[copied.create]
		for _, definition := range lintkit.CreatedColumnDefinitions(&file.contract[copied.create]) {
			if !definition.NotNull || definition.Default {
				continue
			}
			old, ok := file.baseline.Column(tables[0].Normalized, definition.Column.Normalized)
			if !ok || old.NotNull {
				continue
			}
			findings = append(findings, Finding{
				Rule: "rewrite/set-not-null", Title: "not-null constraint added without a default", Severity: SeverityWarning,
				File: file.Path, Line: create.Line,
				Message: fmt.Sprintf("the table rebuild makes nullable column %s.%s NOT NULL without a DEFAULT, and the copy fails on "+
					"the first row it writes NULL into it (NOT NULL constraint failed). Backfill first (UPDATE %s SET %s = ... WHERE %s IS NULL), "+
					"or copy the column through IFNULL(%s, value)",
					tables[0].Name, definition.Column.Name, tables[0].Name, definition.Column.Name, definition.Column.Name, definition.Column.Name),
				Context: statementFindingContext(copied.create, Subject{
					Kind: SubjectColumn, Name: definition.Column.Name, Parent: tables[0].Name,
				}),
			})
		}
	}
	return findings
}

// droppedColumnSubjects returns the columns an ALTER TABLE statement drops.
func droppedColumnSubjects(dialect string, w, sourceWords []string) []Subject {
	return tableDropSubjects(dialect, w, sourceWords, lintkit.DropsColumn)
}

// tableDropSubjects returns a column subject for each of the drops of kind an
// ALTER TABLE statement holds ([lintkit.TableDrops]).
func tableDropSubjects(dialect string, w, sourceWords []string, kind lintkit.TableDropKind) []Subject {
	var subjects []Subject
	for _, drop := range lintkit.TableDrops(dialect, w) {
		if drop.Kind == kind {
			subjects = append(subjects, Subject{
				Kind:   SubjectColumn,
				Name:   lintkit.SourceWordAt(w, sourceWords, drop.At),
				Parent: lintkit.AlterTableReference(w, sourceWords).Name,
			})
		}
	}
	return subjects
}

// scanAlterColumnType reports whether an ALTER TABLE statement changes a
// column's type via ALTER [COLUMN] name [SET DATA] TYPE. The ordered scan
// keeps a column merely named "type" (e.g. ALTER COLUMN type SET NOT NULL)
// from matching.
func scanAlterColumnType(w []string) bool {
	for _, i := range lintkit.ClauseStarts(w) {
		if i >= len(w) || w[i] != "ALTER" {
			continue
		}
		j := i + 1
		if j < len(w) && w[j] == "COLUMN" {
			j++
		}
		j = lintkit.SkipIfExists(w, j)
		if j >= len(w) || !lintkit.IdentLike(w[j]) {
			continue
		}
		k := j + 1
		if k+1 < len(w) && w[k] == "SET" && w[k+1] == "DATA" {
			k += 2
		}
		if k < len(w) && w[k] == "TYPE" {
			return true
		}
	}
	return false
}

// scanDropForeignKey reports whether an ALTER TABLE statement drops a foreign
// key via the MySQL-family DROP FOREIGN KEY form. The ANSI DROP CONSTRAINT
// <name> form does not encode the constraint type, so it is not matched here.
func scanDropForeignKey(w []string) bool { return lintkit.ScanDropClause(w, "DROP", "FOREIGN", "KEY") }

// scanDropCheck reports whether an ALTER TABLE statement drops a check
// constraint via the DROP CHECK form.
func scanDropCheck(w []string) bool { return lintkit.ScanDropClause(w, "DROP", "CHECK") }

// scanPrincipalDrop reports DROP USER and DROP GROUP on a target whose
// principals are users and groups ([capability.GroupPrincipals]), which is
// YDB: there a user or a group is the principal a role is elsewhere, and
// dropping one removes what it was granted as DROP ROLE does.
func scanPrincipalDrop(w []string, target Target) bool {
	if len(w) < 2 || w[0] != "DROP" || !target.Capabilities.Has(capability.GroupPrincipals) {
		return false
	}
	return w[1] == "USER" || w[1] == "GROUP"
}

// Describe renders one finding as a single human-readable line naming the
// file, the line when the finding has one, the severity, the rule name, the
// message and the rule title. File-level findings — naming and pairing — carry
// no line number and render without one.
//
// The line is meant to be read, not parsed: consume [Finding] itself when the
// fields matter to a caller.
func Describe(f Finding) string {
	location := f.File
	if f.Line > 0 {
		location = fmt.Sprintf("%s:%d", f.File, f.Line)
	}
	return fmt.Sprintf("%s [%s] %s: %s (%s)", location, f.Severity, f.Rule, f.Message, f.Title)
}

// sharedDialect returns a dialect both lists judge, "every dialect" where
// either list is empty, or the empty string for lists that do not overlap.
func sharedDialect(a, b []string) string {
	if len(a) == 0 || len(b) == 0 {
		return "every dialect"
	}
	for _, dialect := range a {
		if slices.Contains(b, dialect) {
			return dialect
		}
	}
	return ""
}
