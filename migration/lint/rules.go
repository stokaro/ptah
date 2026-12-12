package lint

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintnames"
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
	rules = append(rules, openCommentRules()...)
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
		routineBodyNotAnalyzedRule(),
		statementNotParsedRule(),
		immutableRoutineReadsTheClockRule(),
		tableTruncatedRule(),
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

// tableDroppedRule reports destructive/drop-table on a DROP TABLE and, on MariaDB, on a
// CREATE OR REPLACE TABLE. The replace form drops the named table and
// recreates it empty -- measured on MariaDB 12.3.3, a table holding rows
// holds none once its CREATE OR REPLACE TABLE runs -- so it destroys existing
// data exactly as DROP TABLE does, under a name that never mentions DROP. The
// TEMPORARY form is excluded by [replacedTableRef]: it replaces only a
// session-local table, so it destroys nothing that outlives the session.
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
			created := make(map[string]bool)
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if ref := newTable(file, i); ref != "" {
					created[ref] = true
					continue
				}
				if rebuilds.Drops[i] {
					continue
				}
				if a, b, ok := exchangedTables(stmt.Words, stmt.sourceWords); ok {
					exchangeCreated(created, a, b)
					continue
				}
				if ref, isReplace := replacedTableRef(stmt.Words, stmt.sourceWords); isReplace {
					if ref.Normalized != "" && lintkit.RefersToCreated(created, ref.Normalized) {
						continue
					}
					findings = append(findings, tableReplacedFinding(file.Path, stmt.Line, i, ref))
					continue
				}
				if !lintkit.HasWordPrefix(stmt.Words, "DROP", "TABLE") {
					continue
				}
				unsafeTables, complete := lintkit.DroppedTablesNotCreated(stmt.Words, stmt.sourceWords, created)
				unsafeTables = withoutAbsentTables(file, i, unsafeTables)
				if complete && len(unsafeTables) == 0 {
					continue
				}
				findings = append(findings, tableDroppedFindings(file.Path, stmt.Line, i, unsafeTables)...)
			}
			return append(findings, tableRenamedFindings(file)...)
		},
	}
}

// exchangedTables reads ClickHouse's EXCHANGE TABLES a AND b, which swaps the
// names of two tables in one step.
func exchangedTables(w, sourceWords []string) (a, b string, ok bool) {
	if !lintkit.HasWordPrefix(w, "EXCHANGE", "TABLES") {
		return "", "", false
	}
	first, next := lintkit.TableRefAt(w, sourceWords, 2)
	if first.Normalized == "" || next >= len(w) || w[next] != "AND" {
		return "", "", false
	}
	second, _ := lintkit.TableRefAt(w, sourceWords, next+1)
	if second.Normalized == "" {
		return "", "", false
	}
	return first.Normalized, second.Normalized, true
}

// exchangeCreated swaps whether the file created the tables named a and b, as
// EXCHANGE TABLES swaps the tables the names hold. A ClickHouse rebuild creates
// its copy, fills it and swaps it in, so the DROP TABLE that ends it names the
// old table and its rows: without the swap that drop reads as the drop of a
// table the file created, which loses nothing, and the rule stays silent.
func exchangeCreated(created map[string]bool, a, b string) {
	createdA, createdB := lintkit.RefersToCreated(created, a), lintkit.RefersToCreated(created, b)
	for name := range created {
		named := map[string]bool{name: true}
		if lintkit.RefersToCreated(named, a) || lintkit.RefersToCreated(named, b) {
			delete(created, name)
		}
	}
	if createdB {
		created[a] = true
	}
	if createdA {
		created[b] = true
	}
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

func tableDroppedFindings(filePath string, line, statementIndex int, tables []lintkit.TableReference) []Finding {
	finding := func(message string, subjects ...Subject) Finding {
		return Finding{
			Rule:     "destructive/drop-table",
			Title:    "table dropped",
			Severity: SeverityError,
			File:     filePath,
			Line:     line,
			Message:  message,
			Context:  statementFindingContext(statementIndex, subjects...),
		}
	}
	if len(tables) == 0 {
		return []Finding{finding("DROP TABLE permanently deletes the table and every row in it; " + tableDroppedAdvice)}
	}

	ordered := orderedDropTargets(tables)
	findings := make([]Finding, 0, len(ordered))
	for _, table := range ordered {
		findings = append(findings, finding(
			fmt.Sprintf("DROP TABLE permanently deletes table %s and every row in it; %s", table.Name, tableDroppedAdvice),
			Subject{Kind: SubjectTable, Name: table.Name},
		))
	}
	return findings
}

// replacedTableRef reads the table a non-temporary CREATE OR REPLACE TABLE
// statement replaces. isReplace is false for any other statement, including
// the TEMPORARY form (CREATE OR REPLACE TEMPORARY TABLE), which is a different
// four-word prefix and so never matches here: it replaces only a table local to
// the session, and destroys no row that outlives it.
//
// A true isReplace with a zero tableReference means the target could not be
// parsed to the end. That is reported as an unnamed finding rather than
// treated as safe, the same fail-closed contract [droppedTablesNotCreated]
// documents for DROP TABLE.
func replacedTableRef(w, sourceWords []string) (ref lintkit.TableReference, isReplace bool) {
	if !lintkit.HasWordPrefix(w, "CREATE", "OR", "REPLACE", "TABLE") {
		return lintkit.TableReference{}, false
	}
	ref, _ = lintkit.TableRefAt(w, sourceWords, 4)
	return ref, true
}

// tableReplacedFinding reports the table a CREATE OR REPLACE TABLE statement
// destroys, in [tableDroppedRule]'s destructive/drop-table.
func tableReplacedFinding(filePath string, line, statementIndex int, table lintkit.TableReference) Finding {
	message := "CREATE OR REPLACE TABLE permanently deletes the table and every row in it; " + tableDroppedAdvice
	var subjects []Subject
	if table.Name != "" {
		message = fmt.Sprintf("CREATE OR REPLACE TABLE permanently deletes table %s and every row in it; %s",
			table.Name, tableDroppedAdvice)
		subjects = []Subject{{Kind: SubjectTable, Name: table.Name}}
	}
	return Finding{
		Rule:     "destructive/drop-table",
		Title:    "table dropped",
		Severity: SeverityError,
		File:     filePath,
		Line:     line,
		Message:  message,
		Context:  statementFindingContext(statementIndex, subjects...),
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
		// that is new, whose columns hold nothing yet ([newTable]), and a DROP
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
				subjects := withoutNewColumns(droppedColumnSubjects(stmt.Words, stmt.sourceWords), own[i])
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
		tables, _ := lintkit.DroppedTablesNotCreated(drop.Words, drop.sourceWords, nil)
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
		if lintkit.IsAlterTable(stmt.Words) && len(droppedColumnSubjects(stmt.Words, stmt.sourceWords)) > 0 {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

// droppedColumnReaderFindings reports one finding per dropped column that
// something reads, naming every reader.
func droppedColumnReaderFindings(file *File, stmt *Statement, index int) []Finding {
	var findings []Finding
	for _, subject := range droppedColumnSubjects(stmt.Words, stmt.sourceWords) {
		readers := readersAtColumnDrop(file, index, subject.Name,
			file.dependents.readers(lintkit.NormalizeIdent(subject.Parent), lintkit.NormalizeIdent(subject.Name)))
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
			for _, index := range typeChangeStatements(file) {
				if typeUnchangedByState(file, index) {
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
			if !lintkit.IsAlterTable(stmt.Words) || !scanDropNotNull(stmt.Words) {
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
		if generated || lintkit.IsAlterTable(w) && scanDropNamedConstraint(w) {
			drops = append(drops, i)
		}
	}
	return drops
}

// constraintRef is a constraint an ALTER TABLE clause drops or adds: by its
// normalized name, or as the table's primary key, which the MySQL-family
// DROP PRIMARY KEY names by its kind alone. An added one carries its kind and
// its definition: the normalized columns of a key, or a CHECK's condition.
// unchecked marks one added without checking the rows the table holds: SQL
// Server's WITH NOCHECK ADD.
type constraintRef struct {
	name       string
	primaryKey bool
	kind       lintext.BaselineConstraintKind
	columns    []string
	check      string
	unchecked  bool
}

// constraintsAddedBack reports whether a later statement of file adds back,
// on the same table, every constraint the statement at index drops: of the
// same name, or a primary key for DROP PRIMARY KEY, of the kind and with the
// definition the starting state holds for it.
//
// A planner writes that shape on purpose. SQL Server refuses ALTER COLUMN
// while a CHECK or a foreign key reads the column, and MySQL refuses a type
// change under a foreign key, so a type change drops the constraint, alters
// the column and adds the constraint back. Nothing is lost: the table holds
// the constraint after the file as before it (stokaro/ptah#7379).
//
// The name alone does not say the constraint came back: a foreign key added
// back as CHECK (1 = 1) under its name leaves orphan rows unchecked. So the
// state must have been read, and must hold the dropped constraint. A primary
// key or a unique constraint comes back on the same columns and a CHECK with
// the same condition, compared with the spaces outside string literals and
// any parentheses around the whole taken out. A CHECK added back WITH NOCHECK
// checks none of the rows the table holds, so it restores only one the state
// holds unchecked ([lintext.BaselineConstraint.NotValid]): over a trusted
// CHECK it keeps a row the file wrote in between that the CHECK refuses. A
// foreign key is not compared, since its referenced table and actions are not
// read here, so its drop stays reported, as is every drop of a run that read
// no state.
//
// The state is the one the run read for the file's version, or else the
// constraints a live database reports ([Options.ConstraintsAtStart]): the
// apply gate of `ptah migrations up` reads the target's for the first pending
// version, which starts from the target as it stands.
func constraintsAddedBack(file *File, index int) bool {
	state := file.baseline
	lookup, resolvable := "", false
	stmt := &file.Statements[index]
	table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized
	switch {
	case !file.baseline.Unread():
		lookup, resolvable = stateRef(file, table)
	case !file.atStart.Unread():
		// A live database is read as a whole, so a reference is matched as
		// written: a table of the connection's own schema under its bare
		// name, and one of another schema under its qualified name.
		state, lookup, resolvable = file.atStart, table, true
	default:
		return false
	}
	drops := droppedConstraints(stmt)
	if table == "" || !resolvable || len(drops) == 0 {
		return false
	}
	var added []constraintRef
	for i := index + 1; i < len(file.Statements); i++ {
		later := &file.Statements[i]
		if lintkit.IsAlterTable(later.Words) && lintkit.AlterTableReference(later.Words, later.sourceWords).Normalized == table {
			added = append(added, addedConstraints(later)...)
		}
	}
	for _, drop := range drops {
		held, found := drop.heldIn(state, lookup)
		if !found || !slices.ContainsFunc(added, func(add constraintRef) bool { return drop.addedBackBy(add, held) }) {
			return false
		}
	}
	return true
}

// heldIn is the constraint r drops as state records it on the table lookup
// names.
func (r constraintRef) heldIn(state lintkit.State, lookup string) (lintext.BaselineConstraint, bool) {
	if r.primaryKey {
		return state.TablePrimaryKey(lookup)
	}
	return state.TableConstraint(lookup, r.name)
}

// addedBackBy reports whether add restores held, the constraint r drops.
func (r constraintRef) addedBackBy(add constraintRef, held lintext.BaselineConstraint) bool {
	switch {
	case r.primaryKey != add.primaryKey, !r.primaryKey && (r.name == "" || add.name != r.name), add.kind != held.Kind:
		return false
	case add.unchecked && held.Kind == lintext.BaselineCheck && !held.NotValid:
		return false
	case held.Kind == lintext.BaselineCheck:
		return held.Check != "" && sameCondition(add.check, held.Check)
	case held.Kind == lintext.BaselinePrimaryKey, held.Kind == lintext.BaselineUnique:
		return len(held.Columns) > 0 && slices.Equal(add.columns, normalizedIdents(held.Columns))
	default:
		return false
	}
}

// normalizedIdents is names in the linter's normalized form.
func normalizedIdents(names []string) []string {
	normalized := make([]string, 0, len(names))
	for _, name := range names {
		normalized = append(normalized, lintkit.NormalizeIdent(name))
	}
	return normalized
}

// sameCondition reports whether two CHECK conditions are the same text once
// the spaces outside string literals, and parentheses around the whole, are
// taken out. A condition written in another spelling than the server holds,
// such as n > 0 for ([n]>(0)), is not the same.
func sameCondition(a, b string) bool {
	return a != "" && bareCondition(a) == bareCondition(b)
}

// bareCondition is condition without the spaces outside string literals and
// without parentheses around the whole.
func bareCondition(condition string) string {
	var b strings.Builder
	quoted := false
	for _, r := range condition {
		if r == '\'' {
			quoted = !quoted
		}
		if quoted || !unicode.IsSpace(r) {
			b.WriteRune(r)
		}
	}
	text := b.String()
	for len(text) >= 2 && text[0] == '(' && closingParen(text) == len(text)-1 {
		text = text[1 : len(text)-1]
	}
	return text
}

// closingParen is the index of the parenthesis that closes the one text
// opens with, outside string literals, or -1.
func closingParen(text string) int {
	depth, quoted := 0, false
	for i, r := range text {
		switch {
		case r == '\'':
			quoted = !quoted
		case quoted:
		case r == '(':
			depth++
		case r == ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// droppedConstraints lists the constraints the clauses of stmt drop: DROP
// CONSTRAINT, DROP FOREIGN KEY and DROP CHECK by name, and DROP PRIMARY KEY.
// A drop whose name cannot be read is listed without one, which nothing adds
// back.
//
// SQL Server drops several constraints in one clause, DROP CONSTRAINT a, b or
// DROP CONSTRAINT a, CONSTRAINT b, so a clause after a DROP CONSTRAINT that
// opens with CONSTRAINT, or with a word no other clause opens with, drops one
// more. Left out, the file that adds back a and not b would read as restoring
// every constraint the statement drops. A clause another engine refuses only
// lists one more drop to add back, which keeps the drop reported.
func droppedConstraints(stmt *Statement) []constraintRef {
	var drops []constraintRef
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

// addedConstraints lists the constraints the clauses of stmt add: ADD
// CONSTRAINT name, and ADD PRIMARY KEY with or without a name, each with its
// kind and definition, and CONSTRAINT name in the list a SQL Server ADD
// opens. SQL Server writes WITH CHECK or WITH NOCHECK in front of ADD, for the
// constraints the statement adds checked or unchecked, and the choice holds
// for every one after it.
func addedConstraints(stmt *Statement) []constraintRef {
	var adds []constraintRef
	unchecked, listing := false, false
	for _, start := range lintkit.ClauseStarts(stmt.Words) {
		at := start
		if lintkit.HasWordPrefix(stmt.Words[at:], "WITH", "CHECK") || lintkit.HasWordPrefix(stmt.Words[at:], "WITH", "NOCHECK") {
			unchecked = stmt.Words[at+1] == "NOCHECK"
			at += 2
		}
		// SQL Server adds several constraints in one clause, ADD CONSTRAINT
		// a ..., CONSTRAINT b ...; every one is added as the WITH says.
		switch {
		case lintkit.HasWordPrefix(stmt.Words[at:], "ADD"):
			at, listing = at+1, true
		case listing && lintkit.HasWordPrefix(stmt.Words[at:], "CONSTRAINT"):
		default:
			listing = false
			continue
		}
		add := constraintRef{unchecked: unchecked}
		if lintkit.HasWordPrefix(stmt.Words[at:], "CONSTRAINT") {
			name, next, ok := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, at+1)
			if !ok {
				continue
			}
			add.name, at = name.Normalized, next
		}
		add.primaryKey = lintkit.HasWordPrefix(stmt.Words[at:], "PRIMARY", "KEY")
		add.kind, add.columns, add.check = addedDefinition(stmt, at)
		if add.name != "" || add.primaryKey {
			adds = append(adds, add)
		}
	}
	return adds
}

// addedDefinition reads the kind and the definition of the constraint whose
// kind word stands at index at of stmt: the normalized key columns of a
// primary key or a unique constraint, and the source text of a CHECK's
// condition, parentheses included.
func addedDefinition(stmt *Statement, at int) (lintext.BaselineConstraintKind, []string, string) {
	w := stmt.Words
	var kind lintext.BaselineConstraintKind
	switch {
	case lintkit.HasWordPrefix(w[at:], "PRIMARY", "KEY"):
		kind, at = lintext.BaselinePrimaryKey, at+2
	case lintkit.HasWordPrefix(w[at:], "UNIQUE"):
		kind, at = lintext.BaselineUnique, at+1
	case lintkit.HasWordPrefix(w[at:], "FOREIGN", "KEY"):
		return lintext.BaselineForeignKey, nil, ""
	case lintkit.HasWordPrefix(w[at:], "CHECK"):
		end := lintkit.ClauseEndFrom(w, at+1)
		return lintext.BaselineCheck, nil, strings.Join(stmt.sourceWords[at+1:min(end, len(stmt.sourceWords))], " ")
	default:
		return lintext.BaselineOtherConstraint, nil, ""
	}
	for at < len(w) && (w[at] == "CLUSTERED" || w[at] == "NONCLUSTERED" || w[at] == "KEY" || w[at] == "INDEX") {
		at++
	}
	columns, _, ok := lintkit.KeyColumnList(w, stmt.sourceWords, at)
	if !ok {
		return kind, nil, ""
	}
	return kind, normalizedIdents(columns), ""
}

// droppedConstraintSubjects names each constraint an ALTER TABLE drops with
// DROP CONSTRAINT, with the kind the starting state records for it. A
// constraint the state does not hold, or a state nobody read, leaves the kind
// empty: the statement alone cannot tell a foreign key from a check.
func droppedConstraintSubjects(file *File, stmt *Statement) []Subject {
	if generated, ok := sqlserverexec.ReadGeneratedDrop(stmt.SQL); ok {
		kind := lintext.BaselineCheck
		if generated.PrimaryKey {
			kind = lintext.BaselinePrimaryKey
		}
		return []Subject{{Kind: SubjectConstraint, Parent: sqlserverexec.QuoteQualifiedName(generated.Table), ConstraintType: kind}}
	}
	table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords)
	lookup, resolvable := stateRef(file, table.Normalized)
	var subjects []Subject
	for _, start := range lintkit.ClauseStarts(stmt.Words) {
		if !lintkit.HasWordPrefix(stmt.Words[start:], "DROP", "CONSTRAINT") {
			continue
		}
		name, _, ok := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, lintkit.SkipIfExists(stmt.Words, start+2))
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
// DROP FOREIGN KEY, from the statement alone. A foreign key added back is not
// compared ([constraintRef.addedBackBy]), so the starting state could exempt no
// drop, and the rule does not ask for it: a run without one is not told a
// baseline is missing, and a run with a dev database replays no version for it.
func foreignKeyDroppedRule() Rule {
	const message = "dropping a foreign key removes referential-integrity enforcement; verify no application invariant relies on the database rejecting orphan rows before applying"
	return Rule{
		Name:     "integrity/drop-foreign-key",
		Title:    "foreign key dropped",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			return lintkit.IsAlterTable(stmt.Words) && scanDropForeignKey(stmt.Words), message
		},
	}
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
			if !scanEnumValueRemoval(stmt.Words) {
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
	"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIME",
	"LOCALTIMESTAMP", "NEXTVAL", "UUID_GENERATE_V4", "GEN_RANDOM_UUID",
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
	for _, word := range bodyWords {
		if slices.Contains(nonDeterministicCalls, word) {
			return strings.ToLower(word), true
		}
	}
	return "", false
}

func routineBodyNotAnalyzedRule() Rule {
	return Rule{
		Name:     "coverage/routine-body",
		Title:    "routine body not analyzed",
		Severity: SeverityInfo,
		CheckStatement: func(stmt *Statement) (bool, string) {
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
			if stmt.unparsed == "" {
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
			for i := range file.Statements {
				stmt := &file.Statements[i]
				if !dropsDatabaseObject(stmt) || skipsStatement(file, i) {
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

// dropsDatabaseObject reports a statement destructive/drop-object reports: a drop of an object
// whose loss removes behavior, principals or data.
func dropsDatabaseObject(stmt *Statement) bool {
	return scanDestructiveObjectDrop(stmt.Words) || stmt.hasEffect(lintext.FactStatefulDrop) || scanPrincipalDrop(stmt.Words, stmt.Target) ||
		scanStorageRemoval(stmt.Words)
}

// objectDropBaselineSubjects are the statements destructive/drop-object reads the starting state
// for: the drops it reports that hold a change only that state decides
// ([stateMayDecide]), and the schema drops, whose tables that state lists.
func objectDropBaselineSubjects(file *File) []int {
	var subjects []int
	for _, change := range file.changed {
		if dropsDatabaseObject(&file.Statements[change.StatementIndex]) && stateMayDecide(file, change) {
			subjects = append(subjects, change.StatementIndex)
		}
	}
	if file.IsUp {
		for i := range file.Statements {
			if lintkit.HasWordPrefix(file.Statements[i].Words, "DROP", "SCHEMA") {
				subjects = append(subjects, i)
			}
		}
	}
	slices.Sort(subjects)
	return slices.Compact(subjects)
}

// droppedSchemaSubjects names the schemas a DROP SCHEMA statement drops, each
// followed by the tables the starting state shows it holding, less the tables
// an earlier statement of the file drops. It names nothing for any other
// statement. A state nobody read, or one that names no schema, lists no table,
// so a schema reads as holding none there.
func droppedSchemaSubjects(file *File, stmt *Statement) []Subject {
	w := stmt.Words
	if !lintkit.HasWordPrefix(w, "DROP", "SCHEMA") {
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
	return Rule{
		Name:     "destructive/truncate-table",
		Title:    "table truncated",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.HasWordPrefix(stmt.Words, "TRUNCATE") {
				return false, ""
			}
			return true, "TRUNCATE deletes all rows from the table; take a verified backup first and require an explicit destructive apply"
		},
	}
}

func rlsDisabledRule() Rule {
	return Rule{
		Name:     "security/disable-row-level-security",
		Title:    "row-level security disabled",
		Severity: SeverityError,
		CheckStatement: func(stmt *Statement) (bool, string) {
			if !lintkit.IsAlterTable(stmt.Words) || !lintkit.HasWordSeq(stmt.Words, "DISABLE", "ROW", "LEVEL", "SECURITY") {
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
			if !lintkit.IsAlterTable(stmt.Words) || !lintkit.HasWordSeq(stmt.Words, "NO", "FORCE", "ROW", "LEVEL", "SECURITY") {
				return false, ""
			}
			return true, "NO FORCE ROW LEVEL SECURITY exempts the table owner from every policy on the table; verify the owner is not a role the policies must hold before applying"
		},
	}
}

// dataDependentRules covers changes whose safety depends on existing row data.
const notNullWithoutDefaultAdvice = "fails or blocks on populated tables; add it nullable, backfill, then enforce NOT NULL in a later migration"

func dataDependentRules() []Rule {
	return []Rule{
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
	var findings []Finding
	created := make(map[string]bool)
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if ref := newTable(file, i); ref != "" {
			created[ref] = true
			continue
		}
		if !lintkit.IsAlterTable(stmt.Words) {
			continue
		}
		subjects := reportSubjects(lintkit.NonNullableAddedColumnSubjects(stmt.Words, stmt.sourceWords))
		if len(subjects) == 0 {
			continue
		}
		if lintkit.RefersToCreated(created, lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized) {
			continue
		}
		findings = append(findings, notNullWithoutDefaultFindingsFor(file.Path, stmt.Line, i, subjects)...)
	}
	return append(findings, renamedColumnAddFindings(file)...)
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
	column, ok := file.baseline.Column(name.owner, name.normalized)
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
			Name:     "file-form/missing-down",
			Title:    "missing down migration",
			Severity: SeverityWarning,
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
			Name:     "file-form/empty-migration",
			Title:    "empty migration",
			Severity: SeverityWarning,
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
			Name:     "file-form/refused-file",
			Title:    "file a run refuses the directory for",
			Severity: SeverityError,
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
			Name:     "file-form/file-name",
			Title:    "non-conventional file name",
			Severity: SeverityWarning,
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
			// table that is new, which no deployed client read ([newTable]).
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
		for _, replacement := range lintkit.AtlasReplacements(file.contract, file.baseline) {
			copies = append(copies, rebuildCopy{create: replacement.Create, drop: replacement.Drop})
		}
		return copies
	}
	for drop, change := range lintkit.RebuildChanges(file.contract, baselineColumns(file)) {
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
		return lintkit.RebuildCandidates(file.contract)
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
		tables, _ := lintkit.DroppedTablesNotCreated(drop.Words, drop.sourceWords, nil)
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

// dropTargets are the keywords that can follow ALTER TABLE ... DROP when the
// clause drops something other than a column: constraints, the key family,
// partitioning, system versioning. A column with one of these names must be
// quoted to be valid SQL, and quoted identifiers keep their quotes in Words,
// so real columns never collide with this set.
var dropTargets = map[string]bool{
	"CONSTRAINT":   true,
	"INDEX":        true,
	"KEY":          true,
	"FOREIGN":      true,
	"PRIMARY":      true,
	"UNIQUE":       true,
	"CHECK":        true,
	"PARTITION":    true,
	"PARTITIONING": true,
	"SYSTEM":       true,
}

// droppedChangefeed reports YDB's `DROP CHANGEFEED name` at j, the word after
// DROP: CHANGEFEED and the changefeed's name after it. A column named
// changefeed that PostgreSQL or the MySQL family drops without the COLUMN
// keyword has no name after it, only the clause's end, a comma or CASCADE or
// RESTRICT, so it stays a column drop. YQL drops a column only with the
// keyword.
func droppedChangefeed(w []string, j int) bool {
	if w[j] != "CHANGEFEED" || j+1 >= len(w) || w[j+1] == "CASCADE" || w[j+1] == "RESTRICT" {
		return false
	}
	return lintkit.IdentLike(w[j+1])
}

// droppedColumnSubjects returns the columns an ALTER TABLE statement drops.
// The COLUMN keyword is optional in PostgreSQL and the MySQL family, so a
// clause-head DROP followed by an identifier counts unless the identifier is
// a known non-column DROP target (DROP CONSTRAINT, DROP PRIMARY KEY, ...).
func droppedColumnSubjects(w, sourceWords []string) []Subject {
	table := lintkit.AlterTableReference(w, sourceWords)
	var subjects []Subject
	for _, i := range lintkit.ClauseStarts(w) {
		if i >= len(w) || w[i] != "DROP" {
			continue
		}
		j := i + 1
		explicit := false
		if j < len(w) && w[j] == "COLUMN" {
			explicit = true
			j++
		}
		j = lintkit.SkipIfExists(w, j)
		if j >= len(w) {
			continue
		}
		if !explicit && (dropTargets[w[j]] || droppedChangefeed(w, j)) {
			continue
		}
		if lintkit.IdentLike(w[j]) {
			subjects = append(subjects, Subject{
				Kind:   SubjectColumn,
				Name:   lintkit.SourceWordAt(w, sourceWords, j),
				Parent: table.Name,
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

// scanDropNotNull reports whether an ALTER TABLE statement removes a column's
// NOT NULL attribute via ALTER [COLUMN] name DROP NOT NULL.
func scanDropNotNull(w []string) bool {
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
		if lintkit.HasWordPrefix(w[j+1:], "DROP", "NOT", "NULL") {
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

// scanDropNamedConstraint reports whether an ALTER TABLE statement drops a
// constraint by name via the ANSI DROP CONSTRAINT <name> form, whose constraint
// type is not recoverable from the SQL. This is the untyped fallback (integrity/drop-untyped-constraint);
// the typed forms above are reported by the CD family.
func scanDropNamedConstraint(w []string) bool { return lintkit.ScanDropClause(w, "DROP", "CONSTRAINT") }

// scanEnumValueRemoval reports whether a statement removes an enum value.
//
// Both forms are anchored on the statement they belong to, which is the whole
// point. Unanchored, the scan walked every word a statement carried -- and a
// routine body is words. `CREATE FUNCTION f() ... BEGIN ATOMIC DELETE FROM
// pg_enum; END` reported destructive/remove-enum-value at error severity, against the one family the
// apply gate refuses on, for a migration that creates a function and removes no
// enum value. The `$$`-quoted spelling of the same body did not, because a
// dollar-quoted body is one token: the rule's answer depended on how the author
// quoted a body it had no business reading (stokaro/ptah#2358).
//
// The tree already pins the principle this restores: a DROP TABLE inside a
// procedure body runs when somebody calls the procedure and never at migration
// time (migration/lint/compound_routine_body_test.go). destructive/drop-table and data-dependent/alter-column-type were
// anchored and held it; this scan was the one that was not.
func scanEnumValueRemoval(w []string) bool {
	if lintkit.HasWordPrefix(w, "DELETE", "FROM", "PG_ENUM") {
		return true
	}
	// DROP VALUE is a clause of ALTER TYPE, so it is read only there.
	return lintkit.HasWordPrefix(w, "ALTER", "TYPE") && lintkit.HasWordSeq(w, "DROP", "VALUE")
}

// scanDestructiveObjectDrop reports a DROP of an object kind every dialect
// that has it spells alike. A drop that loses state only one engine's objects
// hold -- a YDB topic's messages, say -- is that engine's owner's to
// recognize, and reaches destructive/drop-object as a [lintext.FactStatefulDrop] effect.
func scanDestructiveObjectDrop(w []string) bool {
	if len(w) < 2 || w[0] != "DROP" {
		return false
	}
	switch w[1] {
	// PROCEDURE and TRIGGER are here for the reason FUNCTION is: dropping one
	// removes behavior a caller depends on, and this is the family that decides
	// whether an apply proceeds (stokaro/ptah#2358).
	case "TYPE", "EXTENSION", "FUNCTION", "PROCEDURE", "TRIGGER", "ROLE", "POLICY", "SCHEMA":
		return true
	case "PARTITION":
		// A SQL Server partition function or scheme. A table or an index
		// built on one stops the drop, and dropping one a migration later
		// needs removes the layout its rows are spread by.
		return len(w) > 2 && (w[2] == "FUNCTION" || w[2] == "SCHEME")
	default:
		return false
	}
}

// scanStorageRemoval reports ALTER DATABASE ... REMOVE FILE and REMOVE
// FILEGROUP, which give a database's storage back: SQL Server spells a file
// and a filegroup as clauses of the database rather than as objects a DROP
// names.
func scanStorageRemoval(w []string) bool {
	return len(w) > 4 && w[0] == "ALTER" && w[1] == "DATABASE" && w[3] == "REMOVE" && (w[4] == "FILE" || w[4] == "FILEGROUP")
}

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
