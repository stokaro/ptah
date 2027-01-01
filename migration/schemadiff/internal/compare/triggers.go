package compare

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/exprkey"
	"ptah.run/internal/normalize"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
	"ptah.run/internal/triggerorder"
)

// Triggers compares trigger definitions between generated and database schemas.
func Triggers(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	TriggersWithDialect(desired, current, diff, "")
}

// TriggersWithDialect compares triggers with the dialect's own idea of which
// schema an unqualified table belongs to.
//
// The dialect matters because the two sides spell the owning table
// differently: the desired schema carries the table's schema explicitly while
// the database reports it as empty wherever the engine treats it as implicit.
// Without the fill-in, every trigger on such a table read as removed and
// re-added (stokaro/ptah#1232).
func TriggersWithDialect(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
) {
	TriggersWithSemanticsAndConditions(desired, database, diff, dialect, identifier.ForDialect(dialect), nil)
}

// TriggersWithSemanticsAndConditions compares triggers with the live
// database's resolved default schema and identifier rules, and with each
// declared WHEN condition as the server prints it, where a server was asked
// (see [config.CompareOptions.TriggerConditions]). The dialect says where a
// string in a condition or a body ends.
//
// A condition is compared unless either side says the read it came from could
// not report it, [catalog.Trigger.WhenUnread] and
// [schemamodel.Trigger.WhenUnread]. On the current side, comparing it would
// plan the declared one again on every run and still leave the server's
// unread. On the desired side, it would plan the trigger without its
// condition, and a trigger without WHEN fires on every row. The fact belongs
// to the read, not to the target's release line, so a side a document states
// has its condition compared on every line. A trigger the plan still has to
// write, because it is new or another clause differs, is refused by the
// planner rather than written without the condition.
func TriggersWithSemanticsAndConditions(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	semantics identifier.Semantics,
	conditions map[string]config.TriggerCondition,
) {
	semantics = semantics.Normalize("")

	// Paired by the candidate set rather than by a map key.
	//
	// A key is one string. It folds a case difference and it resolves a default
	// schema the semantics know, and there it stops -- it has no tier saying
	// "an unqualified name and a qualified one are the same object when only
	// one candidate accepts it", because that tier needs the whole candidate
	// set and a key does not have one.
	//
	// MySQL is where that bit: its reader reports the database name for
	// everything, a Go annotation leaves it bare, and the database name is
	// whatever the connection points at, so no static default schema can join
	// them. A trigger on `orders` and the same trigger read back as
	// `app.orders` came out as one addition and one removal, and the plan
	// dropped and recreated it on every run -- succeeding each time, and
	// leaving a window with no trigger on the table (stokaro/ptah#2436).
	//
	// Views never had it: they resolve through objectlookup, which applies the
	// three tiers. This applies the same ones.
	matched, paired := pairTriggers(desired, database, semantics)
	ordered := comparisonOf(dialect).TriggerOrder
	var heldOrder map[int]bool
	if ordered {
		desired = followingDeclared(desired, semantics)
		desired, heldOrder = followingHeld(desired, database, matched, semantics)
	}
	modifiedAt := make(map[int]int)
	created := make(map[int]bool)

	for position, declared := range desired.Triggers {
		canonical := declared
		canonical.Canonicalize()

		index := matched[position]
		if index < 0 {
			created[position] = true
			diff.TriggersAdded = append(diff.TriggersAdded, difftypes.TriggerRef{
				TriggerName: canonical.Name,
				TableName:   canonical.Table,
				Desired:     declared,
			})
			continue
		}
		diff.Matched.Triggers++
		if resolved := conditions[exprkey.Trigger(semantics, declared.Table, declared.Name)]; resolved.Resolved {
			canonical.When = resolved.Condition
		}
		triggerDiff := TriggerDefinitions(canonical, database.Triggers[index], dialect, semantics)
		if database.Triggers[index].WhenUnread || declared.WhenUnread {
			delete(triggerDiff.Changes, "when")
		}
		if ordered && canonical.Follows != "" && !heldOrder[position] && semantics.TableIdentityKey(canonical.Follows) !=
			semantics.TableIdentityKey(strings.TrimSpace(database.Triggers[index].Follows)) {
			triggerDiff.Changes["follows"] = difftypes.ChangeText(strings.TrimSpace(database.Triggers[index].Follows), canonical.Follows)
		}
		if len(triggerDiff.Changes) > 0 {
			triggerDiff.Desired = inPlace(declared, database.Triggers[index])
			modifiedAt[position] = len(diff.TriggersModified)
			diff.TriggersModified = append(diff.TriggersModified, triggerDiff)
		}
	}
	if ordered {
		recreateAfter(desired, database, matched, created, modifiedAt, diff, semantics)
	}
	cov := removalCoverage(desired, semantics)
	carryUndescribedViewTriggers(dialect, semantics, cov, database.Triggers, diff, paired)
	for index, trigger := range database.Triggers {
		if paired[index] || !cov.plansRelationPartRemoval(coverage.Trigger, trigger.Schema, trigger.Table, trigger.Name, semantics) {
			continue
		}
		removal := difftypes.TriggerRef{TriggerName: trigger.Name, TableName: trigger.QualifiedTable()}
		// The catalog reports every function a trigger runs. A declared one
		// is what the DROP must leave in place; a generated one is dropped by
		// the reference the read gave it, which names its schema and the name
		// it was created under whatever the table's spelling then was.
		owner := schemamodel.Trigger{Name: trigger.Name, Table: removal.TableName}
		switch {
		case owner.RunsDeclaredFunction(trigger.ExecuteFunction):
			removal.ExecuteFunction = trigger.ExecuteFunction
		default:
			removal.GeneratedFunction = owner.GeneratedFunctionReference(trigger.ExecuteFunction)
		}
		diff.TriggersRemoved = append(diff.TriggersRemoved, removal)
	}

	sortTriggerRefs(diff.TriggersAdded)
	sortTriggerRefs(diff.TriggersRemoved)
	sort.Slice(diff.TriggersModified, func(i, j int) bool {
		if diff.TriggersModified[i].TableName == diff.TriggersModified[j].TableName {
			return diff.TriggersModified[i].TriggerName < diff.TriggersModified[j].TriggerName
		}
		return diff.TriggersModified[i].TableName < diff.TriggersModified[j].TableName
	})
}

// followingDeclared returns desired with each trigger's Follows cleared where
// it names no declared trigger, and desired itself where none does.
//
// A plan writes FOLLOWS with the Follows, and the target refuses one that
// names a trigger it does not hold, with Error 3011 on MySQL 26.10 and Error
// 4031 on MariaDB 12.3, after the plan has dropped the trigger to create it
// again. A trigger the target holds and the schema does not declare is one
// the plan drops. A selection resolves a predecessor it leaves out to the
// nearest one it keeps before the comparison ([triggerorder.Scoped]); this
// covers a Follows that names no trigger of the desired schema at all.
func followingDeclared(desired *schemamodel.Database, semantics identifier.Semantics) *schemamodel.Database {
	declared := make(map[string]bool, len(desired.Triggers))
	for _, trigger := range desired.Triggers {
		declared[semantics.TableIdentityKey(strings.TrimSpace(trigger.Name))] = true
	}
	var scoped *schemamodel.Database
	for index, trigger := range desired.Triggers {
		follows := strings.TrimSpace(trigger.Follows)
		if follows == "" || declared[semantics.TableIdentityKey(follows)] {
			continue
		}
		if scoped == nil {
			shallow := *desired
			shallow.Triggers = slices.Clone(desired.Triggers)
			scoped = &shallow
		}
		scoped.Triggers[index].Follows = ""
	}
	if scoped == nil {
		return desired
	}
	return scoped
}

// followingHeld returns desired with the order the target runs its triggers in
// for each group that states none ([triggerorder.Held]), and the positions of
// the triggers that took it. Such a trigger follows what the target runs
// before it, or the nearest trigger before that one the schema declares, so
// its Follows is not a change: comparing it with the one the target holds
// would create it again because the plan drops a trigger between the two.
// desired is returned itself where no group takes an order.
func followingHeld(
	desired *schemamodel.Database,
	database *catalog.Database,
	matched []int,
	semantics identifier.Semantics,
) (*schemamodel.Database, map[int]bool) {
	held := make([]schemamodel.Trigger, len(database.Triggers))
	for index, trigger := range database.Triggers {
		held[index] = schemamodel.Trigger{
			Name: trigger.Name, Table: trigger.QualifiedTable(),
			Timing: trigger.Timing, Event: trigger.Event, Follows: trigger.Follows,
		}
	}
	triggers, given := triggerorder.Held(desired.Triggers, held, matched, semantics.TableIdentityKey)
	if len(given) == 0 {
		return desired, nil
	}
	shallow := *desired
	shallow.Triggers = triggers
	heldOrder := make(map[int]bool, len(given))
	for _, position := range given {
		heldOrder[position] = true
	}
	return &shallow, heldOrder
}

// recreateAfter adds to diff every declared trigger that runs after one the
// plan creates or creates again in its group, on a target that orders
// triggers ([descriptor.Comparison.TriggerOrder]). A trigger created again runs
// after every trigger of its group that is in place, so the ones after it
// are created again too, each after the one before it; see
// [triggerorder.Recreated].
func recreateAfter(
	desired *schemamodel.Database,
	database *catalog.Database,
	matched []int,
	created map[int]bool,
	modifiedAt map[int]int,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) {
	changed := func(position int) bool {
		_, modified := modifiedAt[position]
		return created[position] || modified
	}
	for _, position := range triggerorder.Recreated(desired.Triggers, semantics.TableIdentityKey, changed) {
		index := matched[position]
		if index < 0 {
			continue
		}
		declared := desired.Triggers[position]
		canonical := declared
		canonical.Canonicalize()
		diff.TriggersModified = append(diff.TriggersModified, difftypes.TriggerDiff{
			TriggerName: canonical.Name,
			TableName:   canonical.Table,
			Changes:     map[string]string{"order": "runs after " + canonical.Follows + ", which the plan creates again"},
			Desired:     inPlace(declared, database.Triggers[index]),
		})
	}
}

// exactDatabaseTrigger returns the index of a database trigger spelled exactly
// as the declaration spells it, or -1.
//
// The first of objectlookup's tiers, applied to every declaration before any of
// them reaches the later ones. A schema that spells a name the way the reader
// does is never re-interpreted, and doing that pass first is what makes the
// answer independent of the order the declarations happen to be in.
func exactDatabaseTrigger(
	triggers []catalog.Trigger,
	paired []bool,
	declared schemamodel.Trigger,
	semantics identifier.Semantics,
) int {
	for index, trigger := range triggers {
		if paired[index] {
			continue
		}
		if semantics.TableIdentityKey(trigger.Name) != semantics.TableIdentityKey(declared.Name) {
			continue
		}
		if trigger.QualifiedTable() == declared.Table {
			return index
		}
	}
	return -1
}

// matchingDatabaseTrigger returns the index of the database trigger that is the
// same object as a declared one, or -1.
//
// The trigger's own name is folded first and the table half is put through the
// tiers, which is how objectlookup.Trigger reads the same pair: a trigger is
// identified by its own name plus the table it hangs on, and it is the table
// that carries the schema.
//
// A trigger already paired is not offered again. Two declarations that both
// accept one database trigger name one object between them, and the second is
// an addition rather than a second claim on the first -- iterating the declared
// slice in order makes which is which deterministic.
func matchingDatabaseTrigger(
	triggers []catalog.Trigger,
	paired []bool,
	declared schemamodel.Trigger,
	semantics identifier.Semantics,
) int {
	wanted := semantics.TableIdentityKey(declared.Name)
	candidates := make([]catalog.Trigger, 0, len(triggers))
	indexes := make([]int, 0, len(triggers))
	for index, trigger := range triggers {
		if paired[index] || semantics.TableIdentityKey(trigger.Name) != wanted {
			continue
		}
		candidates = append(candidates, trigger)
		indexes = append(indexes, index)
	}

	match := objectlookup.Find(candidates, declared.Table, semantics,
		func(trigger catalog.Trigger) string { return trigger.QualifiedTable() })
	if match == nil {
		return -1
	}
	for position := range candidates {
		if &candidates[position] == match {
			return indexes[position]
		}
	}
	return -1
}

func sortTriggerRefs(refs []difftypes.TriggerRef) {
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].TableName == refs[j].TableName {
			return refs[i].TriggerName < refs[j].TriggerName
		}
		return refs[i].TableName < refs[j].TableName
	})
}

// TriggerDefinitions performs detailed comparison between generated and
// database trigger definitions. The dialect says where a string in the
// condition or the body ends.
func TriggerDefinitions(
	genTrigger schemamodel.Trigger,
	dbTrigger catalog.Trigger,
	dialect string,
	semantics identifier.Semantics,
) difftypes.TriggerDiff {
	genTrigger.Canonicalize()

	triggerDiff := difftypes.TriggerDiff{
		TriggerName: genTrigger.Name,
		TableName:   genTrigger.Table,
		Changes:     make(map[string]string),
	}

	if genTrigger.Timing != strings.ToUpper(dbTrigger.Timing) {
		triggerDiff.Changes["timing"] = difftypes.ChangeText(dbTrigger.Timing, genTrigger.Timing)
	}
	if !sameTriggerEvent(semantics, genTrigger.Event, dbTrigger.Event) {
		triggerDiff.Changes["event"] = difftypes.ChangeText(dbTrigger.Event, genTrigger.Event)
	}
	dbForEach := strings.ToUpper(strings.TrimSpace(dbTrigger.ForEach))
	if dbForEach == "" {
		dbForEach = "ROW"
	}
	if genTrigger.ForEach != dbForEach {
		triggerDiff.Changes["for"] = difftypes.ChangeText(dbForEach, genTrigger.ForEach)
	}
	if !sameTriggerCondition(genTrigger.When, dbTrigger.When, normalize.QuotingOf(dialect)) {
		triggerDiff.Changes["when"] = difftypes.ChangeText(describeCondition(dbTrigger.When), describeCondition(genTrigger.When))
	}
	// A transition table's name is compared exactly: the renderer quotes it,
	// so the server keeps the case it was declared in, and `OldRows` and
	// `oldrows` are two names the trigger function would have to spell apart.
	if genTrigger.OldTable != strings.TrimSpace(dbTrigger.OldTable) ||
		genTrigger.NewTable != strings.TrimSpace(dbTrigger.NewTable) {
		triggerDiff.Changes["referencing"] = difftypes.ChangeText(
			transitionNames(dbTrigger.OldTable, dbTrigger.NewTable), transitionNames(genTrigger.OldTable, genTrigger.NewTable),
		)
	}
	if !sameRowAlias(genTrigger.OldAlias, dbTrigger.OldAlias, "OLD") ||
		!sameRowAlias(genTrigger.NewAlias, dbTrigger.NewAlias, "NEW") {
		triggerDiff.Changes["aliases"] = difftypes.ChangeText(
			transitionNames(rowAlias(dbTrigger.OldAlias, "OLD"), rowAlias(dbTrigger.NewAlias, "NEW")),
			transitionNames(rowAlias(genTrigger.OldAlias, "OLD"), rowAlias(genTrigger.NewAlias, "NEW")),
		)
	}
	if genTrigger.Disabled != dbTrigger.Disabled {
		triggerDiff.Changes[difftypes.TriggerStatusChange] = difftypes.ChangeText(triggerStatuses[dbTrigger.Disabled], triggerStatuses[genTrigger.Disabled])
	}
	if !slices.Equal(genTrigger.FunctionArguments, dbTrigger.FunctionArguments) {
		triggerDiff.Changes["arguments"] = difftypes.ChangeText(
			fmt.Sprintf("%q", dbTrigger.FunctionArguments), fmt.Sprintf("%q", genTrigger.FunctionArguments),
		)
	}
	// MySQL and MariaDB run a trigger's body under the sql_mode it was created
	// with, as they run a routine's.
	if change, differs := sqlModeChange(genTrigger.SQLMode, dbTrigger.SQLMode); differs {
		triggerDiff.Changes["sql_mode"] = change
	}

	// A trigger either carries a body Ptah owns or names a function somebody
	// else wrote, and the two are compared differently: the body is a copy of
	// the function's source, so holding an external reference against it always
	// differs. Comparing them made a declaration that names an existing
	// function plan CREATE OR REPLACE TRIGGER on every run, over a database
	// that already matched it (stokaro/ptah#2210).
	//
	dbExecuteFunction := strings.TrimSpace(dbTrigger.ExecuteFunction)
	// BOTH sides, not either. A desired side carrying a body against a database
	// side naming an external function is the HCL surface's limitation rather
	// than a rebinding request -- that surface cannot name a function, so it
	// always describes the body -- and reading it as a change would plan one on
	// every run for every trigger a live database inspected through HCL.
	genExecuteFunction := strings.TrimSpace(genTrigger.ExecuteFunction)
	if genExecuteFunction != "" && dbExecuteFunction != "" {
		if !sameExecuteFunction(genExecuteFunction, dbExecuteFunction) {
			triggerDiff.Changes["function"] = difftypes.ChangeText(dbExecuteFunction, genExecuteFunction)
		}
		return triggerDiff
	}

	genBody := normalizeTriggerBody(genTrigger.Body, dialect)
	dbBody := normalizeTriggerBody(dbTrigger.Body, dialect)
	if genBody != dbBody {
		triggerDiff.Changes["body"] = difftypes.ChangeText(strings.TrimSpace(dbTrigger.Body), strings.TrimSpace(genTrigger.Body))
	}

	return triggerDiff
}

// sameRowAlias reports whether two row aliases name one row: a missing one is
// the default name, and each is compared as Oracle stores it, the only target
// that renders row aliases. A bare alias is stored in upper case and a quoted
// one as written, so `n` and `N` name one alias and `"n"` another.
func sameRowAlias(declared, observed, defaultName string) bool {
	return storedRowAlias(rowAlias(declared, defaultName)) == storedRowAlias(rowAlias(observed, defaultName))
}

// storedRowAlias is alias as Oracle stores it: a quoted name as written inside
// its quotes, and a bare one in upper case.
func storedRowAlias(alias string) string {
	if inner, quoted := strings.CutPrefix(alias, `"`); quoted {
		return strings.ReplaceAll(strings.TrimSuffix(inner, `"`), `""`, `"`)
	}
	return strings.ToUpper(alias)
}

// transitionNames spells the names a trigger gives the old and the new rows as
// one side of a change.
func transitionNames(old, latest string) string {
	return fmt.Sprintf("old=%s new=%s", old, latest)
}

// rowAlias is alias, or defaultName where alias is empty.
func rowAlias(alias, defaultName string) string {
	if alias = strings.TrimSpace(alias); alias != "" {
		return alias
	}
	return defaultName
}

// triggerStatuses names a trigger's status, keyed by whether it is disabled,
// the way Oracle's USER_TRIGGERS does.
var triggerStatuses = map[bool]string{false: "ENABLED", true: "DISABLED"}

// sameTriggerEvent reports whether two event lists name the same events. The
// members are compared in PostgreSQL's order, and each UPDATE column by its
// identity key ([triggerColumnKey]). PostgreSQL reports a column the way
// quote_ident prints it, `b` or `"Total"`, and a declaration may write `B` for
// the first.
func sameTriggerEvent(semantics identifier.Semantics, desired, database string) bool {
	column := func(name string) string {
		return triggerColumnKey(semantics, name)
	}
	return triggerdef.Canonical(desired, column) == triggerdef.Canonical(database, column)
}

// triggerColumnKey is the identity key of an UPDATE OF column. A target that
// states how it folds an unquoted name keys the column as written, quotes and
// all, since its keys tell a quoted name from a bare one: Oracle keeps a quoted
// "note" as note and a bare note as NOTE, two columns a table may hold side by
// side. Folded to lower case first, both are note, and a trigger moved from
// one to the other reads as unchanged (stokaro/ptah#7272). Every other target
// keys the column [foldTriggerColumn] folds.
func triggerColumnKey(semantics identifier.Semantics, name string) string {
	if semantics.UnquotedFold != "" {
		return semantics.ColumnIdentityKey(name)
	}
	return semantics.ColumnIdentityKey(foldTriggerColumn(name))
}

// foldTriggerColumn is an UPDATE OF column folded as PostgreSQL folds it: an
// unquoted name to lower case, and a quoted one to what is inside the quotes.
func foldTriggerColumn(name string) string {
	if unquoted, quoted := strings.CutPrefix(name, `"`); quoted {
		return strings.ReplaceAll(strings.TrimSuffix(unquoted, `"`), `""`, `"`)
	}
	return strings.ToLower(name)
}

// sameTriggerCondition reports whether two WHEN conditions are the same.
//
// The declared side arrives here in the server's own spelling where a server
// was asked, and the two are then compared as text after the folding a CHECK
// gets. Without a server the folding is all there is: it drops case, spaces
// and one pair of outer parentheses, which makes a single comparison match its
// read-back and leaves a compound condition, which the server parenthesizes
// operand by operand, reported as changed.
//
// CockroachDB cannot be asked -- the probe needs a temporary table, which it
// refuses unless an experimental setting is on -- and it prints each constant
// with a type annotation: `WHEN ((NEW).a > 0)` reads back as `(new).a >
// 0:::INT8` on v26.2.7 and v26.3.1. The annotation asserts the type the
// constant already has, so it is dropped from both sides before they are
// folded; without that, every such trigger is replaced on every plan.
func sameTriggerCondition(declared, observed string, quoting normalize.Quoting) bool {
	return sameCheckExpressions(withoutTypeAnnotations(declared), withoutTypeAnnotations(observed), quoting)
}

// withoutTypeAnnotations removes each CockroachDB type annotation, `:::` and
// the type name after it, outside string literals and quoted identifiers.
func withoutTypeAnnotations(expression string) string {
	if !strings.Contains(expression, ":::") {
		return expression
	}
	var out strings.Builder
	var quote byte
	for i := 0; i < len(expression); i++ {
		c := expression[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case strings.HasPrefix(expression[i:], ":::"):
			i += 3
			for i < len(expression) && isTypeNameByte(expression[i]) {
				i++
			}
			i--
			continue
		}
		out.WriteByte(c)
	}
	return out.String()
}

// isTypeNameByte reports whether c can appear in a type name CockroachDB
// writes after `:::`, such as INT8, DECIMAL or STRING[].
func isTypeNameByte(c byte) bool {
	return c == '_' || c == '[' || c == ']' ||
		('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9')
}

// describeCondition names an absent condition in a change description.
func describeCondition(condition string) string {
	if strings.TrimSpace(condition) == "" {
		return "(none)"
	}
	return strings.TrimSpace(condition)
}

func normalizeTriggerBody(body, dialect string) string {
	body = normalizeSQLBodyPreservingQualifiers(body, dialect)
	body = strings.TrimPrefix(body, "begin ")
	body = strings.TrimPrefix(body, "begin")
	body = strings.TrimSpace(body)
	body = strings.TrimSuffix(body, " end")
	body = strings.TrimSuffix(body, "end")
	body = strings.TrimSpace(body)
	body = strings.TrimSuffix(body, ";")
	return strings.TrimSpace(body)
}

// sameExecuteFunction reports whether two spellings name one function.
//
// The two sides qualify differently. A declaration names the function the way
// its author wrote it -- `app.touch` in a SQL file, or the qualified name an
// HCL reference resolves to -- while a read names it with its schema only when
// that schema is not the one the read resolves names in. Compared as text, a
// trigger nobody had touched was planned for replacement on every run
// (stokaro/ptah#3113).
//
// The comparison uses the more specific spelling BOTH sides carry. Two
// qualified names are compared whole, so `app.touch` and `other.touch` stay two
// functions; a bare name on either side compares against the other's bare part,
// because that side simply does not say which schema.
func sameExecuteFunction(declared, observed string) bool {
	declaredSchema, declaredName := splitExecuteFunction(declared)
	observedSchema, observedName := splitExecuteFunction(observed)
	if !strings.EqualFold(declaredName, observedName) {
		return false
	}
	if declaredSchema == "" || observedSchema == "" {
		return true
	}
	return strings.EqualFold(declaredSchema, observedSchema)
}

// inPlace is the declaration a replacement of current renders: declared, with
// the generated function the database holds when the declaration does not name
// one. A replacement then rewrites that function rather than creating another
// where a bare FunctionName resolves and leaving the one the database held
// behind: the database's may sit in another schema, or carry the name the
// table's spelling gave it when it was created. A declaration that states no
// sql_mode takes the one the database holds ([keptSQLMode]).
func inPlace(declared schemamodel.Trigger, current catalog.Trigger) schemamodel.Trigger {
	if declared.ExecuteFunction == "" && declared.FunctionReference == "" {
		declared.FunctionReference = declared.GeneratedFunctionReference(current.ExecuteFunction)
	}
	declared.SQLMode = keptSQLMode(declared.SQLMode, current.SQLMode)
	return declared
}

// splitExecuteFunction separates a function reference into its schema and
// name, reading quotes: the read writes `"Dot.Fn"` for a function whose name
// holds a dot, and that is one name, not a schema and a name.
func splitExecuteFunction(reference string) (schema, name string) {
	trimmed := strings.TrimSpace(reference)
	if ref, ok := tableref.Parse(trimmed); ok {
		return ref.Schema, ref.Name
	}
	return "", trimmed
}

// pairTriggers matches each declared trigger to the database trigger it is,
// and reports which database triggers were claimed. matched holds the index
// into database.Triggers for each declared trigger, or -1.
//
// It is the one pairing every comparison of triggers uses, the definition and
// the comment alike, so a trigger the definition comparison treats as the same
// object is the one whose comment is compared.
func pairTriggers(
	desired *schemamodel.Database,
	database *catalog.Database,
	semantics identifier.Semantics,
) (matched []int, paired []bool) {
	// Two passes, exact spellings first.
	//
	// A declaration that names the table exactly as the reader does gets that
	// trigger before one relying on a tier is offered it. Without the ordering,
	// a schema spelling the same trigger both ways would hand the database's
	// one to whichever declaration came first in the slice -- the coin toss
	// objectlookup declines to make elsewhere.
	paired = make([]bool, len(database.Triggers))
	matched = make([]int, len(desired.Triggers))
	for position := range matched {
		matched[position] = -1
	}
	for position, declared := range desired.Triggers {
		matched[position] = exactDatabaseTrigger(database.Triggers, paired, declared, semantics)
		if matched[position] >= 0 {
			paired[matched[position]] = true
		}
	}
	for position, declared := range desired.Triggers {
		if matched[position] >= 0 {
			continue
		}
		matched[position] = matchingDatabaseTrigger(database.Triggers, paired, declared, semantics)
		if matched[position] >= 0 {
			paired[matched[position]] = true
		}
	}

	return matched, paired
}
