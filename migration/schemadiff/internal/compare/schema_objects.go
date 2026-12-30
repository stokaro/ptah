package compare

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/exprkey"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/mysqlviewsecurity"
	"ptah.run/internal/normalize"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/routinebody"
	"ptah.run/internal/routineproperties"
	"ptah.run/internal/routinesetting"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/tableref"
	"ptah.run/internal/tsqlsignature"
	"ptah.run/internal/viewoptions"
)

// Functions performs PostgreSQL function comparison between generated and database schemas.
//
// This function handles the comparison of PostgreSQL custom functions, which are
// PostgreSQL-specific features used for stored procedures, triggers, and custom
// business logic. Functions are compared by name and their complete definition.
//
// # Function Comparison Logic
//
// **Generated Schema Functions**:
//   - Includes all functions defined in Go struct annotations
//   - These are functions the developer intentionally created
//
// **Database Schema Functions**:
//   - Includes all user-defined functions from the database
//   - Excludes system functions and built-in PostgreSQL functions
//   - Excludes extension-owned functions (filtered by database reader)
//
// # Extension Function Filtering
//
// Extension-owned functions are automatically excluded by the database reader to prevent
// migration issues. Extension functions cannot be dropped independently and attempting
// to do so will cause migration failures. Common extensions with functions include:
//   - btree_gin: Functions like gin_btree_consistent, gin_extract_*
//   - pg_trgm: Functions like similarity, word_similarity, gin_trgm_*
//
// # Function Modification Detection
//
// Functions are considered modified if any of the following differ:
//   - Parameters (type, names, order)
//   - Return type
//   - Function body/implementation
//   - Language (plpgsql, sql, etc.)
//   - Security context (DEFINER vs INVOKER)
//   - Volatility (STABLE, IMMUTABLE, VOLATILE)
//
// # Example Scenarios
//
// **Function addition**:
//   - Generated schema defines "get_current_tenant_id()"
//   - Database doesn't have this function
//   - Result: "get_current_tenant_id" added to diff.FunctionsAdded
//
// **Function removal**:
//   - Database has "old_helper_function()"
//   - Generated schema doesn't define this function
//   - Result: "old_helper_function" added to diff.FunctionsRemoved
//
// **Function modification**:
//   - Both have "calculate_total()" function
//   - Generated: different body or parameters
//   - Result: FunctionDiff added to diff.FunctionsModified
//
// # Parameters
//
//   - generated: Target schema parsed from Go struct annotations
//   - database: Current database schema from database introspection
//   - diff: SchemaDiff structure to populate with discovered differences
//
// # Side Effects
//
// Modifies the provided diff parameter by populating:
//   - diff.FunctionsAdded: Functions that need to be created
//   - diff.FunctionsRemoved: Functions that exist in database but not in target schema
//   - diff.FunctionsModified: Functions with definition differences
//
// # Output Consistency
//
// Results are sorted alphabetically for consistent output across multiple runs.
func Functions(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	FunctionsWithDialect(desired, current, diff, "")
}

// routineIdentityKey returns the key under which two spellings of one stored
// routine name are the same routine.
//
// Stored-routine names are case-insensitive on MySQL and MariaDB, and that is
// independent of the table-name rules [identifier.Semantics] carries: both
// engines report TableNames as ComparisonExact, and lower_case_table_names does
// not govern routines. Measured on MySQL 26.7.0, with `foo` in the catalog,
// `SELECT Foo(1)` and `SELECT FOO(1)` both resolve to it, `DROP FUNCTION IF
// EXISTS Foo` drops it, and `CREATE FUNCTION BAR` is refused with
// Error 1304 "FUNCTION BAR already exists" while `bar` is present.
//
// Keying routines by their exact spelling therefore made live `foo` and desired
// `Foo` two objects: the diff carried an addition AND a removal, the planner
// created `Foo` and then executed `DROP FUNCTION IF EXISTS foo`, which resolves
// to the very routine it had just created, and a successful apply left the
// database with no function at all. Measured on both engines: zero rows in
// information_schema.ROUTINES afterwards.
//
// Oracle folds them too, and there the consequence of not folding is worse than
// a wrong plan. Ptah writes Oracle names WITHOUT quotes, so the server folds
// every one of them to upper case: measured on 23.26.2.0.0, declaring
// `zz_case` and `ZZ_CASE` created ONE function, the second silently replacing
// the first, with USER_OBJECTS holding a single ZZ_CASE row. A comparator that
// kept the two spellings apart would then report the live routine as both added
// and removed, on every run.
func routineIdentityKey(name, dialect string) string {
	if comparisonOf(dialect).RoutineNamesFold {
		// The rule itself is mysqlroutine.IdentityKey, not a ToLower written
		// here, because the declaration validator in engine/builtin has to reach
		// the same answer: a pair this folds together is a pair that target
		// cannot host, and it must be refused rather than silently reduced to
		// one by this map.
		return mysqlroutine.IdentityKey(name)
	}
	return name
}

// qualifiedRoutineIdentityKey folds ONLY the routine component of a name that
// may carry a schema.
//
// The scope of the folding rule matters as much as the rule. Routine names are
// case-insensitive on these engines; SCHEMA names are not -- they follow
// lower_case_table_names, which is 0 on both pinned images, and the identifier
// semantics already describe them as ComparisonExact. Folding the whole string
// applied the routine rule to the database name too.
//
// That was not symmetrical, which is what made it a defect rather than merely
// a wide rule: the desired side folded `Sales.Foo` whole, while the database
// side folded only [catalog.Function.Name] and left `Schema` exact. The two
// identities then disagreed on the schema component, so an unchanged function
// was reported as BOTH added and removed and the plan tried to create a
// function that was already there.
//
// Parsing is delegated to tableref so a routine whose own name contains a dot,
// quoted as `"tenant.data"`, is not mistaken for a schema-qualified one.
// The key is built through tableref.Canonical on BOTH sides so the two spell
// an unqualified name the same way by construction; findDatabaseFunction
// re-parses it and looks the qualified form up the same way.
func qualifiedRoutineIdentityKey(name, dialect string) string {
	ref, ok := tableref.Parse(name)
	if !ok {
		return tableref.Canonical("", routineIdentityKey(name, dialect))
	}
	return tableref.Canonical(ref.Schema, routineIdentityKey(ref.Name, dialect))
}

// FunctionsWithDialect compares functions using the target's routine identity
// and type-spelling rules. See [routineIdentityKey] and
// [FunctionDefinitionsWithDialect] for what the dialect decides.
func FunctionsWithDialect(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
) {
	functionsWithDialect(desired, database, diff, dialect, nil, nil, capability.Capabilities{})
}

// functionsWithDialect is [FunctionsWithDialect] with the argument lists a
// server spelled, nil when none did, the target's routine rules, nil for a
// target with none, and the capabilities of the target the plan is written
// for.
func functionsWithDialect(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	arguments map[string]config.RoutineArguments,
	routines schemacomparison.Routines,
	caps capability.Capabilities,
) {
	// Keep the declaration order until matching. Several kinds and argument
	// lists may share one qualified name.

	// A generated function's name may be schema-qualified -- the HCL parser
	// writes `extra.f` from a `function` block's schema attribute, and so does
	// a database read -- while the reader reports the two parts separately. The
	// two sides are matched the way views are, by qualified name where the
	// generated side carries one and by bare name where it does not, so that a
	// document describing `extra.f` is not compared against `public.f` and a
	// round trip does not plan a redundant CREATE OR REPLACE (stokaro/ptah#1276).
	databaseFunctionsByName := make(map[string][]catalog.Function, len(database.Functions))
	databaseFunctionsByQualifiedName := make(map[string]catalog.Function, len(database.Functions))
	for _, fn := range database.Functions {
		// The kind is part of the key. One schema can hold a procedure and a
		// function of the same name, and folding them together would compare a
		// declared function against a stored procedure (stokaro/ptah#1722).
		key := routineIdentityKey(fn.Name, dialect)
		kinded := routineKeyWithKind(fn.Kind, key)
		databaseFunctionsByName[kinded] = append(databaseFunctionsByName[kinded], fn)
		// The schema keeps its own spelling; only the routine half is folded.
		databaseFunctionsByQualifiedName[routineKeyWithKind(fn.Kind, tableref.Canonical(fn.Schema, key))] = fn
	}

	matchedDatabaseFunctions := make(map[string]struct{}, len(database.Functions))
	for _, generatedFunction := range desired.Functions {
		functionKey := qualifiedRoutineIdentityKey(generatedFunction.Name, dialect)
		databaseFunction, exists := findDatabaseFunction(
			generatedFunction.Kind,
			functionKey,
			databaseFunctionsByName,
			databaseFunctionsByQualifiedName,
		)
		if !exists {
			// The desired spelling, never the folded key: the planner resolves
			// this name back to its declaration by exact match, and the
			// rendered DDL must carry what the operator wrote.
			diff.FunctionsAdded = append(diff.FunctionsAdded, declaredRoutine(generatedFunction))
			continue
		}
		// Keyed by kind as well: a procedure and a function can share a
		// qualified name, and a match on one would otherwise mark the other as
		// matched and silently keep it (stokaro/ptah#1722).
		matchedDatabaseFunctions[routineKeyWithKind(databaseFunction.Kind, databaseFunction.QualifiedName())] = struct{}{}
		diff.Matched.Functions++
		typeFacts := routineTypeFacts(database, databaseFunction.Schema, dialect)
		functionComparison := functionDefinitions(generatedFunction, databaseFunction, dialect, arguments, routines, caps, typeFacts)
		if len(functionComparison.Changes) > 0 {
			diff.FunctionsModified = append(diff.FunctionsModified, functionComparison)
			continue
		}
		diff.RoutinesKept = append(diff.RoutinesKept, keptRoutine(generatedFunction, generatedFunction.Name, databaseFunction))
	}

	cov := CoverageOf(desired, nil)
	for _, fn := range database.Functions {
		if chlambda.Enabled(dialect) {
			continue
		}
		if _, ok := matchedDatabaseFunctions[routineKeyWithKind(fn.Kind, fn.QualifiedName())]; ok {
			continue
		}
		if !cov.PlansRemoval(coverage.Routine, fn.Schema, fn.QualifiedName(), fn.Name) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(fn.Kind), "procedure") {
			diff.ProceduresRemoved = append(diff.ProceduresRemoved, reportedRoutine(fn))
			continue
		}
		diff.FunctionsRemoved = append(diff.FunctionsRemoved, reportedRoutine(fn))
	}

	// Ensure consistent ordering of results
	sortRoutines(diff.FunctionsAdded)
	sortRoutines(diff.FunctionsRemoved)
	sortRoutines(diff.ProceduresRemoved)
	sortRoutines(diff.RoutinesKept)
	slices.SortFunc(diff.FunctionsModified, func(a, b difftypes.FunctionDiff) int {
		return cmp.Or(cmp.Compare(a.FunctionName, b.FunctionName), routineOrder(a.Desired, b.Desired))
	})
}

// FunctionsWithSemantics compares function identities using the target
// database's default-schema and identifier rules. The names retained in the
// diff remain the original desired/current spellings so downstream planners
// can resolve the exact source objects they received.
//
// arguments is [config.CompareOptions.RoutineArguments], nil when no server
// spelled the declared argument lists. routines are the target's routine
// rules, nil for a target with none. caps are the capabilities of the target
// the plan is written for, which decide the data access a MySQL-family
// function is created with ([mysqlroutine.WrittenDataAccess]).
func FunctionsWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	semantics identifier.Semantics,
	arguments map[string]config.RoutineArguments,
	routines schemacomparison.Routines,
	caps capability.Capabilities,
) {
	semantics = semantics.Normalize("")
	if semantics.DefaultSchema == "" || chlambda.Enabled(dialect) {
		functionsWithDialect(desired, database, diff, dialect, arguments, routines, caps)
		return
	}

	groups := groupRoutines(desired, database, dialect, semantics)
	generatedFunctions, generatedNames := groups.declared, groups.declaredNames
	databaseFunctions, databaseNames := groups.recorded, groups.recordedNames

	for identity, declared := range generatedFunctions {
		recorded := databaseFunctions[identity]
		pairs, added, _ := pairRoutineOverloads(declared, recorded)
		// Each added overload carries ITS OWN declaration. Appending the shared
		// name once per unmatched overload made the planner resolve the same
		// declaration every time, so one overload was created twice and the
		// other never (stokaro/ptah#2408).
		for _, declaration := range added {
			diff.FunctionsAdded = append(diff.FunctionsAdded,
				declaredRoutineNamed(declaration, generatedNames[identity]))
		}
		diff.Matched.Functions += len(pairs)
		for _, pair := range pairs {
			typeFacts := routineTypeFacts(database, pair.recorded.Schema, dialect)
			functionComparison := functionDefinitions(pair.declared, pair.recorded, dialect, arguments, routines, caps, typeFacts)
			if len(functionComparison.Changes) > 0 {
				diff.FunctionsModified = append(diff.FunctionsModified, functionComparison)
				continue
			}
			diff.RoutinesKept = append(diff.RoutinesKept, keptRoutine(pair.declared, generatedNames[identity], pair.recorded))
		}
	}
	cov := removalCoverage(desired, semantics)
	for identity, recorded := range databaseFunctions {
		_, _, removed := pairRoutineOverloads(generatedFunctions[identity], recorded)
		for _, routine := range removed {
			if !cov.PlansRemoval(coverage.Routine, routine.Schema, routine.QualifiedName(), routine.Name) {
				continue
			}
			// The kind travels with the removal because it cannot be recovered
			// later: there is no declaration left to read it off, and the DROP
			// verb has to match the object (stokaro/ptah#1722).
			//
			// So does the signature. A name alone does not select an overload:
			// `DROP FUNCTION IF EXISTS f` is refused with
			// `function name "f" is not unique` whenever the schema holds more
			// than one, and IF EXISTS does not help because the refusal is
			// about ambiguity rather than existence (stokaro/ptah#2296).
			//
			// And so does the definition the database holds: what the routine's
			// parameters and result name is what a drop before it has to wait
			// for, and a rollback creates the routine again from it.
			removed := reportedRoutine(routine)
			removed.Name = databaseNames[identity]
			if identity.Kind() == objectidentity.KindProcedure {
				diff.ProceduresRemoved = append(diff.ProceduresRemoved, removed)
				continue
			}
			diff.FunctionsRemoved = append(diff.FunctionsRemoved, removed)
		}
	}

	sortRoutines(diff.FunctionsAdded)
	sortRoutines(diff.FunctionsRemoved)
	sortRoutines(diff.ProceduresRemoved)
	sortRoutines(diff.RoutinesKept)
	slices.SortFunc(diff.FunctionsModified, func(a, b difftypes.FunctionDiff) int {
		return cmp.Or(cmp.Compare(a.FunctionName, b.FunctionName), routineOrder(a.Desired, b.Desired))
	})
}

// canonicalizePostgresArguments maps each argument's type onto the spelling
// format_type emits, leaving the argument's NAME alone.
//
// PostgreSQL discards parenthesized type modifiers. The alias rule rewrites
// the last word of the remaining declaration. In PostgreSQL's parameter syntax an
// argument is `type`, `name type` or `mode name type`, so that word is always
// part of the type and never the name — a parameter called `float8` with type
// `integer` reads as `float8 integer` and is left untouched, which a rule that
// mapped any alias-looking token would have renamed.
//
//	float8                 -> double precision
//	a float8               -> a double precision
//	a decimal(10, 2)       -> a numeric
//	a double precision     -> a double precision
//	float8 integer         -> float8 integer
func canonicalizePostgresArguments(parameters string) string {
	if parameters == "" {
		return parameters
	}
	arguments := routineargs.Split(parameters)
	for i, argument := range arguments {
		arguments[i] = canonicalizePostgresArgument(argument)
	}
	return strings.Join(arguments, ", ")
}

// canonicalizePostgresArgument canonicalizes one argument's type, and leaves
// its default as written apart from the keyword.
//
// The default is cut off first. Read as part of the type, `b text DEFAULT
// lower('X')` would take `lower` for the type and fold the spaces out of its
// literal, and `c int4 DEFAULT 1` would leave `int4` unmapped, the last word
// being `1`. `=` and DEFAULT are one clause, which PostgreSQL prints as
// DEFAULT.
func canonicalizePostgresArgument(argument string) string {
	declaration, expression, hasDefault := routineargs.CutDefault(argument)
	canonical := canonicalizePostgresArgumentType(declaration)
	if !hasDefault {
		return canonical
	}
	return canonical + " DEFAULT " + expression
}

// canonicalizePostgresArgumentType canonicalizes the type of one argument
// that declares no default.
func canonicalizePostgresArgumentType(argument string) string {
	trimmed := routineargs.WithoutTypeModifiers(argument)
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return trimmed
	}
	last := len(fields) - 1
	fields[last] = canonicalizePostgresRoutineType(fields[last])
	return strings.Join(fields, " ")
}

// canonicalizePostgresReturns folds a return clause onto the spelling
// pg_get_function_result reports.
//
// The clause has three shapes and only the innermost part is a type name, so
// the whole string cannot go through the type canonicalizer: `SETOF int` would
// not match any alias and `TABLE(a int)` would be read as a type called
// `table`. The column list inside TABLE is the same `name type` shape the
// argument canonicalizer already folds.
//
// The fold is for comparison only. Both sides go through it, so the keywords
// settle on one case here without either side's rendered DDL changing.
func canonicalizePostgresReturns(returns string) string {
	trimmed := strings.TrimSpace(returns)
	if trimmed == "" {
		return trimmed
	}
	if rest, found := cutPrefixFold(trimmed, "setof "); found {
		return "SETOF " + canonicalizePostgresRoutineType(rest)
	}
	if rest, found := cutPrefixFold(trimmed, "table"); found {
		if list, opened := strings.CutPrefix(strings.TrimSpace(rest), "("); opened {
			if inner, closed := strings.CutSuffix(strings.TrimSpace(list), ")"); closed {
				return "TABLE(" + canonicalizePostgresArguments(inner) + ")"
			}
		}
	}
	return canonicalizePostgresRoutineType(trimmed)
}

// canonicalizePostgresRoutineType folds a result's type after removing the
// modifiers CREATE FUNCTION discards. Column and domain comparison keep those
// modifiers, because they change stored values there.
func canonicalizePostgresRoutineType(typeName string) string {
	base := routineargs.WithoutTypeModifiers(typeName)
	var suffix strings.Builder
	for strings.HasSuffix(base, "[]") {
		base = strings.TrimSpace(strings.TrimSuffix(base, "[]"))
		suffix.WriteString("[]")
	}
	if canonical, ok := pgtypename.FormatName(base); ok {
		base = canonical
	}
	return base + suffix.String()
}

// impliedPostgresReturns answers a declared function's return clause, filling
// in the type PostgreSQL derives from OUT arguments when the declaration leaves
// RETURNS out. The server records that type, and pg_get_function_result prints
// it. Left empty, the declared clause differs from the catalog's, and every
// plan drops the function and creates it again (stokaro/ptah#3690).
//
// A procedure has no result, and one with OUT arguments reports none, so it is
// left as declared.
func impliedPostgresReturns(function schemamodel.Function) string {
	if function.IsProcedure() || strings.TrimSpace(function.Returns) != "" {
		return function.Returns
	}
	return routineargs.ImpliedResult(function.Parameters)
}

// cutPrefixFold is strings.CutPrefix with the prefix matched case-insensitively,
// because a declaration may write the keyword in either case while the catalog
// prints it upper.
func cutPrefixFold(value, prefix string) (string, bool) {
	if len(value) < len(prefix) || !strings.EqualFold(value[:len(prefix)], prefix) {
		return value, false
	}
	return value[len(prefix):], true
}

// foldArgumentMode reduces each argument's mode to a single spelling.
//
// IN is removed outright: it is the default the grammar supplies when no mode
// is written, so dropping it compares two spellings of one argument. OUT, INOUT
// and VARIADIC change what the argument is and are kept (stokaro/ptah#1722) --
// but kept in ONE case, because the two sides of this comparison do not agree
// on it and never did.
//
// The generated side has been through [schemamodel.Function.Canonicalize], which
// lower-cases the whole parameter list. The database side is whatever the
// catalog printed, and the catalogs print upper case. Measured on PostgreSQL 17
// and MySQL 9.7.2:
//
//	pg_get_function_arguments  a integer, OUT b integer
//	                           IN a integer, INOUT c integer
//	information_schema         OUT b int, INOUT c int
//
// Comparing those verbatim reported "parameters" as a difference between a
// database and its OWN description, so `ptah schema apply` planned to replace a
// routine with an identical one on every run -- for a procedure, and equally
// for the plain function with an OUT argument that has nothing to do with
// procedures (stokaro/ptah#2209).
//
// The fold stays in the comparison. Rendering the folded form instead would
// write Ptah's normalization into the operator's own DDL.
func foldArgumentMode(parameters string) string {
	if parameters == "" {
		return parameters
	}
	arguments := routineargs.Split(parameters)
	for i, argument := range arguments {
		trimmed := strings.TrimSpace(argument)
		// Cut on the first space: a mode is one leading word, and an argument
		// with no mode at all leaves its first word unmatched below.
		first, rest, _ := strings.Cut(trimmed, " ")
		switch strings.ToLower(first) {
		case "in":
			trimmed = strings.TrimSpace(rest)
		case "out", "inout", "variadic":
			trimmed = strings.ToLower(first) + " " + strings.TrimSpace(rest)
		}
		arguments[i] = trimmed
	}
	return strings.Join(arguments, ", ")
}

// routineKeyWithKind prefixes a routine key with its kind, so a procedure and a
// function of the same name are two entries rather than one.
func routineKeyWithKind(kind, key string) string {
	if strings.EqualFold(strings.TrimSpace(kind), "procedure") {
		return "procedure\x00" + key
	}
	return "function\x00" + key
}

// routineIdentityKind separates a procedure from a function of the same name.
//
// Both engines that model procedures let one schema hold both -- MySQL keys
// information_schema.PARAMETERS by SPECIFIC_NAME for exactly that reason -- so
// folding them onto one identity would pair a declared function against a
// stored procedure and report the difference between two different objects as a
// change to one (stokaro/ptah#1722).
func routineIdentityKind(kind string) objectidentity.Kind {
	if strings.EqualFold(strings.TrimSpace(kind), "procedure") {
		return objectidentity.KindProcedure
	}
	return objectidentity.KindFunction
}

// findDatabaseFunction resolves one generated function name against the read.
//
// A qualified name is matched only against the same (schema, name); a bare one
// is matched against a uniquely named function, and against nothing when two
// schemas hold that name -- guessing there is what would attribute a function to
// a schema it does not belong to. It is the shape
// [findDatabaseViewForGeneratedView] uses, and deliberately so: both answer the
// same question about an object whose generated name may or may not carry its
// schema.
func findDatabaseFunction(
	kind, name string,
	byName map[string][]catalog.Function,
	byQualifiedName map[string]catalog.Function,
) (catalog.Function, bool) {
	ref, ok := tableref.Parse(name)
	if !ok {
		return catalog.Function{}, false
	}
	// The kind joins the key after parsing, never before: a kind-prefixed name
	// is not a name tableref can read (stokaro/ptah#1722).
	if ref.Qualified {
		fn, ok := byQualifiedName[routineKeyWithKind(kind, tableref.Canonical(ref.Schema, ref.Name))]
		return fn, ok
	}
	candidates := byName[routineKeyWithKind(kind, ref.Name)]
	if len(candidates) != 1 {
		return catalog.Function{}, false
	}
	return candidates[0], true
}

// FunctionDefinitions performs detailed comparison between generated and database function definitions.
//
// This function compares all aspects of a PostgreSQL function definition to determine
// if the function needs to be recreated due to changes in its definition. PostgreSQL
// functions typically require dropping and recreating when modified.
//
// # Function Properties Compared
//
// The function compares the following properties:
//   - **Parameters**: Function parameter list and types
//   - **Returns**: Return type specification
//   - **Language**: Function language (plpgsql, sql, etc.)
//   - **Security**: Security context (DEFINER vs INVOKER)
//   - **Volatility**: Function volatility (STABLE, IMMUTABLE, VOLATILE)
//   - **Body**: Function implementation code
//
// # Example Scenarios
//
// **Parameter change**:
//   - Generated: "get_user_count(tenant_id TEXT)"
//   - Database: "get_user_count()"
//   - Result: Changes["parameters"] = "() -> (tenant_id TEXT)"
//
// **Body modification**:
//   - Generated: "SELECT COUNT(*) FROM users WHERE tenant_id = $1"
//   - Database: "SELECT COUNT(*) FROM users"
//   - Result: Changes["body"] = "old_body -> new_body"
//
// **Volatility change**:
//   - Generated: STABLE
//   - Database: VOLATILE
//   - Result: Changes["volatility"] = "VOLATILE -> STABLE"
//
// # Parameters
//
//   - genFunction: Generated function definition from Go struct annotations
//   - dbFunction: Current database function from introspection
//
// # Return Value
//
// Returns a FunctionDiff containing:
//   - FunctionName: Name of the function being compared
//   - Changes: Map of property changes in "old -> new" format
//
// # Migration Implications
//
// Function changes typically require:
//  1. DROP FUNCTION (with CASCADE if dependencies exist)
//  2. CREATE OR REPLACE FUNCTION with new definition
func FunctionDefinitions(genFunction schemamodel.Function, dbFunction catalog.Function) difftypes.FunctionDiff {
	return FunctionDefinitionsWithDialect(genFunction, dbFunction, "")
}

// FunctionDefinitionsWithDialect compares two function definitions using the
// target's own routine spelling rules.
//
// The dialect is needed because a routine type has two spellings and only the
// target knows they are one type. On the MySQL family the operator writes
// `returns="INTEGER"`, [schemamodel.Function.Canonicalize] lowercases it to
// `integer`, and information_schema answers `int` -- both engines resolve the
// synonym themselves before recording it. Comparing those exactly reported
// `returns: int -> integer` on a function that already matched, and the planner
// answered with another destructive drop and create, on every inspection.
// Measured on MySQL 26.7.0 and MariaDB 12.3.2, the same declaration also
// produced `parameters: a int -> a integer`.
//
// The normalization runs on BOTH sides through the one function the reader also
// uses, [mysqlroutine.NormalizeType]. Normalizing only the catalog was the
// original defect: it made the two engines agree with each other while leaving
// the desired side speaking a third spelling.
func FunctionDefinitionsWithDialect(
	genFunction schemamodel.Function,
	dbFunction catalog.Function,
	dialect string,
) difftypes.FunctionDiff {
	return functionDefinitions(genFunction, dbFunction, dialect, nil, nil, capability.Capabilities{}, mysqlroutine.TypeFacts{})
}

func routineTypeFacts(database *catalog.Database, schema, dialect string) mysqlroutine.TypeFacts {
	if comparisonOf(dialect).RoutineTypeAliases != "mysqlroutine" {
		return mysqlroutine.TypeFacts{}
	}
	facts := mysqlroutine.TypeFacts{
		DefaultCollations: database.CharsetDefaultCollations,
		CharsetAliases:    database.CharsetAliases,
	}
	if schema == "" || schema == database.CurrentDatabase {
		facts.Database = mysqlroutine.Collation{Charset: database.CurrentCharset, Collation: database.CurrentCollate}
		return facts
	}
	for _, current := range database.Schemas {
		if current.Name == schema {
			facts.Database = mysqlroutine.Collation{Charset: current.Charset, Collation: current.Collate}
			break
		}
	}
	return facts
}

// comparableRoutineParameters accounts for an omitted IN mode. PostgreSQL
// prints it before a procedure argument but omits it for a function. PL/SQL
// places the mode after the name and allows both DEFAULT and :=.
func comparableRoutineParameters(declared, held, dialect string) (normalizedDeclared, normalizedHeld string) {
	if !comparisonOf(dialect).ArgumentModeAfterName {
		return foldArgumentMode(declared), foldArgumentMode(held)
	}
	if oracleroutine.SameParameters(declared, held) {
		return held, held
	}
	return declared, held
}

// functionDefinitions is [FunctionDefinitionsWithDialect] with the argument
// lists a server spelled, nil when none did, the target's routine rules, nil
// for a target with none, and the capabilities of the target the plan is
// written for.
func functionDefinitions(
	genFunction schemamodel.Function,
	dbFunction catalog.Function,
	dialect string,
	arguments map[string]config.RoutineArguments,
	routines schemacomparison.Routines,
	caps capability.Capabilities,
	typeFacts mysqlroutine.TypeFacts,
) difftypes.FunctionDiff {
	// The key is the declaration as the caller holds it, before the folding
	// below, because that is the text the resolver was given.
	spelled := arguments[exprkey.RoutineArguments(genFunction)]
	functionDiff := difftypes.FunctionDiff{
		FunctionName: genFunction.Name,
		Changes:      make(map[string]string),
		// Captured BEFORE the folding below. The planner renders CREATE OR
		// REPLACE from this, and the folding exists to make two spellings
		// compare equal, not to decide what gets written (stokaro/ptah#2315).
		Desired: withHeldRoutineState(genFunction, dbFunction),
		// Also captured before the folding, for the same reason: a planner that
		// has to drop this routine addresses it by what the catalog holds, not
		// by the spelling the comparison converges on (stokaro/ptah#3288).
		CurrentSignature: dbFunction.DropIdentity(),
		// The routine this declaration is paired with, as the read names it.
		// A declaration that leaves the schema out is paired with a routine
		// the read names in its schema, so the declaration's name finds
		// nothing in the read, and without this the rollback of a body
		// change restores nothing.
		CurrentName: dbFunction.QualifiedName(),
	}

	// Defense-in-depth: canonicalize a local copy. The annotation parser at
	// core/goschema/parser.go already calls Canonicalize, but test code (this
	// package, integration tests) constructs schemamodel.Function directly with
	// non-canonical case, and a future programmatic API consumer might too.
	// The DB-side read path already returns canonical case by construction,
	// so we only normalize the gen side.
	if chlambda.Enabled(dialect) && strings.Contains(genFunction.Body, "->") {
		if !chlambda.Same(genFunction.Name, genFunction.Body, dbFunction.Body) {
			functionDiff.Changes["body"] = fmt.Sprintf("%s -> %s", dbFunction.Body, genFunction.Body)
		}
		return functionDiff
	}
	genFunction.Canonicalize()
	withTargetDefaults(&genFunction, &dbFunction, routines)

	// The server's spelling of the declared arguments and result, where one
	// answered, replaces the declaration, and after Canonicalize: the server
	// prints NULL, ARRAY and DEFAULT upper case, as the catalog does, and the
	// fold must not reach them (stokaro/ptah#3673). The result is spelled for
	// its schema: the catalog prints one only where the search path does not
	// reach the type, so `SETOF public.items` and `SETOF items` are one result
	// or two depending on the session (stokaro/ptah#4038).
	if spelled.Resolved {
		genFunction.Parameters = spelled.Arguments
		genFunction.Returns = spelled.Result
	}

	// After Canonicalize, not before: it lowercases Returns and Parameters, and
	// the synonym table this resolves is keyed on the lowercase spelling.
	if comparisonOf(dialect).RoutineTypeAliases == "mysqlroutine" {
		genFunction.Returns = mysqlroutine.NormalizeTypeWithFacts(genFunction.Returns, typeFacts)
		genFunction.Parameters = mysqlroutine.NormalizeParameterListWithFacts(genFunction.Parameters, typeFacts)
		dbFunction.Returns = mysqlroutine.NormalizeTypeWithFacts(dbFunction.Returns, typeFacts)
		dbFunction.Parameters = mysqlroutine.NormalizeParameterListWithFacts(dbFunction.Parameters, typeFacts)
	}

	genFunction.Parameters, dbFunction.Parameters = comparableRoutineParameters(
		genFunction.Parameters, dbFunction.Parameters, dialect,
	)

	// A PostgreSQL type has aliases, and the two sides do not use the same
	// ones: `float8` is what a server accepts and `double precision` is what
	// it reports back. Compared as text, such a declaration plans
	// CREATE OR REPLACE on every run, applies it, changes nothing -- the
	// function is already what the statement says -- and plans it again. The
	// range subtype and the domain base type already go through this
	// canonicalization; parameters did not (stokaro/ptah#2273).
	if comparisonOf(dialect).RoutineTypeAliases == "pg-aliases" {
		genFunction.Parameters = canonicalizePostgresArguments(genFunction.Parameters)
		dbFunction.Parameters = canonicalizePostgresArguments(dbFunction.Parameters)
	}

	// A T-SQL signature is compared as a whole rather than folded: a type written
	// without its schema equals the held one whatever its schema is, which no
	// fold of one side alone can say.
	if comparisonOf(dialect).RoutineTypeAliases == "tsqlsignature" {
		if tsqlsignature.SameParameters(genFunction.Parameters, dbFunction.Parameters) {
			genFunction.Parameters = dbFunction.Parameters
		}
		if tsqlsignature.SameResult(genFunction.Returns, dbFunction.Returns) {
			genFunction.Returns = dbFunction.Returns
		}
	}

	// Compare parameters
	if genFunction.Parameters != dbFunction.Parameters {
		functionDiff.Changes["parameters"] = fmt.Sprintf("%s -> %s", dbFunction.Parameters, genFunction.Parameters)
	}

	// The same aliases, one field over. A return type is written by the same
	// declaration and read back from the same catalog as the arguments above,
	// so `RETURNS int` against a catalog reporting `integer` planned a
	// CREATE OR REPLACE on every run, applied it, changed nothing, and planned
	// it again (stokaro/ptah#3155).
	if comparisonOf(dialect).RoutineTypeAliases == "pg-aliases" {
		genFunction.Returns = canonicalizePostgresReturns(impliedPostgresReturns(genFunction))
		dbFunction.Returns = canonicalizePostgresReturns(dbFunction.Returns)
	}

	// Compare return type
	if genFunction.Returns != dbFunction.Returns {
		functionDiff.Changes["returns"] = fmt.Sprintf("%s -> %s", dbFunction.Returns, genFunction.Returns)
	}

	// Compare language
	if genFunction.Language != dbFunction.Language {
		functionDiff.Changes["language"] = fmt.Sprintf("%s -> %s", dbFunction.Language, genFunction.Language)
	}

	// Where the comment is a characteristic of the CREATE statement, the
	// routine is created again to change it, so a comment that differs is a
	// change of the definition. Without it a declared comment is never
	// written, and a routine created again for another change loses the one
	// the server holds.
	if comparisonOf(dialect).RoutineCommentCharacteristic &&
		strings.TrimSpace(genFunction.Comment) != strings.TrimSpace(dbFunction.Comment) {
		functionDiff.Changes["comment"] = fmt.Sprintf("%s -> %s",
			strings.TrimSpace(dbFunction.Comment), strings.TrimSpace(genFunction.Comment))
	}

	// Compare security context (DEFINER vs INVOKER)
	if genFunction.Security != dbFunction.Security {
		functionDiff.Changes["security"] = fmt.Sprintf("%s -> %s", dbFunction.Security, genFunction.Security)
	}

	compareRoutineProperties(functionDiff.Changes, genFunction, dbFunction, dialect, caps)

	// Compare function body (normalize whitespace for comparison). The body the
	// server stored for the declaration, where it was asked, is a second chance
	// to match and never a reason to differ, as a view's is: a server that
	// rewrites a body when it stores it never holds the declared text, and
	// compared as text alone the routine is replaced on every plan
	// (stokaro/ptah#4058).
	genBody := strings.TrimSpace(genFunction.Body)
	dbBody := strings.TrimSpace(dbFunction.Body)
	storedForm := spelled.BodyResolved && strings.TrimSpace(spelled.Body) == dbBody
	if genBody != dbBody && !storedForm {
		functionDiff.Changes["body"] = fmt.Sprintf("%s -> %s", dbBody, genBody)
	}

	return functionDiff
}

// Compare only attributes the renderer can preserve. Unsupported
// declarations belong in the render report and cannot converge by a DROP.
func compareRoutineProperties(changes map[string]string, genFunction schemamodel.Function, dbFunction catalog.Function, dialect string, caps capability.Capabilities) {
	properties := routineproperties.For(dialect, genFunction.IsProcedure())
	if properties.Volatility && genFunction.Volatility != dbFunction.Volatility {
		changes["volatility"] = fmt.Sprintf("%s -> %s", dbFunction.Volatility, genFunction.Volatility)
	}

	if properties.DataAccess {
		compareMySQLRoutineState(changes, genFunction, dbFunction, caps)
	}

	if !properties.Settings {
		return
	}
	// A server can return a bare value for a quoted work_mem or quote
	// individual entries in a declared search_path.
	genSettings := routinesetting.ComparableAll(genFunction.Settings)
	dbSettings := routinesetting.ComparableAll(dbFunction.Settings)
	if !slices.Equal(genSettings, dbSettings) {
		changes["settings"] = fmt.Sprintf("%s -> %s",
			strings.Join(dbSettings, ", "), strings.Join(genSettings, ", "))
	}
}

// ViewDefinitions performs detailed comparison between generated and database view definitions.
func ViewDefinitions(genView schemamodel.View, dbView catalog.View) difftypes.ViewDiff {
	return ViewDefinitionsWithDialect(genView, dbView, "")
}

// ViewDefinitionsWithDialect performs detailed comparison between generated and
// database view definitions with dialect-aware catalog readback normalization.
func ViewDefinitionsWithDialect(genView schemamodel.View, dbView catalog.View, dialect string) difftypes.ViewDiff {
	return viewDefinitions(genView, dbView, dialect, declaredBodies{})
}

// viewDefinitions is [ViewDefinitionsWithDialect] with the desired relations'
// columns, which is what lets a declared `*` match the column list a server
// stores in its place.
func viewDefinitions(genView schemamodel.View, dbView catalog.View, dialect string, bodies declaredBodies) difftypes.ViewDiff {
	viewDiff := difftypes.ViewDiff{
		ViewName: genView.Name,
		Changes:  make(map[string]string),
		// The declaration this change leaves behind. The reversal replaces it
		// with the database's own view, because a rollback restores that one
		// (stokaro/ptah#2315).
		Desired: genView,
		// The database body is what the view has before this diff is applied.
		// The planner needs it to decide whether CREATE OR REPLACE VIEW is legal
		// for the change, which is not derivable from the target body alone.
		PreviousBody: strings.TrimSpace(dbView.Body),
		// The options in force until this change runs, which an option change
		// made in place resets where the declaration leaves them out.
		PreviousOptions: slices.Clone(dbView.Options),
	}

	genView, dbView = withCheckOptionsApart(genView, dbView, dialect)
	if !declaredBodyEqual(genView.Body, dbView.Body, dialect, dbView.Schema, bodies) {
		viewDiff.Changes["body"] = fmt.Sprintf("%s -> %s", strings.TrimSpace(dbView.Body), strings.TrimSpace(genView.Body))
	}

	// The declaration states every option the view holds, so an option the
	// database holds and the declaration leaves out is a change, as a body or
	// a check option it leaves out is. Two spellings of one value are the same
	// option: the server stores `security_invoker = on` as written.
	if !viewoptions.Equal(genView.Options, dbView.Options) {
		viewDiff.Changes[difftypes.OptionsChange] = fmt.Sprintf("%s -> %s",
			viewoptions.Describe(dbView.Options), viewoptions.Describe(genView.Options))
	}

	// The same words decide whether a view asks for WITH CHECK OPTION, and at
	// which level, here and in the conversion, and a copy that answers
	// differently is what sqlutil.CheckOptionRequestsCheck and
	// sqlutil.CheckOptionIsLocal exist to prevent. The level is compared too:
	// a LOCAL view checks rows against its own condition alone, so reading it
	// as the declared CASCADED one hides a check the database does not make.
	held := checkOptionLevel(sqlutil.CheckOptionRequestsCheck(dbView.CheckOption), sqlutil.CheckOptionIsLocal(dbView.CheckOption))
	if declared := checkOptionLevel(genView.WithCheck, genView.LocalCheck); declared != held {
		viewDiff.Changes["with_check"] = held + " -> " + declared
	}
	if comparisonOf(dialect).ViewSQLSecurity {
		// A declaration that names no mode states the server default, DEFINER,
		// as a statement without the clause selects it, so a view held as
		// INVOKER reports a change, and `schema drift` reports it too. The
		// planner refuses to make that change from a declaration that names no
		// mode, and reads the held mode here for it.
		viewDiff.PreviousSecurity = strings.ToUpper(strings.TrimSpace(dbView.Security))
		// The account a DEFINER view runs as. A replacement makes the account
		// that applies it the definer, so the planner refuses to replace a view
		// another account defined, and reads the held definer here for it.
		viewDiff.PreviousDefiner = dbView.Definer
		declared := mysqlviewsecurity.Effective(genView.Security)
		held := mysqlviewsecurity.Effective(dbView.Security)
		if declared != held {
			viewDiff.Changes["security"] = held + " -> " + declared
		}
	} else if genView.Security != "" {
		viewDiff.Changes["security"] = "(unsupported) -> " + genView.Security
	}

	// The view's own WITH clause. A view that gains or loses SCHEMABINDING is a
	// different view -- it is what binds it to the tables it names, and an
	// indexed view requires it -- so a change here has to be planned rather
	// than tolerated (stokaro/ptah#2125).
	if !sameViewAttributes(genView.Attributes, dbView.Attributes) {
		viewDiff.Changes["attributes"] = fmt.Sprintf("%s -> %s",
			renderViewAttributes(dbView.Attributes), renderViewAttributes(genView.Attributes))
	}

	return viewDiff
}

// checkOptionLevel names a view's check option the way a catalog reports it:
// NONE, CASCADED or LOCAL. LOCAL needs a check option to narrow.
func checkOptionLevel(withCheck, local bool) string {
	switch {
	case withCheck && local:
		return "LOCAL"
	case withCheck:
		return "CASCADED"
	default:
		return "NONE"
	}
}

// sameViewAttributes compares two WITH clauses as SETS.
//
// `WITH SCHEMABINDING, VIEW_METADATA` and `WITH VIEW_METADATA, SCHEMABINDING`
// are one view, and the server does not promise the order it reports. Comparing
// the lists as written would plan a change for a document that says the same
// thing in the other order, on every run.
//
// Case is folded for the same reason: the catalog echoes the text the author
// wrote, so a lowercase declaration and an uppercase readback are the same
// clause.
func sameViewAttributes(declared, actual []string) bool {
	return slices.Equal(normalizedViewAttributes(declared), normalizedViewAttributes(actual))
}

// normalizedViewAttributes upper-cases, trims, drops empties and sorts.
func normalizedViewAttributes(attributes []string) []string {
	normalized := make([]string, 0, len(attributes))
	for _, attribute := range attributes {
		if trimmed := strings.ToUpper(strings.TrimSpace(attribute)); trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	slices.Sort(normalized)
	return normalized
}

// renderViewAttributes spells a clause for a change message, with a word for
// the empty case so a failure reads as a sentence rather than as an arrow with
// nothing on one side.
func renderViewAttributes(attributes []string) string {
	normalized := normalizedViewAttributes(attributes)
	if len(normalized) == 0 {
		return "(none)"
	}
	return strings.Join(normalized, ", ")
}

// MaterializedViewDefinitions performs detailed comparison between generated
// and database materialized view definitions.
func MaterializedViewDefinitions(genView schemamodel.MaterializedView, dbView catalog.MaterializedView) difftypes.MaterializedViewDiff {
	return MaterializedViewDefinitionsWithDialect(genView, dbView, "")
}

// MaterializedViewDefinitionsWithDialect performs detailed comparison between
// generated and database materialized view definitions with dialect-aware
// catalog readback normalization.
//
// The body normalization is the same one ordinary views get, and it is the same
// one for the same reason: a server records the definition it resolved, not the
// text the author wrote. Measured on PostgreSQL 18.4, `pg_get_viewdef` reports a
// body authored as `FROM users` as `FROM analytics.users` for a materialized
// view exactly as it does for a plain one; measured on ClickHouse 26.7.3.19,
// `system.tables.as_select` reports the same body as `FROM mvqual.users`. Both
// spellings mean the object the declaration named, so the schema the catalog
// added is stripped before the two are compared. Without it a no-op comparison
// reported a body change and the planner answered with a drop and a create,
// which on ClickHouse destroys the accumulated rows of a view nobody changed.
//
// RefreshStrategy is not catalog state. The error-returning comparison entry
// point validates the desired strategy before calling this comparator. Settings
// an engine attaches to a view, such as a ClickHouse refresh schedule, are its
// owner's facets and are compared by that owner, not here.
func MaterializedViewDefinitionsWithDialect(
	genView schemamodel.MaterializedView,
	dbView catalog.MaterializedView,
	dialect string,
) difftypes.MaterializedViewDiff {
	return materializedViewDefinitions(genView, dbView, dialect, declaredBodies{})
}

// materializedViewDefinitions is [MaterializedViewDefinitionsWithDialect] with
// the desired relations' columns; see viewDefinitions. The bodies are compared
// as queries, without a WITH [NO] DATA clause; see [MaterializedViewQuery].
func materializedViewDefinitions(
	genView schemamodel.MaterializedView,
	dbView catalog.MaterializedView,
	dialect string,
	bodies declaredBodies,
) difftypes.MaterializedViewDiff {
	viewDiff := difftypes.MaterializedViewDiff{
		ViewName: genView.Name,
		Changes:  make(map[string]string),
		Desired:  genView,
		// What the view reads until the plan drops it, which orders that drop.
		PreviousBody:    strings.TrimSpace(dbView.Body),
		PreviousOptions: slices.Clone(dbView.Options),
	}

	declared, stored := MaterializedViewQuery(genView.Body, dialect), MaterializedViewQuery(dbView.Body, dialect)
	if !declaredBodyEqual(declared, stored, dialect, dbView.Schema, bodies) {
		viewDiff.Changes["body"] = fmt.Sprintf("%s -> %s", strings.TrimSpace(dbView.Body), strings.TrimSpace(genView.Body))
	}

	// Storage parameters are compared as a view's options are; see
	// viewDefinitions. A change to them alone keeps the view and its rows.
	if !viewoptions.Equal(genView.Options, dbView.Options) {
		viewDiff.Changes[difftypes.OptionsChange] = fmt.Sprintf("%s -> %s",
			viewoptions.Describe(dbView.Options), viewoptions.Describe(genView.Options))
	}

	return viewDiff
}

// normalizedBodiesEqual reports whether a declared view or materialized view
// body and the one a catalog read back mean the same thing. Both are bodies
// [normalizeSQLBody] has read, so a caller that asks several questions of
// one body reads it once.
//
// The first comparison is the strict one. The second removes the qualifiers a
// server adds on its own: the object's own schema in front of a relation, and
// the table prefix MySQL puts in front of every column. It is refused outright
// when the declaration itself qualifies a relation, because then the qualifier
// is part of what was declared and a readback spelling it differently is a real
// difference.
//
// "The declaration qualifies a relation" is asked of relation positions only.
// A column prefix -- `u.id` for an alias, `users.id` for a table -- is not a
// schema; read as one, an unchanged declaration reports drift.
func normalizedBodiesEqual(desired, held, dialect, databaseSchema string) bool {
	canonical, joined := canonicalizeNormalizedSQLBodyReading(desired, dialect)
	if sameNormalizedBodies(canonical, canonicalizeNormalizedSQLBody(held, dialect), dialect) {
		return true
	}

	quoting := normalize.QuotingOf(dialect)
	if bodyQualifiesRelation(desired, quoting) {
		return false
	}
	// The qualifiers the declaration wrote are kept on both sides, and so are
	// those of the columns a folded USING list joins. The fold writes such a
	// column with the relation the server reads it from, `SELECT id FROM t
	// LEFT JOIN u USING (id)` as select t.id ... on t.id = u.id, and the
	// relation is the query: a readback of select u.id over the same join
	// returns NULL where u has no row.
	kept := keptQualifiers{authored: singlePartQualifierNames(desired, quoting), joined: joined}
	return sameNormalizedBodies(
		orderByGivenNames(canonicalizeNormalizedSQLBody(stripSinglePartQualifiers(canonical, kept, dialect), dialect), dialect),
		orderByGivenNames(canonicalizeNormalizedSQLBody(stripSQLQualifiers(held, databaseSchema, kept, dialect), dialect), dialect),
		dialect)
}

// declaredBodies is what a view-like comparison knows about a declared body
// beyond its text: the columns the desired relations declare, which a `*`
// stands for, the server's spelling of each body, keyed by [exprkey.ViewBody]
// and nil when no server was asked, the session that applies the plan, and
// the target's view rules, nil where it registers none.
type declaredBodies struct {
	columns relationColumns
	spelled map[string]config.ViewBody
	session ViewSession
	rules   schemacomparison.Views
}

// declaredBodyEqual is [normalizedBodiesEqual], and failing that the same
// question with each `*` of a single-relation declaration replaced by the
// relation's declared columns; see expandSelectStar. The text as written is
// asked first, so a server that keeps the star, as SQL Server does, never
// reaches the expansion. Next both bodies are asked with each column written
// without a relation qualified by the declared relation that holds it, where
// the server stores every column qualified; see [qualifyViewColumns].
//
// The server's spelling of the declaration is asked last, and only ever to
// match: a body the text comparison finds equal stays equal whatever the
// server says. It is what matches a body the server rewrites beyond any fold,
// such as a function in FROM, which PostgreSQL prints with the function's
// whole result as a column alias list (stokaro/ptah#4057).
//
// A target that registers view rules is answered by them alone
// ([schemacomparison.Views.QueryEqual]): the folds here are the shared reading
// the rules replace. A target whose answers leave a pair undecided
// ([AnsweredViewQueries]) has that pair read by the folds.
//
// Where the server stores a body with the view's own database qualified, the
// folds read both bodies with that qualifier taken off ([localViewBody]). A
// read of one database has already taken it off the held body; a read of a
// whole server keeps it, and so does a declaration `schema inspect` of a whole
// server writes. Taken off one side only, a body that names the view's
// database reads as another query than the same body without it, and the plan
// replaces a view nobody changed.
func declaredBodyEqual(generatedBody, databaseBody, dialect, databaseSchema string, bodies declaredBodies) bool {
	if answered, ok := bodies.rules.(answeredViews); ok {
		if equal, decided := answered.decide(generatedBody, databaseBody); decided {
			return equal
		}
	} else if bodies.rules != nil {
		return bodies.rules.QueryEqual(generatedBody, databaseBody)
	}
	cast := castSessionOf(dialect, bodies.session)
	generated := withoutComments(generatedBody, dialect)
	databaseBody = withoutServerNames(withoutComments(databaseBody, dialect), generated, dialect)
	local := normalizeSQLBody(localViewBody(generated, dialect, databaseSchema), dialect, cast)
	held := normalizeSQLBody(localViewBody(databaseBody, dialect, databaseSchema), dialect, cast)
	if normalizedBodiesEqual(local, held, dialect, databaseSchema) {
		return true
	}
	expanded, ok := expandSelectStar(local, bodies.columns)
	if ok && normalizedBodiesEqual(normalizeSQLBody(expanded, dialect, cast), held, dialect, databaseSchema) {
		return true
	}
	// Qualifying writes a lower-case name and a dot before a name, which
	// leaves a normalized body normalized.
	if normalizedBodiesEqual(qualifyViewColumns(local, dialect, bodies.columns), qualifyViewColumns(held, dialect, bodies.columns),
		dialect, databaseSchema) {
		return true
	}
	spelled := bodies.spelled[exprkey.ViewBody(generatedBody)]
	return spelled.Resolved && normalizedBodiesEqual(normalizeSQLBody(spelled.Body, dialect, cast), held, dialect, databaseSchema)
}

// localViewBody is body with the qualifier of database taken off, where
// dialect's server stores a view body with the view's own database qualified:
// the recognition the MySQL and MariaDB reader applies to the body it reads
// ([sqlqualifier.ViewBody]), so the reader and the comparison cannot disagree
// about which name is the database and which is an alias. A body naming
// another database keeps that name. Any other dialect, and a comparison that
// knows no database, gets body unchanged.
func localViewBody(body, dialect, database string) string {
	if database == "" || !storedViewBodyNamesDatabase(dialect) {
		return body
	}
	return sqlqualifier.ViewBody(body, dialect, database, "")
}

// normalizeSQLBodyPreservingQualifiers reads a body the server stores as
// written, a trigger's, so it reads no CAST to CHAR as a session's.
func normalizeSQLBodyPreservingQualifiers(body, dialect string) string {
	return canonicalizeNormalizedSQLBody(normalizeSQLBody(body, dialect, castSession{}), dialect)
}

// normalizeSQLBody and canonicalizeNormalizedSQLBody fold a body outside its
// strings only, and where a string ends is the dialect's quoting. Folding the
// spaces inside one, or an alias pattern matched inside one, reads
// `SELECT t || ' a  b'` as `SELECT t || ' a b'`: two views that return
// different values compare as one. cast is what the session that applies the
// plan names in a CAST to CHAR; see [foldViewCalls].
func normalizeSQLBody(body, dialect string, cast castSession) string {
	quoting := normalize.QuotingOf(dialect)
	body = strings.TrimSpace(body)
	body = strings.TrimSuffix(body, ";")
	body = strings.TrimSpace(body)
	body = commentsAsLiterals(body, dialect)
	body = normalizeSQLCaseAndIdentifierQuotes(body, quoting)
	body = foldViewCalls(body, dialect, cast)
	body = stripDefaultAggregateAliases(body, dialect)
	body = collapseWhitespaceOutsideQuotedSQL(body, quoting)
	body = normalizeCommaSpacingOutsideQuotedSQL(body, quoting)
	return strings.TrimSpace(body)
}

func canonicalizeNormalizedSQLBody(body, dialect string) string {
	canonical, _ := canonicalizeNormalizedSQLBodyReading(body, dialect)
	return canonical
}

// canonicalizeNormalizedSQLBodyReading is [canonicalizeNormalizedSQLBody], and
// the [joinedColumns] of the USING lists its join fold reads.
func canonicalizeNormalizedSQLBodyReading(body, dialect string) (string, joinedColumns) {
	quoting := normalize.QuotingOf(dialect)
	body = stripDefaultColumnAliases(body, dialect)
	// The joins are folded before a comparison loses its parentheses, which
	// would leave on(a = b) as ona = b.
	folded, joined := foldViewJoins(body, dialect)
	body = collapseWhitespaceOutsideQuotedSQL(folded, quoting)
	body = stripSimpleComparisonParentheses(body, dialect)
	body = collapseWhitespaceOutsideQuotedSQL(body, quoting)
	body = foldViewExpressions(body, dialect)
	if comparisonOf(dialect).ViewPredicatesAsIntegers {
		body = normalizeMySQLBooleanViewPredicates(body, quoting)
	}
	return strings.TrimSpace(body), joined
}

func normalizeMySQLBooleanViewPredicates(body string, quoting normalize.Quoting) string {
	body = replaceSQLLiteralOutsideSingleQuotedSQL(body, " = false", " = 0", quoting)
	body = replaceSQLLiteralOutsideSingleQuotedSQL(body, "= false", "= 0", quoting)
	body = replaceSQLLiteralOutsideSingleQuotedSQL(body, " = true", " = 1", quoting)
	return replaceSQLLiteralOutsideSingleQuotedSQL(body, "= true", "= 1", quoting)
}

// withTargetDefaults reads an attribute a routine leaves out as the target's,
// on both sides: its language and its security mode.
//
// A declaration that states neither is in the target's own language and runs
// with the rights the target gives a routine that says nothing, which only the
// target can name: plpgsql and the caller's rights on PostgreSQL, SQL and the
// definer's on MySQL. The catalog side is folded too, because a document
// converted to stand for a database can leave them out as well. The fold is
// for the comparison alone: the diff carries the declaration as written, so
// the renderer writes what the author wrote.
func withTargetDefaults(declared *schemamodel.Function, reported *catalog.Function, routines schemacomparison.Routines) {
	if routines == nil {
		return
	}
	defaults := routines.Defaults()
	if declared.Language == "" && strings.EqualFold(defaults.Language, "plpgsql") &&
		routinebody.Of(declared.Language, declared.Body) == routinebody.Atomic {
		// PostgreSQL takes a SQL-standard body as LANGUAGE sql where the
		// routine names no language, and the renderer writes it so.
		declared.Language = "sql"
	}
	declared.Language, reported.Language = omittedAs(defaults.Language, declared.Language, reported.Language)
	declared.Security, reported.Security = omittedAs(defaults.Security, declared.Security, reported.Security)
}

// omittedAs reads an empty value on either side as the target's.
func omittedAs(target, declared, reported string) (folded, current string) {
	if declared == "" {
		declared = target
	}
	if reported == "" {
		reported = target
	}
	return declared, reported
}

// declaredRoutine carries a routine the desired schema declares.
//
// A declaration has no drop identity: nothing is being dropped, and the
// signature a DROP would need is the SERVER's canonical argument list, which
// only a read supplies. See [difftypes.RoutineChange].
func declaredRoutine(declared schemamodel.Function) difftypes.RoutineChange {
	return difftypes.RoutineChange{Function: declared}
}

// declaredRoutineNamed is declaredRoutine for the overload-aware path, where
// the name a diff carries is the desired spelling rather than the declaration's
// own -- the planner resolves it back by exact match.
func declaredRoutineNamed(declared schemamodel.Function, name string) difftypes.RoutineChange {
	declared.Name = name
	return difftypes.RoutineChange{Function: declared}
}

// keptRoutine is a declared routine the database holds as declared, named as
// the diff names the declaration, with the argument list the database
// addresses it by.
func keptRoutine(declared schemamodel.Function, name string, recorded catalog.Function) difftypes.RoutineChange {
	declared.Name = name
	return difftypes.RoutineChange{Function: declared, Signature: recorded.DropIdentity()}
}

// reportedRoutine carries a routine the database reported, with the argument
// list a DROP addresses it by.
//
// [catalog.Function.Signature] prefers the catalog's own identity arguments and
// falls back to the declaration parameters, which is the same answer the
// overload-aware path records.
func reportedRoutine(reported catalog.Function) difftypes.RoutineChange {
	return difftypes.RoutineChange{
		Function: schemamodel.Function{
			Name:       reported.QualifiedName(),
			Kind:       reported.Kind,
			Parameters: reported.Parameters,
			Returns:    reported.Returns,
			Language:   reported.Language,
			Security:   reported.Security,
			Volatility: reported.Volatility,
			DataAccess: reported.DataAccess,
			Body:       reported.Body,
			Comment:    reported.Comment,
		},
		Signature: reported.DropIdentity(),
	}
}

// Routines that share a name can differ in kind and signature. Both
// break ties so the order of the comparison maps cannot reach the plan.
func sortRoutines(routines difftypes.FunctionChanges) {
	slices.SortFunc(routines, func(a, b difftypes.RoutineChange) int {
		return routineOrder(a.Function, b.Function)
	})
}

func routineOrder(a, b schemamodel.Function) int {
	return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Parameters, b.Parameters))
}

// routineGroups is every declared and every recorded routine, grouped by the
// identity a comparison pairs them on, with the name each side spells the
// group by.
type routineGroups struct {
	declared      map[objectIdentity][]schemamodel.Function
	declaredNames map[objectIdentity]string
	recorded      map[objectIdentity][]catalog.Function
	recordedNames map[objectIdentity]string
}

// groupRoutines groups both sides' routines by identity. It is the one
// grouping every comparison of routines uses, the definition and the comment
// alike, so the overloads a definition comparison pairs are the ones whose
// comments are compared.
func groupRoutines(
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) routineGroups {
	groups := routineGroups{
		declared:      make(map[objectIdentity][]schemamodel.Function, len(desired.Functions)),
		declaredNames: make(map[objectIdentity]string, len(desired.Functions)),
		recorded:      make(map[objectIdentity][]catalog.Function, len(database.Functions)),
		recordedNames: make(map[objectIdentity]string, len(database.Functions)),
	}
	for _, function := range desired.Functions {
		// qualifiedRoutineIdentityKey, not routineIdentityKey: folding the whole
		// string lowercased the SCHEMA too, while the database loop below folds
		// only the routine name and leaves function.Schema to the identifier
		// semantics. The two sides then disagreed about the schema component of
		// `Sales.Foo`, so an unchanged function was reported as both added and
		// removed and the plan tried to create one that already existed.
		identity := newQualifiedObjectIdentity(routineIdentityKind(function.Kind),
			qualifiedRoutineIdentityKey(function.Name, dialect), semantics)
		groups.declared[identity] = append(groups.declared[identity], function)
		groups.declaredNames[identity] = function.Name
	}
	for _, function := range database.Functions {
		identity := newObjectIdentity(routineIdentityKind(function.Kind),
			function.Schema, routineIdentityKey(function.Name, dialect), semantics)
		groups.recorded[identity] = append(groups.recorded[identity], function)
		groups.recordedNames[identity] = function.QualifiedName()
	}
	return groups
}
