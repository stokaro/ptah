package shadow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"

	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/devcollation"
	"ptah.run/internal/devlock"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
)

// VerificationResult describes one failed shadow-database verification.
// Errors preserve the text form through [VerificationError.Error] while
// exposing mismatches to callers that need machine-readable diagnostics.
type VerificationResult struct {
	// Stage is a short lowercase token naming the verification boundary that
	// stopped, such as connect, replay, or schema-match. Candidate and
	// baseline verification use the same names at the boundaries they share,
	// and each has boundaries the other never reaches: round-trip-down and
	// round-trip-up occur only in [VerifyMigration], and target-introspect,
	// reset-schemas, and drop-metadata only in [VerifyBaseline]. Treat the set
	// as open -- it follows the verification's boundaries, and a caller that
	// switches on it needs a default arm.
	Stage string `json:"stage"`
	// Mismatches contains every structural mismatch in deterministic category and object order.
	Mismatches []Mismatch `json:"mismatches,omitempty"`
}

// Mismatch describes one schema mismatch found during shadow verification. It
// is serialized into the shadow verification report, so its fields are the
// vocabulary a machine-reading caller branches on.
//
// Kind is a snake_case discriminator. Schema-comparison mismatches follow the
// missing_<category>, extra_<category>, and <category>_mismatch patterns per
// object category -- missing_column, extra_index, trigger_mismatch, and so on
// -- with the bare kind "schema" reserved for a difference the comparison
// could not itemize. A missing_* kind names something the desired or replayed
// side declares that the introspected database lacks; extra_* is the reverse.
// An operational failure -- a refused URL, a replay error -- carries a single
// mismatch whose Kind names the failure, such as connect_error or
// target_shadow_same_realm.
type Mismatch struct {
	Kind string `json:"kind"`
	// Object is the qualified identity of what differed: table.column for a
	// column, table.trigger for a trigger, the bare name for a top-level
	// object.
	Object string `json:"object,omitempty"`
	// Table, Column, and Constraint carry the components of Object separately
	// when the mismatch concerns one.
	Table      string `json:"table,omitempty"`
	Column     string `json:"column,omitempty"`
	Constraint string `json:"constraint,omitempty"`
	// Changes holds per-property old -> new details, keyed by property name.
	// It is nil whenever the mismatch carries no per-property detail -- a
	// wholly missing or extra object has none -- so a caller must handle an
	// absent map.
	Changes map[string]string `json:"changes,omitempty"`
	// FeatureLimit retains a feature model's structured identity and knowledge
	// limit. Object and Message remain display strings, not comparison keys.
	FeatureLimit *schemaext.UndecidedChange `json:"feature_limit,omitempty"`
	// Message is the human-readable sentence describing this mismatch. A
	// caller rendering its own diagnostics builds them from the fields above;
	// [VerificationError.Error] is the ready-made text form.
	Message string `json:"message"`
}

// VerificationError wraps a structured shadow verification result.
//
// Error renders "shadow check failed: " followed by the first mismatch's
// Message. [VerifyBaseline] wraps its failures so the displayed text reads
// "baseline shadow check failed: " instead, while errors.As still recovers
// the *VerificationError. Unwrap exposes the underlying operational error;
// it is nil for a pure schema mismatch, where the mismatch list is the
// complete answer and no execution error sits behind it.
type VerificationError struct {
	Result VerificationResult `json:"result"`
	Err    error              `json:"-"`
}

func (e *VerificationError) Error() string {
	if len(e.Result.Mismatches) > 0 {
		return "shadow check failed: " + e.Result.Mismatches[0].Message
	}
	return "shadow check failed: schema differs"
}

func (e *VerificationError) Unwrap() error {
	return e.Err
}

func newVerificationError(stage, kind, message string, err error) *VerificationError {
	if err != nil {
		message = fmt.Sprintf("%s: %v", message, err)
	}
	return newVerificationErrorWithDisplayMessage(stage, kind, message, err)
}

func newVerificationErrorWithDisplayMessage(
	stage,
	kind,
	message string,
	err error,
) *VerificationError {
	return &VerificationError{
		Result: VerificationResult{
			Stage: stage,
			Mismatches: []Mismatch{{
				Kind:    kind,
				Message: message,
			}},
		},
		Err: err,
	}
}

func targetConnectionRequiredError(
	target *dbschema.DatabaseConnection,
	message string,
) *VerificationError {
	if target != nil {
		return nil
	}
	return newVerificationError(
		"realm-check",
		"target_connection_required",
		message,
		nil,
	)
}

func validateConnection(
	ctx context.Context,
	target,
	shadowConn *dbschema.DatabaseConnection,
	dialect string,
	capabilities capability.Capabilities,
	targetRequiredMessage string,
) *VerificationError {
	if !shadowdb.SameDialect(dialect, shadowConn.Info().Dialect) {
		return newVerificationError(
			"dialect-check",
			"dialect_mismatch",
			fmt.Sprintf("shadow database dialect %q does not match target dialect %q", shadowConn.Info().Dialect, dialect),
			nil,
		)
	}
	if err := targetConnectionRequiredError(target, targetRequiredMessage); err != nil {
		return err
	}
	sameRealm, err := devlock.SameRealm(ctx, target, shadowConn)
	if err != nil {
		return newVerificationError(
			"realm-check",
			"realm_comparison_error",
			"compare target and shadow database realms",
			err,
		)
	}
	if sameRealm {
		return newVerificationError(
			"realm-check",
			"target_shadow_same_realm",
			"shadow database must be distinct from target database",
			nil,
		)
	}
	if capabilities.Len() != 0 && !capabilities.Equal(shadowConn.Info().Capabilities) {
		return newVerificationError(
			"capability-check",
			"capability_mismatch",
			fmt.Sprintf("shadow database capabilities do not match target %s capabilities", dialect),
			nil,
		)
	}
	// The identifier check after the replay compares only the names the
	// target's snapshot resolved, and a snapshot whose names fall in classes
	// of one name each agrees with a shadow of any collation.
	if err := devcollation.Refuse(ctx, target, shadowConn, "the shadow database"); err != nil {
		return newVerificationError("collation-check", "collation_mismatch", err.Error(), nil)
	}
	return nil
}

// MigrationVerifyOptions configures [VerifyMigration].
type MigrationVerifyOptions struct {
	// Runtime selects feature services and codecs for verification. It is required.
	Runtime schemadiff.DatabaseRuntime
	// ShadowDatabaseURL is an ephemeral database the verification replays
	// into. It must hold nothing the reset would drop when the verification
	// starts, it is empty again when the verification returns, and its live
	// realm must be distinct from TargetConnection's. When empty, an ephemeral SQLite
	// database is provisioned for the call and removed when verification
	// finishes; a non-SQLite Dialect is then refused rather than silently
	// verified against the wrong engine.
	ShadowDatabaseURL string
	// TargetConnection is the already-open database the verified migration
	// would eventually be applied to. It is read to prove the shadow database
	// is a different realm, never written, and it is required.
	TargetConnection *dbschema.DatabaseConnection
	// MigrationsDir names the migration directory in messages and is opened
	// as the prior history when MigrationsFS is nil. A directory that does
	// not exist yields no prior migrations: the first generated migration has
	// no history to replay in front of it.
	MigrationsDir string
	// MigrationsFS is the immutable prior migration history to replay. When
	// nil, MigrationsDir is opened instead.
	MigrationsFS fs.FS
	// Dialect is the target dialect the shadow database must match. The two
	// spellings are compared normalized, so an alias matches its canonical
	// name.
	Dialect string
	// Capabilities, when non-nil, must equal the shadow connection's resolved
	// capabilities exactly; a difference fails the verification. Nil skips the
	// check, which is how a caller accepts whatever the shadow server offers.
	Capabilities capability.Capabilities
	// IdentifierSemantics, when non-zero, must agree with what the shadow
	// database's catalog resolves; a disagreement fails the verification. The
	// zero value skips the check.
	IdentifierSemantics identifier.Semantics
	// Candidates are the planned migrations under verification. They are
	// replayed on top of the prior history, then rolled back to the latest
	// prior version and reapplied.
	Candidates []Candidate
	// Generated is the desired schema the replayed shadow database is
	// compared with, once after the candidates apply and again after the
	// round trip.
	Generated *schemamodel.Database
	// CompareOptions tunes the schema comparison; nil selects
	// config.DefaultCompareOptions. Its FeatureRequests are left out: a
	// request such as a secret rotation belongs to the plan that wrote the
	// candidates, and the replayed database already carries its result.
	CompareOptions *config.CompareOptions
	// Schemas scopes the shadow read-back to the named schemas. Empty reads
	// the schemas the shadow URL covers, every schema of the database when it
	// pins none, together with every schema Generated names, so a declared
	// object in another schema is compared with what the replay created.
	Schemas []string
	// Exclude keeps the objects these selectors name out of both sides of the
	// comparison: Generated, and the shadow database read back after the
	// replay. An object the prior history created and the selectors name is
	// not reported as extra, and an excluded declaration the candidates did
	// not create is not reported as missing. The selectors take the grammar
	// of [ptah.run/migration/generator.GenerateMigrationOptions.Exclude], and
	// a caller verifying a plan made under an exclusion passes the same list.
	// Both sides are judged against the default schema of TargetConnection,
	// as the plan judged them, so on MySQL a selector qualified with the
	// target's database name names the object the replay created in the
	// shadow database.
	//
	// Nil excludes nothing. Otherwise Runtime must implement
	// [ptah.run/core/selectext.Runtime], as *ptah.run/engine.Runtime does; a
	// Runtime that does not, or a selector the grammar rejects, fails the
	// verification at the configuration stage before the shadow database is
	// connected. A selector with more parts than the scope allows fails it at
	// the schema-match stage.
	Exclude []string
	// Include keeps on both sides of the comparison only the objects these
	// selectors select, after Exclude: an object the prior history created
	// and the selectors do not select is not reported as extra. The selectors
	// take the grammar of
	// [ptah.run/migration/generator.GenerateMigrationOptions.Include], and a
	// caller verifying a plan made under an inclusion passes the same list.
	// Patterns are counted from the default schema of TargetConnection, as
	// the plan counted them and as Exclude is counted.
	//
	// Nil selects everything. Otherwise Runtime must implement
	// [ptah.run/core/selectext.Runtime]; a Runtime that does not, or a
	// selector the grammar rejects, fails the verification at the
	// configuration stage before the shadow database is connected. Selectors
	// that select nothing on either side after the replay do not fail it: a
	// plan may drop every object it selects, and the plan itself refuses a
	// selection of nothing before it writes a candidate.
	Include []string
	// Trust is the caller's trust in the SQL the verification replays on the
	// shadow database, and the remedies a refusal ends with; see
	// [ReplayTrust]. The zero value trusts nothing.
	Trust ReplayTrust
	// MigrationsEngine names the storage engine of the revision table the
	// replay writes on the shadow database and drops afterwards, as
	// [migrator.Migrator.WithMigrationsEngine] names it for a target; empty
	// leaves the dialect's default. Only ClickHouse reads it, where a shadow
	// database of the Replicated engine refuses a revision table of any other
	// engine family. An engine whose storage reaches past the shadow database is
	// refused as a replayed statement with that engine is.
	MigrationsEngine string
	// Diagnostics receives a warning for each object the comparison covers in
	// part, such as a named collection whose values the shadow server does not
	// show, and the verification then passes where the rest matches. Nil fails it
	// on such an object, as on one the comparison could not decide.
	Diagnostics io.Writer
}

// Candidate is one migration under verification: a version, a name, and the
// two bodies the replay applies and reverses. The caller has planned it but not
// written it, which is the whole point of measuring it here.
type Candidate struct {
	Version int64
	Name    string
	UpSQL   string
	DownSQL string
}

// VerifyMigration measures a planned migration against a live disposable
// database before its files are written.
//
// The shadow database is refused if it holds a table, or anything else the
// reset would drop where the dialect can say, since the verification resets it
// and would lose what it holds. Otherwise it is dropped clean, the prior
// history is replayed into it, and the candidates are applied on top. Each
// prior file replays as [migrator.Migrator.WithAppliedHistoryReplay] runs it,
// and the candidates run as `migrations up` runs a pending file. The
// result is re-introspected and compared with the desired schema, so what is
// checked is what a server did
// rather than what the SQL was expected to mean. The candidates are then rolled
// back to the prior version and reapplied, because a down body that does not
// run is only discovered by running it.
//
// The shadow database is emptied again on every return, so the next
// verification can claim it. A failure to empty it is joined to the result.
//
// Failures are [VerificationError] values naming the stage that stopped and
// every mismatch found; a refused shadow database stops at the claim stage.
func VerifyMigration(ctx context.Context, opts MigrationVerifyOptions) (resultErr error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return newVerificationError("configuration", "runtime_error", "select feature runtime", err)
	}
	exclusion, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude)
	if err != nil {
		return newVerificationError("configuration", "exclude_error", "apply exclude selectors", err)
	}
	inclusion, err := schemacompare.NewInclusion(opts.Runtime, opts.Include)
	if err != nil {
		return newVerificationError("configuration", "include_error", "apply include selectors", err)
	}
	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	database, err := shadowdb.Open(ctx, opts.ShadowDatabaseURL, "")
	if err != nil {
		return newVerificationError("connect", "connect_error", "connect to shadow database", err)
	}
	defer database.CloseAndWarn()
	conn := database.Connection()

	if err := validateConnection(
		ctx,
		opts.TargetConnection,
		conn,
		opts.Dialect,
		opts.Capabilities,
		"compare target and shadow database realms: target connection is required",
	); err != nil {
		return err
	}
	identifierSemanticsMatch, err := identifierSemanticsAgree(
		ctx,
		conn,
		opts.Dialect,
		opts.IdentifierSemantics,
	)
	if err != nil {
		return newVerificationError(
			"identifier-semantics-check",
			"identifier_semantics_resolution_error",
			"resolve shadow database identifier semantics",
			err,
		)
	}
	if !opts.IdentifierSemantics.IsZero() && !identifierSemanticsMatch {
		return newVerificationError(
			"identifier-semantics-check",
			"identifier_semantics_mismatch",
			fmt.Sprintf("shadow database identifier semantics do not match target %s catalog semantics", opts.Dialect),
			nil,
		)
	}

	lease, err := shadowdb.Claim(ctx, conn, opts.Trust.guardTrust())
	if err != nil {
		return newVerificationErrorWithDisplayMessage("claim", "not_clean", err.Error(), err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, lease.Release(ctx))
	}()
	if err := conn.SchemaWriter().DropAllTables(ctx); err != nil {
		return newVerificationError("drop-all", "drop_all_error", "drop all objects", err)
	}
	source, err := shadowdb.LoadProvider(opts.MigrationsFS, opts.MigrationsDir)
	if err != nil {
		return newVerificationError("load-prior", "load_prior_error", "load prior migrations", err)
	}

	prior := source.Migrations()
	migrations := make([]*migrator.Migration, 0, len(prior)+len(opts.Candidates))
	migrations = append(migrations, prior...)
	for _, candidate := range opts.Candidates {
		migrations = append(migrations,
			migrator.CreateMigrationFromSQL(candidate.Version, candidate.Name, candidate.UpSQL, candidate.DownSQL),
		)
	}

	provider := migrator.NewRegisteredMigrationProvider(migrations...)
	mig := shadowdb.ReplayMigrator(lease, migrator.NewMigrator(conn, source.ReplayVersions(migrations)).WithMigrationsEngine(opts.MigrationsEngine))
	lease.DropsMetadata(mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(), mig.RepeatableTableIdentifier())
	previousVersion := latestMigrationVersion(prior)
	if err := replayVerified(ctx, conn, lease, provider, mig, previousVersion, opts.MigrationsEngine); err != nil {
		return newVerificationError("replay", "replay_error", "replay migrations", err)
	}
	if err := assertSchemaMatches(ctx, conn, opts, exclusion, inclusion); err != nil {
		return err
	}

	// Exercise only the candidate versions on the return trip. A repeatable
	// has no down file and already ran once after these exact versions.
	versions := shadowdb.ReplayMigrator(lease, migrator.NewMigrator(conn, provider).WithMigrationsEngine(opts.MigrationsEngine).WithoutRepeatableRecord())
	if err := versions.MigrateDownTo(ctx, previousVersion); err != nil {
		return newVerificationError("round-trip-down", "round_trip_down_error", "round-trip down", err)
	}
	if err := versions.MigrateTo(ctx, latestMigrationVersion(migrations)); err != nil {
		return newVerificationError("round-trip-up", "round_trip_up_error", "round-trip up", err)
	}
	return assertSchemaMatches(ctx, conn, opts, exclusion, inclusion)
}

// replayVerified replays the prior migrations up to previousVersion as files
// that already ran, by [migrator.Migrator.WithAppliedHistoryReplay], and then
// applies the candidates with mig, as `migrations up` applies a pending file.
// A prior file a run in tx-mode file refuses in a transaction ran without one,
// and a candidate has not run anywhere, so only the prior files are read for
// how they ran.
func replayVerified(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	lease *shadowdb.Lease,
	provider migrator.MigrationProvider,
	mig *migrator.Migrator,
	previousVersion int64,
	engine string,
) error {
	if previousVersion > 0 {
		history := shadowdb.ReplayMigrator(lease, migrator.NewMigrator(conn, provider).
			WithMigrationsEngine(engine).WithAppliedHistoryReplay())
		if err := history.MigrateTo(ctx, previousVersion); err != nil {
			return err
		}
	}
	return mig.MigrateUp(ctx)
}

func identifierSemanticsAgree(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect string,
	target identifier.Semantics,
) (bool, error) {
	if target.IsZero() {
		return true, nil
	}
	target = target.Normalize(dialect)
	names := make([]string, len(target.ResolvedNames))
	for position, resolved := range target.ResolvedNames {
		names[position] = resolved.Name
	}
	resolved, err := conn.ResolveIdentifierSemantics(ctx, names)
	if err != nil {
		return false, err
	}
	return semanticsAgree(dialect, target, resolved.Normalize(dialect)), nil
}

// semanticsAgree reports whether a shadow database compares identifiers the way
// the target does.
//
// On the MySQL family and on ClickHouse the default schema is not a rule about
// identifiers. It is the database the connection selected, read from the URL
// path, so a shadow database carries its own name there by construction.
// Comparing it refuses every shadow such a target can have: one named
// differently fails this check, and one named the same fails the distinctness
// guard, which is right to treat two hosts as possibly one server. That leaves
// `migrations baseline --shadow-db` no shadow it accepts on these engines
// (stokaro/ptah#3375, stokaro/ptah#3389).
//
// So the shadow's default schema is taken as the target's before comparing, and
// only there. What the check exists for -- how names fold and compare, the index
// namespace, the names the catalog resolved -- is still compared in full, and a
// replay that lands objects somewhere the target does not have them still fails
// the schema comparison that follows. Elsewhere the default schema is a static
// rule ("public", "main", "dbo") or a search_path someone chose, and a difference
// there is a real one.
//
// Oracle's default schema names the dedicated account.
func semanticsAgree(dialect string, target, shadow identifier.Semantics) bool {
	if described, _ := platform.Lookup(dialect); described.SchemaIsDatabase || described.DevRealm.AccountSchema {
		shadow.DefaultSchema = target.DefaultSchema
	}
	return target.Equal(shadow)
}

func latestMigrationVersion(migrations []*migrator.Migration) int64 {
	var latest int64
	for _, migration := range migrations {
		if migration.Version > latest {
			latest = migration.Version
		}
	}
	return latest
}

// convergenceOptions is opts without its change requests. The convergence
// check asks whether the replayed database is the declaration, and a request
// asked again there plans its change a second time: a rotation the candidates
// already made would read as a schema mismatch.
func convergenceOptions(opts *config.CompareOptions) *config.CompareOptions {
	if opts == nil || len(opts.FeatureRequests) == 0 {
		return opts
	}
	converged := *opts
	converged.FeatureRequests = nil
	return &converged
}

// assertSchemaMatches reads the shadow database at the scope a comparison
// with the declaration reads, resolved on the shadow's own connection: on
// MySQL a schema is a database, and the target's database name means nothing
// on the shadow server. Both the declaration and the read leave out what
// exclusion names, and keep only what inclusion selects, as the plan that
// wrote the candidates selected them. A read leaves the objects of its
// connection's default schema unqualified, so both
// sides are judged against the default schema of the target connection, the
// one the plan was made on: a selector qualified with the target's database
// name names, on MySQL, the table the replay created in the shadow database.
func assertSchemaMatches(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts MigrationVerifyOptions,
	exclusion atlasfilter.Exclusion,
	inclusion schemacompare.Inclusion,
) error {
	// The count is the one the plan was made with.
	planNaming := atlasfilter.NativeNaming(opts.TargetConnection.Info())
	generated, _, err := exclusion.Desired(opts.Generated, planNaming)
	if err != nil {
		return newVerificationError("schema-match", "exclude_error", "apply exclude selectors to the desired schema", err)
	}
	scope, err := schemascope.ComparisonReadNames(ctx, conn.Info(), opts.Schemas, conn, generated)
	if err != nil {
		return newVerificationError("re-introspect", "re_introspect_error", "re-introspect shadow database", err)
	}
	dbSchema, err := dbschema.ReadSchemaWithSchemasContext(inclusion.ReadContext(exclusion.ReadContext(readscope.Authored(ctx))), conn, scope)
	if err != nil {
		return newVerificationError("re-introspect", "re_introspect_error", "re-introspect shadow database", err)
	}
	dbSchema, _, err = exclusion.Observed(dbSchema, planNaming)
	if err != nil {
		return newVerificationError("re-introspect", "exclude_error", "apply exclude selectors to the shadow database", err)
	}
	// The plan refused a selection of nothing before the change. After it,
	// an empty selection is what a plan that drops everything it selects
	// leaves, and the two empty sides agree.
	dbSchema, generated, err = inclusion.ApplyAfterChange(ctx, schemascope.Target{Info: conn.Info(), Names: conn}, planNaming, dbSchema, generated)
	if err != nil {
		return newVerificationError("schema-match", "include_error", "apply include selectors", err)
	}

	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx,
		conn,
		generated,
		dbSchema,
		convergenceOptions(opts.CompareOptions),
		opts.Runtime,
	)
	if err == nil {
		undecidednote.Report(ctx, opts.Diagnostics, undecided.Partial(), "the shadow database", "the desired schema")
		err = undecidednote.Err(opts.Diagnostics, undecided)
	}
	if err != nil {
		return newVerificationError(
			"schema-match",
			"identifier_resolution_error",
			"resolve shadow database identifier semantics",
			err,
		)
	}
	// The candidates leave an enum in its order unless somebody asked for the
	// other one, and such an order is no change.
	if !diff.HasChanges() {
		return nil
	}
	return newSchemaMismatchError(diff)
}
