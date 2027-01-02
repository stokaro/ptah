package atlas

import (
	"context"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlschema"
)

// Plan sources share apply's classification and program authorization.
// Local paths keep their per-file variable scopes through the project.
type atlasPlanSource struct {
	set     atlassource.Set
	runtime atlasschema.PlanRuntime
	devURL  string
	vars    []string
}

func newPlanSource(ctx context.Context, flag string, urls []string, env atlassource.ProjectEnv) (atlassource.Set, error) {
	set, err := atlassource.ClassifySet(flag, urls, env, dbschema.NativeSources(ctx))
	if err != nil {
		return atlassource.Set{}, err
	}
	switch set.Kind {
	case atlassource.KindExternalSchema, atlassource.KindCompositeSchema, atlassource.KindRemoteSchema, atlassource.KindLocalFile:
		return set, nil
	case atlassource.KindDatabase:
		if flag == "--from" {
			return set, nil
		}
	}
	return atlassource.Set{}, fmt.Errorf("%s requires a declared schema source, got %s", flag, set.Kind)
}

func (s atlasPlanSource) resolve(ctx context.Context, conn *dbschema.DatabaseConnection) (*schemamodel.Database, error) {
	return s.load(ctx, conn.Info())
}

// resolveDesired checks the dev scope before reading --to. A server plan
// cannot rehearse in a single database. Letting the loader scope the file
// first would hide this refusal behind a file-specific error.
func (s atlasPlanSource) resolveDesired(ctx context.Context, info catalog.ServerInfo) (*schemamodel.Database, error) {
	if err := atlasschema.RefuseServerDevDatabase(ctx, info, s.devURL, s.set, s.runtime.HCL()); err != nil {
		return nil, err
	}
	desired, err := s.load(ctx, info)
	if err != nil {
		return nil, fmt.Errorf("load --to schema: %w", err)
	}
	return desired, nil
}

func (s atlasPlanSource) load(ctx context.Context, info catalog.ServerInfo) (*schemamodel.Database, error) {
	scope, flag := schemafile.ScopeFromURLs(s.devURL, info.URL, "url")
	state, err := s.set.Resolve(ctx, atlassource.ResolveOptions{
		Runtime: s.runtime, DatabaseURL: info.URL, Dialect: info.Dialect, NameFolding: info.NameFolding,
		IgnoreUnknownHCLNames: true, SQLTypeNames: sqlschema.EngineTypeNames, Vars: s.vars, SchemaScope: scope, SchemaScopeFlag: flag,
	})
	if err != nil {
		return nil, err
	}
	return state.Schema, nil
}

func (s atlasPlanSource) verify(ctx context.Context, conn *dbschema.DatabaseConnection, plan atlasschema.PlanFile, desired *schemamodel.Database, policy atlasschema.DiffPolicy) error {
	if s.set.Kind == atlassource.KindLocalFile || !atlasschema.IsNativeFingerprint(plan.ToFingerprint) {
		return nil
	}
	// Reuse the resolved model. A second execution of an ORM program could
	// return a different schema between the hash check and rehearsal.
	current, undecided, err := atlasschema.PreparePlanFileReportingUndecided(ctx, conn, atlasschema.PlanFileOptions{
		Runtime: s.runtime, Desired: desired, DevURL: s.devURL, SkipUnusedDevURL: true, Policy: policy,
		Include: plan.Include, Exclude: plan.Exclude, Schemas: plan.Schemas,
	})
	if err != nil {
		return err
	}
	// The fingerprint needs every object, and nothing of what the database does
	// not show of one.
	if err := undecided.Unknown().Err(); err != nil {
		return err
	}
	if current.ToFingerprint != plan.ToFingerprint {
		return fmt.Errorf("the resolved desired schema does not match the saved plan's desired fingerprint")
	}
	return nil
}

func (t atlasSchemaPlanTransitionFlags) open(ctx context.Context, runtime atlasschema.PlanRuntime, vars, roots []string) (*dbschema.DatabaseConnection, *atlasschema.PlanBase, error) {
	set, err := newPlanSource(ctx, "--from", t.fromURLs, t.env)
	if err != nil {
		return nil, nil, err
	}
	if set.Kind == atlassource.KindDatabase {
		connectCtx, cancel := dbcli.ConnectContext(ctx, dbcli.DefaultConnectTimeout)
		defer cancel()
		conn, err := dbschema.ConnectToServer(connectCtx, set.Sources[0].Raw)
		if err != nil {
			return nil, nil, fmt.Errorf("connect to --from: %w", err)
		}
		return conn, nil, nil
	}
	source := atlasPlanSource{set: set, runtime: runtime, vars: vars}
	base, err := atlasschema.OpenPlanBase(ctx, atlasschema.PlanBaseOptions{
		DevURL: t.devURL, ProjectURL: t.env.Config.StringValue(projectconfig.StringDatabaseURL).Value, ConnectTimeout: dbcli.DefaultConnectTimeout, Runtime: runtime, Roots: roots, Load: source.resolve,
		Disposable: t.devServerDisposable,
	})
	if err != nil {
		return nil, nil, err
	}
	return base.Conn, base, nil
}

func (t atlasSchemaPlanTransitionFlags) desired(cmd *cobra.Command, runtime atlasschema.PlanRuntime, vars []string) (atlasPlanSource, error) {
	set, err := newPlanSource(cmd.Context(), "--to", t.toURLs, t.env)
	if err != nil {
		return atlasPlanSource{}, err
	}
	return atlasPlanSource{set: set, runtime: runtime, devURL: t.devURL, vars: vars}, nil
}

func (t atlasSchemaPlanTransitionFlags) validateSources(cmd *cobra.Command) error {
	from, err := newPlanSource(cmd.Context(), "--from", t.fromURLs, t.env)
	if err != nil {
		return err
	}
	if from.Kind != atlassource.KindDatabase && strings.TrimSpace(t.devURL) == "" {
		return fmt.Errorf("--dev-url is required to build the --from schema")
	}
	_, err = newPlanSource(cmd.Context(), "--to", t.toURLs, t.env)
	return err
}
