package atlas

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/migrator"
)

// applyAtlasNativeSchemaPlan keeps the batch selected by the shared planner
// through approval. A SQL display or editor cannot represent this batch.
func applyAtlasNativeSchemaPlan(cmd *cobra.Command, opts atlasSchemaApplyOptions, conn *dbschema.DatabaseConnection, plan atlasschema.ApplyRuntimePlan, mode migrator.MigrationTxMode) (string, error) {
	if err := plan.Preflight(cmd.Context()); err != nil {
		return "", err
	}
	units, err := plan.ReportUnits(cmd.Context(), opts.runtime)
	if err != nil {
		return "", err
	}
	if err := validateAtlasNativeApplyOptions(opts, units); err != nil {
		return "", err
	}
	if err := displayAtlasNativeApplyPlan(cmd, conn, units, plan.Annotations(), mode); err != nil {
		return "", err
	}
	// The rehearsal precedes the --dry-run exit, as it does for a plan of SQL
	// text, so a dry run reports the refusal a real run would meet. A native
	// plan is made again for the dev database; see
	// [atlasschema.ApplyRuntimePlan.SimulateOnDev].
	if err := plan.SimulateOnDev(cmd.Context(), atlasschema.SimulateOptions{
		DevURL:              opts.devURL,
		TargetURL:           opts.url,
		DesiredURLs:         opts.toURLs,
		DevServerDisposable: opts.devServerDisposable,
	}); err != nil {
		return "", err
	}
	if opts.dryRun {
		return "", nil
	}
	approved, err := confirmAtlasSchemaApply(cmd, opts, "", func() (atlasschema.PlanRating, error) {
		return plan.Rating(cmd.Context())
	})
	if err != nil || !approved {
		return "", err
	}
	if err := plan.Execute(cmd.Context()); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	return "Schema apply completed successfully.", nil
}

func applyAtlasNativePlanFile(
	cmd *cobra.Command,
	opts atlasSchemaApplyOptions,
	conn *dbschema.DatabaseConnection,
	plan atlasschema.PlanFile,
	mode migrator.MigrationTxMode,
	desired *schemamodel.Database,
	policy atlasschema.DiffPolicy,
) (string, error) {
	if err := validateAtlasNativeApplyOptions(opts, plan.UnitReports()); err != nil {
		return "", err
	}
	execution, err := plan.ExecutionPlan(cmd.Context(), conn, opts.runtime)
	if err != nil {
		return "", err
	}
	if err := execution.Preflight(cmd.Context(), conn, mode); err != nil {
		return "", err
	}
	if err := displayAtlasNativeApplyPlan(cmd, conn, plan.UnitReports(), plan.Annotations, mode); err != nil {
		return "", err
	}
	if opts.dryRun {
		return "", nil
	}
	approved, err := confirmAtlasSchemaApply(cmd, opts, "", func() (atlasschema.PlanRating, error) {
		return plan.Rating(cmd.Context(), opts.runtime, conn.Info().Dialect)
	})
	if err != nil || !approved {
		return "", err
	}
	conn.SchemaWriter().SetDryRun(false)
	if err := execution.Execute(cmd.Context(), conn, mode); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	if desired != nil {
		if err := atlasschema.VerifyAppliedPlanState(cmd.Context(), conn, desired, plan, opts.devURL, opts.runtime, policy, cmd.ErrOrStderr()); err != nil {
			return "", err
		}
	}
	return "Schema apply completed successfully.", nil
}

func validateAtlasNativeApplyOptions(opts atlasSchemaApplyOptions, units []atlasschema.ApplyUnitReport) error {
	subject, plural := "a native operation", "native operations"
	for _, unit := range units {
		if len(unit.Inputs) > 0 {
			subject, plural = "approved execution inputs", "approved execution inputs"
			break
		}
	}
	switch {
	case opts.edit:
		return fmt.Errorf("%w: %s cannot be edited as SQL; edit the desired schema and plan again", ptaherr.ErrUnsupportedFeature, subject)
	case opts.formatOutput:
		return fmt.Errorf("%w: the Atlas SQL report format cannot represent %s", ptaherr.ErrUnsupportedFeature, plural)
	case !opts.skipLint && len(opts.lintPolicy.RuleConfigs) != 0:
		return fmt.Errorf("%w: the atlas.hcl SQL lint policy cannot judge %s; review the owner assessments and use --skip-lint", ptaherr.ErrUnsupportedFeature, plural)
	default:
		return nil
	}
}

func displayAtlasNativeApplyPlan(cmd *cobra.Command, conn *dbschema.DatabaseConnection, units []atlasschema.ApplyUnitReport, annotations []renderer.Annotation, mode migrator.MigrationTxMode) error {
	var statements []string
	for _, unit := range units {
		if unit.Native == nil {
			statements = append(statements, unit.SQL)
		}
	}
	if err := validateAtlasSchemaApplyDiffPolicy(mode, conn.Info(), statements); err != nil {
		return err
	}
	printAtlasSchemaApplyUnits(cmd.OutOrStdout(), units, annotations)
	return nil
}

func printAtlasSchemaApplyUnits(out io.Writer, units []atlasschema.ApplyUnitReport, annotations []renderer.Annotation) {
	fmt.Fprintln(out, atlasPlannedChangesHeader)
	atlasschema.WriteNamedUnitReports(out, units, annotations)
}
