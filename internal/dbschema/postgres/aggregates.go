package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/tableref"
)

// aggregateFunctionName spells the function an oid column of pg_aggregate
// holds, empty for none, as [pgaggregate.Observed] records one: with its
// schema, but for one of $2, the schema a read names without it, whose name no
// function of pg_catalog has.
func aggregateFunctionName(column string) string {
	return `COALESCE((
				SELECT CASE WHEN fn.nspname = $2 AND NOT EXISTS (
					SELECT 1 FROM pg_proc hidden WHERE hidden.proname = f.proname AND hidden.pronamespace = 'pg_catalog'::regnamespace
				) THEN quote_ident(f.proname) ELSE quote_ident(fn.nspname) || '.' || quote_ident(f.proname) END
				FROM pg_proc f JOIN pg_namespace fn ON fn.oid = f.pronamespace
				WHERE f.oid = ` + column + `::oid), '')`
}

// referenceSchema is the schema whose objects a read names without it, and
// empty in a read that qualifies every name.
func (r *Reader) referenceSchema() string {
	if r.qualified {
		return ""
	}
	return r.schema
}

// readAggregates reads the user-defined aggregates of the schemas the read
// covers, on a target that has them, and which functions of those schemas an
// aggregate of any schema calls. An aggregate an extension installed belongs to
// the extension and is left out.
func (r *Reader) readAggregates(ctx context.Context, database *catalog.Database) error {
	if !r.caps.Has(capability.UserAggregates) {
		return nil
	}
	for _, schemaName := range r.catalogScopes() {
		if err := r.readAggregatesForSchema(ctx, database, schemaName); err != nil {
			return err
		}
		if err := r.readAggregateFunctions(ctx, database, schemaName); err != nil {
			return err
		}
	}
	known, err := pgaggregate.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return err
	}
	database.FeatureCoverage, err = database.FeatureCoverage.Combine(known)
	return err
}

func (r *Reader) readAggregatesForSchema(ctx context.Context, database *catalog.Database, schemaName string) error {
	query := `
		SELECT
			n.nspname, p.proname, pg_get_function_arguments(p.oid), pg_get_function_result(p.oid),
			` + aggregateFunctionName("a.aggtransfn") + `,
			format_type(a.aggtranstype, NULL), ` + bareTypeSchemaExpr("a.aggtranstype") + `, a.aggtransspace,
			` + aggregateFunctionName("a.aggfinalfn") + `, a.aggfinalextra, a.aggfinalmodify::text,
			` + aggregateFunctionName("a.aggcombinefn") + `,
			` + aggregateFunctionName("a.aggserialfn") + `,
			` + aggregateFunctionName("a.aggdeserialfn") + `,
			a.agginitval,
			` + aggregateFunctionName("a.aggmtransfn") + `,
			` + aggregateFunctionName("a.aggminvtransfn") + `,
			CASE WHEN a.aggmtranstype = 0 THEN '' ELSE format_type(a.aggmtranstype, NULL) END, ` + bareTypeSchemaExpr("a.aggmtranstype") + `, a.aggmtransspace,
			` + aggregateFunctionName("a.aggmfinalfn") + `, a.aggmfinalextra, a.aggmfinalmodify::text,
			a.aggminitval,
			COALESCE((SELECT quote_ident(opn.nspname) || '.' || op.oprname
				FROM pg_operator op JOIN pg_namespace opn ON opn.oid = op.oprnamespace WHERE op.oid = a.aggsortop), ''),
			p.proparallel::text, a.aggkind::text,
			COALESCE(obj_description(p.oid, 'pg_proc'), '')
		FROM pg_aggregate a
		JOIN pg_proc p ON p.oid = a.aggfnoid
		JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = $1
		AND NOT EXISTS (
			SELECT 1 FROM pg_depend d
			WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e'
		)
		ORDER BY p.proname, 3`
	rows, err := r.catalogQuery(ctx, query, schemaName, r.referenceSchema())
	if err != nil {
		return fmt.Errorf("failed to query aggregates for schema %s: %w", schemaName, err)
	}
	defer rows.Close()
	for rows.Next() {
		var row aggregateRow
		if err := rows.Scan(row.targets()...); err != nil {
			return fmt.Errorf("failed to scan an aggregate of schema %s: %w", schemaName, err)
		}
		object, err := pgaggregate.ObservedObject(r.outputSchema(row.schema), row.name, r.observedAggregate(row))
		if err != nil {
			return fmt.Errorf("read aggregate %s: %w", tableref.CanonicalExact(row.schema, row.name), err)
		}
		if database.FeatureObjects, err = database.FeatureObjects.With(object); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read aggregates for schema %s: %w", schemaName, err)
	}
	return nil
}

// readAggregateFunctions records each function of schemaName that an aggregate
// of the user's calls, in whatever schema the aggregate is; see
// [catalog.Database.RoutineUses].
func (r *Reader) readAggregateFunctions(ctx context.Context, database *catalog.Database, schemaName string) error {
	const query = `
		SELECT DISTINCT n.nspname, f.proname, pg_get_function_identity_arguments(f.oid),
			an.nspname, p.proname, pg_get_function_arguments(p.oid)
		FROM pg_aggregate a
		CROSS JOIN LATERAL unnest(ARRAY[a.aggtransfn::oid, a.aggfinalfn::oid, a.aggcombinefn::oid, a.aggserialfn::oid,
			a.aggdeserialfn::oid, a.aggmtransfn::oid, a.aggminvtransfn::oid, a.aggmfinalfn::oid]) used(oid)
		JOIN pg_proc f ON f.oid = used.oid
		JOIN pg_namespace n ON n.oid = f.pronamespace
		JOIN pg_proc p ON p.oid = a.aggfnoid
		JOIN pg_namespace an ON an.oid = p.pronamespace
		WHERE n.nspname = $1 AND an.nspname <> 'pg_catalog'
		ORDER BY 2, 3, 4, 5, 6`
	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return fmt.Errorf("failed to query the functions aggregates call for schema %s: %w", schemaName, err)
	}
	defer rows.Close()
	for rows.Next() {
		var use catalog.RoutineUse
		var schema, aggregateSchema, aggregate, arguments string
		if err := rows.Scan(&schema, &use.Name, &use.Arguments, &aggregateSchema, &aggregate, &arguments); err != nil {
			return fmt.Errorf("failed to scan a function an aggregate calls for schema %s: %w", schemaName, err)
		}
		// An aggregate outside the read keeps its schema, which an unscoped
		// read records for no object of its own.
		caller := pgaggregate.Ref(r.referencedSchema(aggregateSchema), aggregate, arguments)
		use.Schema, use.Label = r.outputSchema(schema), "aggregate "+pgaggregate.Name(caller)
		caller.Kind = objectidentity.KindFunction
		use.By = caller
		database.RoutineUses = append(database.RoutineUses, use)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read the functions aggregates call for schema %s: %w", schemaName, err)
	}
	return nil
}

// aggregateRow is one row of the aggregate query.
type aggregateRow struct {
	schema, name                  string
	observed                      pgaggregate.Observed
	stateSchema, movingSchema     string
	modify, movingModify          string
	initial, movingInitial        sql.NullString
	sortOperator, parallel, class string
}

func (a *aggregateRow) targets() []any {
	d := &a.observed.Definition
	return []any{
		&a.schema, &a.name, &d.Arguments, &a.observed.ResultType,
		&d.StateFunc, &d.StateType, &a.stateSchema, &d.StateSize,
		&d.FinalFunc, &d.FinalFuncExtra, &a.modify,
		&d.CombineFunc, &d.SerialFunc, &d.DeserialFunc, &a.initial,
		&d.MovingStateFunc, &d.MovingInverseFunc, &d.MovingStateType, &a.movingSchema, &d.MovingStateSize,
		&d.MovingFinalFunc, &d.MovingFinalFuncExtra, &a.movingModify, &a.movingInitial,
		&a.sortOperator, &a.parallel, &a.class, &a.observed.Comment,
	}
}

// finalModifies and parallels spell the codes of pg_aggregate.aggfinalmodify
// and pg_proc.proparallel. The default of PARALLEL is left out.
var (
	finalModifies = map[string]string{"r": pgaggregate.ReadOnly, "s": pgaggregate.Shareable, "w": pgaggregate.ReadWrite}
	parallels     = map[string]string{"s": pgaggregate.Safe, "r": pgaggregate.Restricted}
)

// observedAggregate is the aggregate a row describes. What the final function
// does to the state is recorded where it is not the default of the form, which
// is READ_WRITE for an ordered-set aggregate.
func (r *Reader) observedAggregate(row aggregateRow) *pgaggregate.Observed {
	observed := row.observed
	observed.StateType = r.namedType(row.stateSchema, observed.StateType)
	if observed.MovingStateType != "" {
		observed.MovingStateType = r.namedType(row.movingSchema, observed.MovingStateType)
	}
	observed.Hypothetical = row.class == "h"
	standard := pgaggregate.ReadOnly
	if row.class != "n" {
		standard = pgaggregate.ReadWrite
	}
	if modify := finalModifies[row.modify]; observed.FinalFunc != "" && modify != standard {
		observed.FinalFuncModify = modify
	}
	if modify := finalModifies[row.movingModify]; observed.MovingFinalFunc != "" && modify != standard {
		observed.MovingFinalFuncModify = modify
	}
	if row.initial.Valid {
		observed.InitialValue = &row.initial.String
	}
	if row.movingInitial.Valid {
		observed.MovingInitialValue = &row.movingInitial.String
	}
	observed.SortOperator, observed.Parallel = row.sortOperator, parallels[row.parallel]
	return &observed
}
