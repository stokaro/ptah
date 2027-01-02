package schemacensus

import (
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgaggregate"
)

// ownedAggregateFixture declares an aggregate with every option a plain
// aggregate takes, so the census measures each one.
func ownedAggregateFixture() schemamodel.Database {
	return aggregateFixture(&pgaggregate.Desired{
		Definition: pgaggregate.Definition{
			Arguments: "x double precision", StateFunc: "app.add_square", StateType: "internal", StateSize: 64,
			FinalFunc: "app.finish", FinalFuncExtra: true, FinalFuncModify: pgaggregate.Shareable,
			CombineFunc: "app.join_states", SerialFunc: "app.write_state", DeserialFunc: "app.read_state", InitialValue: new("0"),
			MovingStateFunc: "app.add_square", MovingInverseFunc: "app.take_square", MovingStateType: "double precision", MovingStateSize: 32,
			MovingFinalFunc: "app.finish_moving", MovingFinalFuncExtra: true, MovingFinalFuncModify: pgaggregate.ReadWrite, MovingInitialValue: new("1"),
			SortOperator: ">", Parallel: pgaggregate.Safe,
		},
		Comment: "sum of squares", StructName: "T",
	})
}

// hypotheticalSetAggregateFixture declares the form the fixture above cannot
// hold: a hypothetical-set aggregate, which takes no moving mode and no sort
// operator.
func hypotheticalSetAggregateFixture() schemamodel.Database {
	return aggregateFixture(&pgaggregate.Desired{Definition: pgaggregate.Definition{
		Arguments: "VARIADIC \"any\" ORDER BY VARIADIC \"any\"", StateFunc: "ordered_set_transition_multi", StateType: "internal",
		FinalFunc: "rank_final", FinalFuncExtra: true, Hypothetical: true,
	}})
}

func aggregateFixture(declared *pgaggregate.Desired) schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(pgaggregate.DeclaredObject("app", "sumsq", declared, pgaggregate.Targets()))))
	db.FeatureCoverage = must.Must(pgaggregate.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}
