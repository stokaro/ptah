package pgaggregatesource_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// declaration is one aggregate as a document declares it: its name with its
// argument types, and its value without the Go struct.
type declaration struct {
	Name    string
	Value   pgaggregate.Desired
	Targets []string
}

func declarations(c *qt.C, db schemamodel.Database) []declaration {
	c.Helper()
	var result []declaration
	for _, object := range must.Must(db.FeatureObjects.All()) {
		value, ok := object.Value.(*pgaggregate.Desired)
		c.Assert(ok, qt.IsTrue)
		value = value.Copy()
		value.StructName = ""
		result = append(result, declaration{Name: pgaggregate.Name(object.Ref), Value: *value, Targets: object.Targets})
	}
	return result
}

func fromSQL(ctx context.Context, text string) (schemamodel.Database, error) {
	db, _, err := sqlschema.ReadWith(ctx, []byte(text), "postgres", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	return db, err
}

func fromHCL(ctx context.Context, text string) (schemamodel.Database, error) {
	db, err := atlashcl.ParseWithOptions(ctx, []byte(text), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	if db == nil {
		return schemamodel.Database{}, err
	}
	return *db, err
}

func fromYAML(ctx context.Context, text string) (schemamodel.Database, error) {
	db, err := yamlschema.Parse(ctx, builtintest.Runtime().YAML(), []byte(text))
	if db == nil {
		return schemamodel.Database{}, err
	}
	return *db, err
}

func fromGo(_ context.Context, directive string) (schemamodel.Database, error) {
	return goschema.ParseSource(builtintest.Annotations(), "models.go", "package models\n\n"+directive+"\ntype Aggregates struct{}\n")
}

// Every format declares the same aggregate, option by option, so a document
// says as much in one as in another.
func TestFormats_DeclareTheSameAggregate(t *testing.T) {
	targets := []string{"postgres", "yugabytedb"}
	for _, test := range []struct {
		name, sql, hcl, yaml, directive string
		want                            declaration
	}{
		{
			name: "every option of a plain aggregate",
			sql: `CREATE AGGREGATE app.sumsq(x double precision) (SFUNC = app.add_square, STYPE = internal, SSPACE = 64,
  FINALFUNC = app.finish, FINALFUNC_EXTRA, FINALFUNC_MODIFY = SHAREABLE, COMBINEFUNC = app.join_states,
  SERIALFUNC = app.write_state, DESERIALFUNC = app.read_state, INITCOND = '0', MSFUNC = app.add_square, MINVFUNC = app.take_square,
  MSTYPE = double precision, MSSPACE = -32, MFINALFUNC = app.finish_moving, MFINALFUNC_EXTRA, MFINALFUNC_MODIFY = READ_WRITE,
  MINITCOND = '', SORTOP = >, PARALLEL = SAFE);
COMMENT ON AGGREGATE app.sumsq(double precision) IS 'sum of squares';`,
			hcl: `schema "app" {}
function "add_square" {
  schema = schema.app
  lang   = SQL
  return = double_precision
  as     = "SELECT 1"
}
aggregate "sumsq" {
  schema                   = schema.app
  state_func               = function.add_square
  state_type               = internal
  state_size               = 64
  final_func               = "app.finish"
  final_func_extra         = true
  final_func_modify        = "shareable"
  combine_func             = "app.join_states"
  serial_func              = "app.write_state"
  deserial_func            = "app.read_state"
  initial_value            = "0"
  moving_state_func        = function.add_square
  moving_inverse_func      = "app.take_square"
  moving_state_type        = sql("double precision")
  moving_state_size        = -32
  moving_final_func        = "app.finish_moving"
  moving_final_func_extra  = true
  moving_final_func_modify = READ_WRITE
  moving_initial_value     = ""
  sort_operator            = ">"
  parallel                 = SAFE
  comment                  = "sum of squares"
  arg "x" {
    type = sql("double precision")
  }
}`,
			yaml: `aggregates:
  sumsq:
    schema: app
    params: x double precision
    state_func: app.add_square
    state_type: internal
    state_size: 64
    final_func: app.finish
    final_func_extra: true
    final_func_modify: shareable
    combine_func: app.join_states
    serial_func: app.write_state
    deserial_func: app.read_state
    initial_value: "0"
    moving_state_func: app.add_square
    moving_inverse_func: app.take_square
    moving_state_type: double precision
    moving_state_size: -32
    moving_final_func: app.finish_moving
    moving_final_func_extra: true
    moving_final_func_modify: READ_WRITE
    moving_initial_value: ""
    sort_operator: ">"
    parallel: safe
    comment: sum of squares
`,
			directive: `//ptah:schema:aggregate name="sumsq" schema="app" params="x double precision" state_func="app.add_square" state_type="internal" state_size="64" final_func="app.finish" final_func_extra final_func_modify="SHAREABLE" combine_func="app.join_states" serial_func="app.write_state" deserial_func="app.read_state" initial_value="0" moving_state_func="app.add_square" moving_inverse_func="app.take_square" moving_state_type="double precision" moving_state_size="-32" moving_final_func="app.finish_moving" moving_final_func_extra moving_final_func_modify="READ_WRITE" moving_initial_value="" sort_operator=">" parallel="SAFE" comment="sum of squares"`,
			want: declaration{Name: "app.sumsq(double precision)", Targets: targets, Value: pgaggregate.Desired{
				Definition: pgaggregate.Definition{
					Arguments: "x double precision", StateFunc: "app.add_square", StateType: "internal", StateSize: 64,
					FinalFunc: "app.finish", FinalFuncExtra: true, FinalFuncModify: pgaggregate.Shareable, CombineFunc: "app.join_states",
					SerialFunc: "app.write_state", DeserialFunc: "app.read_state", InitialValue: new("0"),
					MovingStateFunc: "app.add_square", MovingInverseFunc: "app.take_square", MovingStateType: "double precision", MovingStateSize: -32,
					MovingFinalFunc: "app.finish_moving", MovingFinalFuncExtra: true, MovingFinalFuncModify: pgaggregate.ReadWrite, MovingInitialValue: new(""),
					SortOperator: ">", Parallel: pgaggregate.Safe,
				},
				Comment: "sum of squares",
			}},
		},
		{
			name: "a hypothetical-set aggregate",
			sql: `CREATE AGGREGATE place(VARIADIC "any" ORDER BY VARIADIC "any") (SFUNC = ordered_set_transition_multi, STYPE = internal,
  FINALFUNC = rank_final, FINALFUNC_EXTRA, HYPOTHETICAL);`,
			hcl: `schema "public" {}
aggregate "place" {
  state_func       = "ordered_set_transition_multi"
  state_type       = internal
  final_func       = "rank_final"
  final_func_extra = true
  hypothetical     = true
  arg {
    type = sql("\"any\"")
    mode = VARIADIC
  }
  order_by {
    type = sql("\"any\"")
    mode = VARIADIC
  }
}`,
			yaml: `aggregates:
  place:
    params: VARIADIC "any" ORDER BY VARIADIC "any"
    state_func: ordered_set_transition_multi
    state_type: internal
    final_func: rank_final
    final_func_extra: true
    hypothetical: true
`,
			directive: `//ptah:schema:aggregate name="place" params="VARIADIC \"any\" ORDER BY VARIADIC \"any\"" state_func="ordered_set_transition_multi" state_type="internal" final_func="rank_final" final_func_extra hypothetical`,
			want: declaration{Name: `place("any")`, Targets: targets, Value: pgaggregate.Desired{Definition: pgaggregate.Definition{
				Arguments: `VARIADIC "any" ORDER BY VARIADIC "any"`, StateFunc: "ordered_set_transition_multi", StateType: "internal",
				FinalFunc: "rank_final", FinalFuncExtra: true, Hypothetical: true,
			}}},
		},
		{
			name: "names and types in quotes, and the mode IN",
			sql:  `CREATE AGGREGATE pick("My X" IN "My T", IN y int, "double precision") (SFUNC = f, STYPE = "My T");`,
			hcl: `schema "public" {}
aggregate "pick" {
  state_func = "f"
  state_type = sql("\"My T\"")
  arg "My X" {
    type = sql("\"My T\"")
  }
  arg "y" {
    type = int
  }
  arg {
    type = sql("\"double precision\"")
  }
}`,
			yaml: `aggregates:
  pick: {params: '"My X" "My T", y int, "double precision"', state_func: f, state_type: '"My T"'}
`,
			directive: `//ptah:schema:aggregate name="pick" params="IN \"My X\" \"My T\", y int, \"double precision\"" state_func="f" state_type="\"My T\""`,
			want: declaration{Name: `pick("My T", integer, "double precision")`, Targets: targets, Value: pgaggregate.Desired{Definition: pgaggregate.Definition{
				Arguments: `"My X" "My T", y int, "double precision"`, StateFunc: "f", StateType: `"My T"`,
			}}},
		},
		{
			name: "an aggregate over no argument",
			sql:  `CREATE AGGREGATE rows_seen(*) (SFUNC = int8inc, STYPE = bigint, INITCOND = '0');`,
			hcl: `schema "public" {}
aggregate "rows_seen" {
  state_func    = "int8inc"
  state_type    = bigint
  initial_value = "0"
}`,
			yaml: `aggregates:
  rows_seen: {params: "*", state_func: int8inc, state_type: bigint, initial_value: 0}
`,
			directive: `//ptah:schema:aggregate name="rows_seen" state_func="int8inc" state_type="bigint" initial_value="0"`,
			want: declaration{Name: "rows_seen(*)", Targets: targets, Value: pgaggregate.Desired{Definition: pgaggregate.Definition{
				StateFunc: "int8inc", StateType: "bigint", InitialValue: new("0"),
			}}},
		},
	} {
		for _, format := range []struct {
			name, text string
			read       func(context.Context, string) (schemamodel.Database, error)
		}{{"sql", test.sql, fromSQL}, {"hcl", test.hcl, fromHCL}, {"yaml", test.yaml, fromYAML}, {"go", test.directive, fromGo}} {
			t.Run(test.name+"/"+format.name, func(t *testing.T) {
				c := qt.New(t)

				db, err := format.read(c.Context(), format.text)

				c.Assert(err, qt.IsNil)
				c.Assert(declarations(c, db), qt.DeepEquals, []declaration{test.want})
				c.Assert(db.FeatureCoverage.Lookup(pgaggregate.Kind, pgaggregate.Ref("", "other", "integer")).State, qt.Equals, schemaext.Complete)
			})
		}
	}
}

// Each format refuses the value the model cannot hold, and names the option.
func TestFormats_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, text, want string
		read             func(context.Context, string) (schemamodel.Database, error)
	}{
		{"a YAML option without a value", "aggregates:\n  a: {state_func: f, state_type:}\n", `.*state_type.*`, fromYAML},
		{"an unknown YAML option", "aggregates:\n  a: {state_func: f, state_type: int, sfunc: f}\n", `.*sfunc.*`, fromYAML},
		{"a size that is no number", "aggregates:\n  a: {state_func: f, state_type: int, state_size: big}\n", `.*state_size is a number of bytes, not "big".*`, fromYAML},
		{"an unknown word", `//ptah:schema:aggregate name="a" state_func="f" state_type="int" parallel="MAYBE"`, `.*(?i:parallel).*MAYBE.*`, fromGo},
		{"no state type", `//ptah:schema:aggregate name="a" state_func="f"`, `.*state_type.*`, fromGo},
		{"an unknown HCL mode", "schema \"public\" {}\naggregate \"a\" {\n  state_func = \"f\"\n  state_type = int\n  arg {\n    type = int\n    mode = OUT\n  }\n}", `.*OUT.*`, fromHCL},
		{"an argument that returns a value", "CREATE AGGREGATE a(x INOUT int) (SFUNC = f, STYPE = int);", `.*argument x INOUT int of an aggregate cannot have the mode INOUT.*`, fromSQL},
		{"an unknown SQL option", "CREATE AGGREGATE a(int) (SFUNC = f, STYPE = int, SPEED = 3);", `.*(?i:speed).*`, fromSQL},
		{"an option stated twice", "CREATE AGGREGATE a(int) (SFUNC = f, STYPE = int, SFUNC = g);", `.*SFUNC.*`, fromSQL},
		{"a comment on an aggregate nobody declares", "COMMENT ON AGGREGATE a(int) IS 'x';", `.*names an aggregate this schema does not declare.*`, fromSQL},
		{"one aggregate created twice", "CREATE AGGREGATE a(int) (SFUNC = f, STYPE = int);\nCREATE AGGREGATE a(integer) (SFUNC = g, STYPE = int);", `.*line 2, column 1: .*conflicting aggregate definitions.*`, fromSQL},
		{"a name along a path of two schemas", "CREATE SCHEMA a;\nCREATE SCHEMA b;\nSET search_path TO a, b;\nCREATE AGGREGATE total(int) (SFUNC = f, STYPE = int);", `.*line 4, column 30: .*more than one schema.*`, fromSQL},
		{"the inverse half without its state", "CREATE AGGREGATE a(int) (SFUNC = f, STYPE = int, MINVFUNC = g);", `.*(?i:moving|MSFUNC|MINVFUNC).*`, fromSQL},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := test.read(c.Context(), test.text)
			c.Assert(err, qt.ErrorMatches, `(?s)`+test.want)
		})
	}
}

// After a SET search_path a name of one part names an object of that schema, as
// the server binds it when the statement runs, and a built-in name does not.
func TestSQL_SearchPath(t *testing.T) {
	c := qt.New(t)

	db, err := fromSQL(c.Context(), `CREATE SCHEMA app;
SET search_path TO app;
CREATE AGGREGATE a(x mood, other.kind) (SFUNC = f, STYPE = mood[], FINALFUNC = array_length, SORTOP = <<<);
COMMENT ON AGGREGATE a(mood, other.kind) IS 'found';
CREATE AGGREGATE b(double precision) (SFUNC = "float8pl", STYPE = numeric(10, 2), SORTOP = >);`)

	c.Assert(err, qt.IsNil)
	c.Assert(declarations(c, db), qt.DeepEquals, []declaration{
		{Name: "app.a(app.mood, other.kind)", Targets: pgaggregate.Targets(), Value: pgaggregate.Desired{Comment: "found", Definition: pgaggregate.Definition{
			Arguments: "x app.mood, other.kind", StateFunc: "app.f", StateType: "app.mood[]", FinalFunc: "array_length", SortOperator: "app.<<<"}}},
		{Name: "app.b(double precision)", Targets: pgaggregate.Targets(), Value: pgaggregate.Desired{Definition: pgaggregate.Definition{
			Arguments: "double precision", StateFunc: `"float8pl"`, StateType: "numeric(10, 2)", SortOperator: ">"}}},
	})
}

// A later CREATE OR REPLACE AGGREGATE changes the declared aggregate and keeps
// its comment, as the server does, and the old form of the statement names its
// argument with BASETYPE.
func TestSQL_ReplaceAndOldForm(t *testing.T) {
	c := qt.New(t)

	db, err := fromSQL(c.Context(), `CREATE AGGREGATE a(int) (SFUNC = int4pl, STYPE = int);
COMMENT ON AGGREGATE a(int) IS 'kept';
CREATE OR REPLACE AGGREGATE a(integer) (SFUNC = int4mi, STYPE = int);
CREATE AGGREGATE b (BASETYPE = int, SFUNC1 = int4pl, STYPE1 = int, INITCOND1 = '0');
ALTER AGGREGATE a(int) OWNER TO somebody;`)

	c.Assert(err, qt.IsNil)
	c.Assert(declarations(c, db), qt.DeepEquals, []declaration{
		{Name: "a(integer)", Targets: pgaggregate.Targets(), Value: pgaggregate.Desired{Comment: "kept",
			Definition: pgaggregate.Definition{Arguments: "integer", StateFunc: "int4mi", StateType: "int"}}},
		{Name: "b(integer)", Targets: pgaggregate.Targets(), Value: pgaggregate.Desired{
			Definition: pgaggregate.Definition{Arguments: "int", StateFunc: "int4pl", StateType: "int", InitialValue: new("0")}}},
	})
}
