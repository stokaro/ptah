package protobufrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/protobufrender"
)

func TestNumberingAdditiveChangeAllocatesAboveTheMaximum(t *testing.T) {
	c := qt.New(t)

	baseline := mustRender(c, oneTable(
		column("id", "BIGINT"),
		column("sku", "TEXT"),
	), baseOptions())

	// The new column is declared first in the source; it must still take the
	// next free number rather than displacing anything.
	grown := mustRenderText(c, oneTable(
		column("added", "TEXT"),
		column("id", "BIGINT"),
		column("sku", "TEXT"),
	), withPrevious(baseline.Data))

	c.Assert(section(grown, "message Thing {"), qt.Equals,
		"message Thing {\n  int64 id = 1;\n  string sku = 2;\n  string added = 3;\n}")
}

func TestNumberingRemovedFieldReservesNumberAndName(t *testing.T) {
	c := qt.New(t)

	baseline := mustRender(c, oneTable(
		column("id", "BIGINT"),
		column("sku", "TEXT"),
		column("name", "TEXT"),
	), baseOptions())

	shrunk := mustRenderText(c, oneTable(
		column("id", "BIGINT"),
		column("name", "TEXT"),
	), withRetiredFields(baseline.Data))

	// Reserving the name as well as the number is what keeps the export clean
	// under buf breaking WIRE_JSON.
	c.Assert(section(shrunk, "message Thing {"), qt.Equals,
		"message Thing {\n  int64 id = 1;\n  string name = 3;\n\n  reserved 2;\n  reserved sku;\n}")
}

func TestNumberingRemovedThenReAddedDoesNotReuseTheNumber(t *testing.T) {
	c := qt.New(t)

	full := oneTable(column("id", "BIGINT"), column("sku", "TEXT"))
	baseline := mustRender(c, full, baseOptions())

	shrunk := mustRender(c, oneTable(column("id", "BIGINT")), withRetiredFields(baseline.Data))
	c.Assert(string(shrunk.Data), qt.Contains, "  reserved 2;\n  reserved sku;\n")

	// Bringing the column back is a name reuse, so it needs the release policy;
	// the retired number 2 is gone for good and 3 is allocated instead.
	opts := withRetiredFields(shrunk.Data)
	opts.OnNameReuse = releasePolicy
	readded := mustRenderText(c, full, opts)

	c.Assert(section(readded, "message Thing {"), qt.Equals,
		"message Thing {\n  int64 id = 1;\n  string sku = 3;\n\n  reserved 2;\n}")
}

func TestEnumRetirementRequiresPolicy(t *testing.T) {
	c := qt.New(t)
	baseline := mustRender(c, inlineEnumTable("new", "done"), baseOptions())
	_, err := protobufrender.Render(t.Context(), inlineEnumTable("new", "complete"), withPrevious(baseline.Data))
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "ThingState")
	c.Assert(err.Error(), qt.Contains, "THING_STATE_DONE")
	c.Assert(err.Error(), qt.Contains, "--proto-on-field-removal=reserve")
}

func TestInlineEnumsInSeparateSchemas(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "A", Name: "users", Schema: "a"}, {StructName: "B", Name: "users", Schema: "b"}},
		Fields: []schemamodel.Field{
			{StructName: "A", Name: "status", Type: "VARCHAR(10)", Enum: []string{"x", "y"}},
			{StructName: "B", Name: "status", Type: "VARCHAR(10)", Enum: []string{"z", "w"}},
		},
	}
	output := mustRenderText(c, db, baseOptions())
	c.Assert(output, qt.Contains, "AUserStatus status = 1;")
	c.Assert(output, qt.Contains, "BUserStatus status = 1;")
	c.Assert(output, qt.Contains, "A_USER_STATUS_X = 1;")
	c.Assert(output, qt.Contains, "B_USER_STATUS_Z = 1;")
}

func TestNumberingRemovedEnumValueReservesNumberAndName(t *testing.T) {
	c := qt.New(t)

	baseline := mustRender(c, inlineEnumTable("new", "done"), baseOptions())

	result := mustRender(c, inlineEnumTable("new"), withRetiredFields(baseline.Data))
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Message, qt.Contains, "THING_STATE_DONE")
	c.Assert(result.Diagnostics[0].Message, qt.Contains, "ThingState")
	shrunk := string(result.Data)
	c.Assert(section(shrunk, "enum ThingState {"), qt.Equals,
		"enum ThingState {\n"+
			"  THING_STATE_UNSPECIFIED = 0;\n"+
			"  THING_STATE_NEW = 1;\n"+
			"\n"+
			"  reserved 2;\n"+
			"  reserved THING_STATE_DONE;\n"+
			"}")
}

func TestNumberingSkipsTheProtobufImplementationRange(t *testing.T) {
	c := qt.New(t)

	// 19000..19999 is reserved by protoc itself, so a type whose maximum sits
	// immediately below it must jump the whole block.
	previous := previousExport("message Thing {\n  int64 id = 18999;\n}\n")

	grown := mustRenderText(c, oneTable(
		column("id", "BIGINT"),
		column("extra", "TEXT"),
	), withPrevious(previous))

	c.Assert(section(grown, "message Thing {"), qt.Equals,
		"message Thing {\n  int64 id = 18999;\n  string extra = 20000;\n}")
}

func TestNumberingSkipsTheImplementationRangeForEnums(t *testing.T) {
	c := qt.New(t)

	previous := previousExport(
		"message Thing {\n  ThingState state = 1;\n}\n\n" +
			"enum ThingState {\n  THING_STATE_UNSPECIFIED = 0;\n  THING_STATE_NEW = 18999;\n}\n")

	grown := mustRenderText(c, inlineEnumTable("new", "done"), withPrevious(previous))
	c.Assert(section(grown, "enum ThingState {"), qt.Equals,
		"enum ThingState {\n"+
			"  THING_STATE_UNSPECIFIED = 0;\n"+
			"  THING_STATE_NEW = 18999;\n"+
			"  THING_STATE_DONE = 20000;\n"+
			"}")
}

func TestNumberingRefusesToAllocatePastTheMaximum(t *testing.T) {
	c := qt.New(t)

	// 536870911 is the largest legal field number, so nothing is left.
	previous := previousExport("message Thing {\n  int64 id = 536870911;\n}\n")

	message := mustFail(c, oneTable(
		column("id", "BIGINT"),
		column("extra", "TEXT"),
	), withPrevious(previous))

	c.Assert(message, qt.Equals, `message "Thing" has exhausted the protobuf field number space`)
}

func TestNumberingCountsReservedNumbersAsUsed(t *testing.T) {
	c := qt.New(t)

	// The gap left by a retired field is never filled: allocation must exceed
	// every number the type has ever held, reserved ones included.
	previous := previousExport(
		"message Thing {\n  int64 id = 1;\n\n  reserved 2 to 7;\n  reserved sku, name;\n}\n")

	grown := mustRenderText(c, oneTable(
		column("id", "BIGINT"),
		column("extra", "TEXT"),
	), withPrevious(previous))

	c.Assert(section(grown, "message Thing {"), qt.Equals,
		"message Thing {\n  int64 id = 1;\n  string extra = 8;\n\n  reserved 2 to 7;\n  reserved name, sku;\n}")
}

func TestNumberingCollapsesContiguousReservedRuns(t *testing.T) {
	c := qt.New(t)

	baseline := mustRender(c, oneTable(
		column("a", "TEXT"),
		column("b", "TEXT"),
		column("c", "TEXT"),
		column("d", "TEXT"),
		column("e", "TEXT"),
	), baseOptions())

	shrunk := mustRenderText(c, oneTable(column("a", "TEXT"), column("e", "TEXT")), withRetiredFields(baseline.Data))
	c.Assert(section(shrunk, "message Thing {"), qt.Equals,
		"message Thing {\n  string a = 1;\n  string e = 5;\n\n  reserved 2 to 4;\n  reserved b, c, d;\n}")
}

// inlineEnumTable builds a single table whose "state" column carries an inline
// enum, producing the Protobuf enum ThingState.
func inlineEnumTable(values ...string) *schemamodel.Database {
	return oneTable(schemamodel.Field{Name: "state", Type: enumCarrierType, Enum: values})
}
