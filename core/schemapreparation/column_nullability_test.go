package schemapreparation_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemapreparation"
)

// TestAcceptColumnNullability_HappyPath accepts a nullability for a declared
// column and keeps its own copy of it, while the source and the declaration
// keep theirs.
func TestAcceptColumnNullability_HappyPath(t *testing.T) {
	c := qt.New(t)
	request, result := collationsRequest()
	result.Tables[0].ColumnNullability = map[string]bool{"code": true}

	capture, err := schemapreparation.Accept(request, result)

	c.Assert(err, qt.IsNil)
	c.Assert(capture.Prepared[0].ColumnNullability, qt.DeepEquals, map[string]bool{"code": true})
	c.Assert(capture.Source[0].ColumnNullability, qt.IsNil)
	c.Assert(capture.Prepared[0].Desired.Fields[1].Nullable, qt.IsFalse)
	result.Tables[0].ColumnNullability["code"] = false
	c.Assert(capture.Prepared[0].ColumnNullability["code"], qt.IsTrue)
	clone := capture.Clone()
	clone.Prepared[0].ColumnNullability["code"] = false
	c.Assert(capture.Prepared[0].ColumnNullability["code"], qt.IsTrue)
}

func TestAcceptColumnNullability_FailurePath(t *testing.T) {
	for _, row := range []struct {
		name        string
		wantErr     string
		nullability map[string]bool
		stated      map[string]bool
	}{
		{name: "a column the table does not declare", wantErr: `.*nullability for undeclared column "other"`,
			nullability: map[string]bool{"other": true}},
		{name: "an input that already states nullability", wantErr: `.*preparation input already states column nullability`,
			nullability: map[string]bool{"code": true}, stated: map[string]bool{"code": true}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			request, result := collationsRequest()
			result.Tables[0].ColumnNullability = row.nullability
			request.Tables[0].ColumnNullability = row.stated

			capture, err := schemapreparation.Accept(request, result)

			c.Assert(err, qt.ErrorIs, schemapreparation.ErrInvalid)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(capture, qt.DeepEquals, schemapreparation.Capture{})
		})
	}
}
