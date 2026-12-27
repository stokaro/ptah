package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/migration/safety"
)

// TestColumnVerdicts_ATypeCreatedAgain pins the verdict of the conversion a plan
// writes for an enum it creates again. The type has the same name before and
// after, so neither the words nor the two types say that the statement writes
// the whole table. The node renders the release of the default too, which has
// no such verdict.
func TestColumnVerdicts_ATypeCreatedAgain(t *testing.T) {
	c := qt.New(t)
	column := ast.NewColumn("s", "public.st")
	column.Nullable = true
	nodes := []ast.Node{&ast.AlterTableNode{Name: "public.t", Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
		Column: column, PreviousType: "public.st", Changed: ast.ColumnProperties{Type: true}, HasChanged: true,
	}}}}

	got, err := safety.ColumnVerdicts(nodes, []int{0, 0}, []string{
		`ALTER TABLE "public"."t" ALTER COLUMN "s" DROP DEFAULT`,
		`ALTER TABLE "public"."t" ALTER COLUMN "s" TYPE public.st USING "s"::text::public.st`,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []safety.StatementAssessment{{}, {
		Severity: safety.Warning,
		Reason:   "the type is created again, so the statement writes every row of the table again and holds an ACCESS EXCLUSIVE lock",
	}})
}
