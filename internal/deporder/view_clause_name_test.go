package deporder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/deporder"
)

func TestViewOrderingResolvesClauseWordsInRelationPositions(t *testing.T) {
	tests := []struct {
		dialect, name, reader string
	}{
		{"postgres", "settings", "SELECT id FROM settings WHERE active"},
		{"mysql", "settings", "SELECT id FROM settings WHERE active"},
		{"postgres", "format", "SELECT t.id FROM t JOIN format f ON t.id = f.id"},
		{"postgres", "start", "SELECT t.id FROM t, start"},
		{"postgres", "apply", "SELECT id FROM apply"},
		{"postgres", "format", "SELECT id FROM (SELECT id FROM format) AS q"},
		{"postgres", "settings", "SELECT id FROM ONLY (settings)"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name+"/"+test.reader, func(t *testing.T) {
			c := qt.New(t)
			consumer := deporder.ViewLike{Name: "consumer", Body: test.reader}
			source := deporder.ViewLike{Name: test.name, Body: "SELECT id, active FROM t"}
			c.Assert(deporder.ViewLikesForCreateForDialect([]deporder.ViewLike{consumer, source}, test.dialect),
				qt.DeepEquals, []deporder.ViewLike{source, consumer})
			c.Assert(deporder.ViewLikesForDropForDialect([]deporder.ViewLike{source, consumer}, test.dialect),
				qt.DeepEquals, []deporder.ViewLike{consumer, source})
		})
	}
}
