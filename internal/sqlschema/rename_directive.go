package sqlschema

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/ptahdirective"
)

// refuseRenameDirectives stops the schema reader from interpreting an
// unsupported rename directive as removal of the old table or column.
func refuseRenameDirectives(text, dialect string) error {
	const directive = "atlas:renamed_from"
	if !strings.Contains(text, directive) {
		return nil
	}
	for comment := range ptahdirective.LineComments(text, dialectlexer.Options(dialect)) {
		body := strings.TrimSpace(strings.TrimPrefix(comment.Text, "--"))
		name, _ := cutWord(body)
		if name == directive {
			return fmt.Errorf("%w: %s: %s requires an explicit rename migration",
				ptaherr.ErrUnsupportedFeature, directiveLocation("", text, comment.Start), directive)
		}
	}
	return nil
}
