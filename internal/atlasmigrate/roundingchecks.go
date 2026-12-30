package atlasmigrate

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/migrationwrite"

	"ptah.run/core/difftypes"
	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
)

// writeRoundingChecks writes the `-- +ptah check` lines that refuse a file
// while a row holds a value a column type change of diff rounds or cuts
// ([roundingcheck.Checked]), as a file `ptah migrations generate` writes
// carries them. `migrate apply` evaluates them on the database the file runs
// on, which is the only database whose rows matter: the dev database this verb
// compares on holds none. Each check heads the file whose statement converts
// its column ([roundingscan.Converts]), where the migrator holds the table
// between the read and the conversion; a change no statement reads as
// converting heads the first file, which runs before every other.
//
// The caller selects it ([DiffOptions.WriteRoundingChecks]) from its
// compatibility policy: the community binary writes no check, and strict mode
// refuses one in a migration it runs. atlas.sum hashes the file as written,
// check included.
//
// A plan that allows the rounding ([atlasschema.DiffPolicy.AllowValueRounding])
// gets the note that no check reads the rows in place of each check. A change
// whose check cannot be written refuses the file and names the request for the
// note.
//
// Every layout carries the check. Measured on PostgreSQL 19, `migrate apply`
// reads it and refuses the file over a row it would round in a goose,
// golang-migrate, Flyway, dbmate or Liquibase directory, as in an Atlas one;
// without it, the same apply rounds 1.234 to 1.2 and exits 0. The tool that
// owns a foreign layout reads the check as a comment, and the comment above it
// names the column and what the change does to it. SQL carries the block ahead
// of its first statement, and Checks holds it for the Liquibase layout, which
// composes its file from the statements.
func writeRoundingChecks(
	dialect string,
	diff *difftypes.SchemaDiff,
	opts DiffOptions,
	contents []migrationwrite.MigrationFileContent,
) ([]migrationwrite.MigrationFileContent, error) {
	if !opts.WriteRoundingChecks || len(contents) == 0 {
		return contents, nil
	}
	changes := roundingscan.Changes(diff, dialect)
	if len(changes) == 0 {
		return contents, nil
	}
	if !opts.Qualifier.IsZero() {
		for i := range changes {
			if ref, parsed := tableref.Parse(changes[i].Table); parsed {
				changes[i].Table = tableref.Canonical(opts.Qualifier.Name(), ref.Name)
			}
		}
	}
	placed := make([][]roundingscan.Change, len(contents))
	for _, change := range changes {
		at := max(slices.IndexFunc(contents, func(content migrationwrite.MigrationFileContent) bool {
			return slices.ContainsFunc(content.Statements, func(statement migrationwrite.Statement) bool {
				return roundingscan.Converts(dialect, statement.SQL, change)
			})
		}), 0)
		placed[at] = append(placed[at], change)
	}
	for i, held := range placed {
		if len(held) == 0 {
			continue
		}
		block := roundingcheck.Allowed(dialect, held)
		if !opts.Policy.AllowValueRounding {
			checked, err := roundingcheck.Checked(dialect, held)
			if err != nil {
				return nil, fmt.Errorf("%w%s", err, roundingAdvice(opts.Policy.ValueRoundingRequest))
			}
			block = checked
		}
		contents[i].SQL = withPreamble(contents[i].SQL, block)
		contents[i].Checks = block
	}
	return contents, nil
}

// withPreamble is sql with block and a blank line before its first statement.
// A file that opens with `-- atlas:txmode none` keeps the directive first,
// where the community binary reads it.
func withPreamble(sql, block string) string {
	header := migrationwrite.AtlasTxModeNoneDirective + "\n\n"
	if body, found := strings.CutPrefix(sql, header); found {
		return header + block + "\n" + body
	}
	return block + "\n" + sql
}

// roundingAdvice is how a refusal to write a check names the request for the
// note in place of it, and empty where the caller names no request.
func roundingAdvice(request string) string {
	if request == "" {
		return ""
	}
	return "; ask for the change with " + request +
		" to write the file with a note that no check reads the rows"
}
