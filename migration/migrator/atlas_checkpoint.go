package migrator

import (
	"fmt"
	"regexp"
	"strings"

	"ptah.run/migration/migrationfile"
)

// atlasCheckpointDirective is the file directive Atlas writes at the top of a
// checkpoint migration produced by `atlas migrate checkpoint`, and
// atlasCheckpointKey is the part of it that follows the comment opener.
const (
	atlasCheckpointKey       = "atlas:checkpoint"
	atlasCheckpointDirective = "-- " + atlasCheckpointKey
)

// AtlasCheckpointTxtarConflictError reports a migration file whose leading
// directive block declares both `-- atlas:checkpoint` and `-- atlas:txtar`.
// Measured Atlas checkpoints are plain single-statement-stream SQL files, so
// the combination has no measured semantics to mirror; executing either
// interpretation could silently run the wrong SQL, so the file is rejected.
type AtlasCheckpointTxtarConflictError struct {
	// Path is the migration file that declares both directives.
	Path string
}

func (e *AtlasCheckpointTxtarConflictError) Error() string {
	return fmt.Sprintf(
		"invalid Atlas migration %s: file declares both %s and %s directives; checkpoint semantics for txtar archives are undefined, split the file",
		e.Path, atlasCheckpointDirective, migrationfile.AtlasTxtarDirective,
	)
}

// atlasCheckpointFromSQL reports whether sql is an Atlas checkpoint migration:
// one of the lines of its leading comment block is the checkpoint directive.
// The block begins at the first line of the file and ends at the first line
// that is not a comment, so a blank line above the directive takes it out.
//
// Measured on the pinned community binary, which reads the same block:
//
//	line 1, blank line before the SQL             checkpoint
//	line 2 below a comment or another directive   checkpoint
//	below a blank line                            ordinary file
//	any line, SQL directly below the block        ordinary file
//
// Ptah marks the last shape as a checkpoint too, as it honors `-- atlas:txmode`
// there. Dropping a directive the author wrote replays the history the
// checkpoint replaces and then runs the checkpoint over it, and nothing says
// why. That binary also reads the key in the middle of a sentence. Ptah does
// not: a comment that mentions the directive is not one, and taking it for one
// skips the file on a database with a history.
//
// A file that declares both the checkpoint and the txtar directive is refused
// with an [AtlasCheckpointTxtarConflictError].
func atlasCheckpointFromSQL(path, sql string) (bool, error) {
	checkpoint, declared, txtar := false, false, false
	inBlock := true
	for line := range strings.Lines(sql) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			inBlock = false
			continue
		}
		if !strings.HasPrefix(trimmed, "--") || txtar && isTxtarSectionLine(trimmed) {
			break
		}
		if isAtlasCheckpointDirectiveLine(trimmed) {
			declared = true
			checkpoint = checkpoint || inBlock
		}
		txtar = txtar || trimmed == migrationfile.AtlasTxtarDirective
	}
	if declared && txtar {
		return false, &AtlasCheckpointTxtarConflictError{Path: path}
	}
	return checkpoint, nil
}

// checkpointComment is a line of a file's leading comment block that begins with
// the checkpoint directive and is not one, because more than a tag follows it.
// The zero value is a file without such a line.
type checkpointComment struct {
	line int
	text string
}

// checkpointCommentFromSQL returns the first such line of sql, the text of a file
// that is no checkpoint. The author may have meant it as the directive, and
// nothing in the run's result says that the history the file replaces is
// replayed ahead of it.
func checkpointCommentFromSQL(sql string) checkpointComment {
	number := 0
	for line := range strings.Lines(sql) {
		number++
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "--") {
			break
		}
		words := strings.Fields(strings.TrimPrefix(trimmed, "--"))
		if len(words) > 0 && words[0] == atlasCheckpointKey {
			return checkpointComment{line: number, text: trimmed}
		}
	}
	return checkpointComment{}
}

// isTxtarSectionLine reports whether a trimmed comment line opens a section of
// a txtar archive. What follows it is the section's content, which holds no
// directive of the file.
func isTxtarSectionLine(trimmed string) bool {
	return strings.HasPrefix(trimmed, "-- ") && strings.HasSuffix(trimmed, " --")
}

// isAtlasCheckpointDirectiveLine reports whether a trimmed comment line is the
// checkpoint directive, alone or with a tag after it. More words are a sentence
// that begins with the key, which marks nothing. The space after the comment
// opener is optional, as it is for that binary.
func isAtlasCheckpointDirectiveLine(trimmed string) bool {
	words := strings.Fields(strings.TrimPrefix(trimmed, "--"))
	if len(words) == 0 || words[0] != atlasCheckpointKey {
		return false
	}
	return len(words) == 1 || len(words) == 2 && atlasCheckpointTag.MatchString(words[1])
}

// atlasCheckpointTag is one word that names a checkpoint. It ends in a letter
// or a digit, which the last word of a sentence with its period does not.
var atlasCheckpointTag = regexp.MustCompile(`^[0-9A-Za-z](?:[0-9A-Za-z._+/-]*[0-9A-Za-z])?$`)
