package migrator

import (
	"fmt"
	"regexp"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/revisiontext"
)

// recordedTextLimit is the longest text of a statement or of a failure, in
// bytes once escaped as a literal, that Ptah records. Two such texts fit a
// MySQL TEXT column (65535 bytes) each, and a statement that carries both and
// [recordedHashesLimit] stays below the 262144 bytes ClickHouse parses by
// default (max_query_size), where the driver writes bound values into it.
const recordedTextLimit = 32 * 1024

// recordedHashesLimit is the longest partial_hashes value, in bytes, that the
// Atlas layout records on an engine whose driver writes bound values into the
// statement.
const recordedHashesLimit = 128 * 1024

// recordedText is the text of a statement or of a failure as a revision row or
// the migration log records it: valid UTF-8, and at most [recordedTextLimit]
// bytes long. A longer text keeps its start and ends with how much of it is
// left out. An engine accepts statements that its own columns, or the write
// that records them, cannot carry, and the record must not stop a migration
// the server runs. Nothing reads the text back as the statement: a run takes
// its statements from the file.
func recordedText(text string) string {
	return shortenedLiteral(revisiontext.ValidUTF8(text), recordedTextLimit)
}

// shortenedLiteral is text when it is at most limit bytes long as an escaped
// literal ([inlinedLiteralLength]), and otherwise as many of its leading
// characters as fit, with the number of bytes left out after them.
func shortenedLiteral(text string, limit int) string {
	if inlinedLiteralLength(text) <= limit {
		return text
	}
	length := inlinedLiteralLength("")
	for start, char := range text {
		length += inlinedLiteralLength(string(char)) - inlinedLiteralLength("")
		if length > limit {
			return fmt.Sprintf("%s... (%d more bytes)", text[:start], len(text)-start)
		}
	}
	return text
}

// shortenedText matches the end [shortenedLiteral] gives a text it cuts.
var shortenedText = regexp.MustCompile(`\.\.\. \(\d+ more bytes\)$`)

// isShortened reports whether a recorded text is cut.
func isShortened(text string) bool { return shortenedText.MatchString(text) }

// recordsHashes reports whether a write to table can carry the encoded
// partial_hashes: their length is limited only where the driver writes bound
// values into the statement.
func recordsHashes(table descriptor.RevisionTable, encoded []byte) bool {
	return table.QuerySizeLimit == "" || len(encoded) <= recordedHashesLimit
}
