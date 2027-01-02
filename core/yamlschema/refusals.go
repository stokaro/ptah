package yamlschema

import (
	"fmt"
	"regexp"
	"strconv"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
)

// refuseAt returns the refusal of a document at node, whose text names the
// line of node in front of the reason.
func refuseAt(node *yaml.Node, format string, args ...any) error {
	reason := fmt.Errorf(format, args...)
	return docrefusal.At(ptaherr.ParseError{Line: node.Line, Column: node.Column, Err: reason},
		fmt.Sprintf("parse YAML schema: line %d: %v", node.Line, reason))
}

// decoderLine matches the line the YAML decoder opens a refusal with. It states
// the line nowhere else.
var decoderLine = regexp.MustCompile(`^yaml: (?:unmarshal errors:\n  )?line ([0-9]+): `)

// undecodable returns err, which the YAML decoder returned, as the refusal of a
// document. doing opens its text.
func undecodable(doing string, err error) error {
	refused := fmt.Errorf("%s: %w", doing, err)
	if _, placed := docrefusal.Position(err); placed {
		return refused
	}
	written := decoderLine.FindStringSubmatch(err.Error())
	if written == nil {
		return refused
	}
	line, convErr := strconv.Atoi(written[1])
	if convErr != nil {
		return refused
	}
	return docrefusal.At(ptaherr.ParseError{Line: line, Err: err}, refused.Error())
}

// refusedDocument returns err as the refusal of the document data holds, which
// the caller calls filename. A position the reader took from a node of the
// document gets its byte offset here, where the text is at hand.
func refusedDocument(data []byte, filename string, err error) error {
	if at, placed := docrefusal.Position(err); placed && at.Column > 0 {
		at.Offset, at.Column = byteOffset(data, at.Line, at.Column)
	}
	return docrefusal.Of(filename, err)
}

// byteOffset returns the offset of a position the decoder gave, and the column
// again. Both are 0 for a position the document does not hold.
func byteOffset(data []byte, line, column int) (offset, known int) {
	positions, err := indexYAMLPositions(data)
	if err != nil {
		return 0, 0
	}
	position, err := positions.position(line, column)
	if err != nil {
		return 0, 0
	}
	return position.ByteOffset, column
}
