package sqlserverexec

import "strings"

// ResolvedTableComment sets or drops the description of a table or column in
// the schema the server resolves the table to when the batch runs.
type ResolvedTableComment struct {
	Table, Column, Value string
	Replace              bool
}

// Statement renders exactly one extended-property call with a resolved schema.
func (c ResolvedTableComment) Statement() string {
	return ResolvedSchemaCall{Table: c.Table, Call: c.call()}.Statement()
}

const (
	commentPrelude = "EXEC sp_"
	commentName    = "extendedproperty @name = N'MS_Description'"
	commentValue   = ", @value = "
	commentTable   = ", @level0type = N'SCHEMA', @level0name = " + SchemaVariable +
		", @level1type = N'TABLE', @level1name = "
	commentColumn = ", @level2type = N'COLUMN', @level2name = "
)

func (c ResolvedTableComment) call() string {
	action, value := "add", ""
	switch {
	case c.Value == "":
		action = "drop"
	case c.Replace:
		action = "update"
	}
	if c.Value != "" {
		value = commentValue + UnicodeLiteral(c.Value)
	}
	column := ""
	if c.Column != "" {
		column = commentColumn + UnicodeLiteral(c.Column)
	}
	return commentPrelude + action + commentName + value + commentTable + UnicodeLiteral(c.Table) + column + ";"
}

// ReadResolvedTableComment recognizes a single extended-property call that
// uses the table and schema of batch. The replay guard cannot use a prefix
// match because the remainder of an EXEC batch can run additional statements.
func ReadResolvedTableComment(batch ResolvedSchemaCall) (ResolvedTableComment, bool) {
	action, rest, ok := strings.Cut(strings.TrimPrefix(batch.Call, commentPrelude), commentName)
	if !ok {
		return ResolvedTableComment{}, false
	}
	comment := ResolvedTableComment{Table: batch.Table, Replace: action == "update"}
	switch action {
	case "add", "update":
		rest, ok = strings.CutPrefix(rest, commentValue+"N'")
		if !ok {
			return ResolvedTableComment{}, false
		}
		comment.Value, rest, ok = cutQuoted(rest)
		if !ok {
			return ResolvedTableComment{}, false
		}
	case "drop":
	default:
		return ResolvedTableComment{}, false
	}
	rest, ok = strings.CutPrefix(rest, commentTable+UnicodeLiteral(batch.Table))
	if !ok {
		return ResolvedTableComment{}, false
	}
	if column, found := strings.CutPrefix(rest, commentColumn+"N'"); found {
		comment.Column, _, ok = cutQuoted(column)
		if !ok {
			return ResolvedTableComment{}, false
		}
	}
	if comment.call() != batch.Call {
		return ResolvedTableComment{}, false
	}
	return comment, true
}
