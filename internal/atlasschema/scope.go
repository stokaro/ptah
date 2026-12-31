package atlasschema

import (
	"errors"
	"fmt"
	"io"

	"ptah.run/internal/atlasfilter"
)

// reportEmptySelection writes the selection-matched-nothing notice to the
// command's diagnostics stream. Inspection keeps exit 0 because an empty read
// is a legitimate result, but still says which selection produced it.
func reportEmptySelection(diagnostics io.Writer, err error) {
	if diagnostics == nil || err == nil {
		return
	}
	fmt.Fprintf(diagnostics, "Warning: %s.\n", err.Error())
}

// refuseUnmatchedExclude turns unmatched --exclude selectors into the error
// `schema apply` fails with.
//
// Whether the run refuses at all is the caller's decision, resolved from
// [atlasfilter.AllowUnmatchedExcludeEnvVar] before any state is read; a caller
// that opted back into the permissive behavior calls
// [schemacompare.ReportUnmatchedExclude] instead.
//
// Apply is the verb that executes, so it is the one that refuses: a user
// writes --exclude to keep an object out of the plan, and a selector that
// named nothing means the plan is free to change it. Diff and inspect warn
// instead, which is the split #1113 recorded for the --include side.
func refuseUnmatchedExclude(selectors []string, sources atlasfilter.ExcludeSources, stored map[string]string) error {
	if len(selectors) == 0 {
		return nil
	}
	return UnmatchedExcludeRefusal("schema apply", &atlasfilter.UnmatchedExcludeError{Selectors: selectors, Sources: sources, Stored: stored})
}

// UnmatchedExcludeRefusal words the [atlasfilter.UnmatchedExcludeError] err
// carries as the refusal of verb, a verb that executes a derived plan:
// `schema apply` and `migrations down --plan` give it in the same words. The
// refusal names [atlasfilter.AllowUnmatchedExcludeEnvVar], which the caller
// resolves before it reads any state.
//
// err may carry other failures beside the refusal, such as a cleanup that
// failed once the comparison had refused. The result states the refusal
// first and then each of them, and every one still matches errors.Is and
// errors.As. An err that carries no such error is returned unchanged.
func UnmatchedExcludeRefusal(verb string, err error) error {
	unmatched, ok := errors.AsType[*atlasfilter.UnmatchedExcludeError](err)
	if !ok {
		return err
	}
	refusal := fmt.Errorf(
		"%w; %s refuses a selection that protects nothing, set %s=1 to keep the permissive behavior",
		unmatched, verb, atlasfilter.AllowUnmatchedExcludeEnvVar)
	beside := besideUnmatched(err)
	if len(beside) == 0 {
		return refusal
	}
	return errors.Join(append([]error{refusal}, beside...)...)
}

// besideUnmatched returns the errors of err that do not lead to an
// [atlasfilter.UnmatchedExcludeError]. A wrapper whose chain ends at that
// error contributes nothing: its message only frames the refusal, which
// [UnmatchedExcludeRefusal] words itself.
func besideUnmatched(err error) []error {
	if _, ok := errors.AsType[*atlasfilter.UnmatchedExcludeError](err); !ok {
		return []error{err}
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		var beside []error
		for _, part := range wrapped.Unwrap() {
			beside = append(beside, besideUnmatched(part)...)
		}
		return beside
	case interface{ Unwrap() error }:
		return besideUnmatched(wrapped.Unwrap())
	}
	return nil
}
