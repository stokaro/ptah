package lint

import (
	"cmp"
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

// startSessions sets where the session stands when each file starts. A run
// keeps one session for all its files, so a SET search_path in one of them
// holds in the next, and a schema one of them creates may be the first of the
// connection's search path from there on.
func startSessions(files []File, opts Options) {
	if opts.SessionSchema == "" {
		return
	}
	session := lintkit.SessionIn(opts.Dialect, opts.SessionSchema)
	for _, file := range inRunOrder(files) {
		analyzed := file.analyzed()
		file.sessionStart, analyzed.sessionStart = session, session
		if file.Selected && file.IsUp && changesSession(analyzed) {
			session = lintkit.UnknownSession()
		}
	}
}

// inRunOrder lists files in the order a run takes them: by version, and the
// repeatable ones behind every version.
func inRunOrder(files []File) []*File {
	ordered := make([]*File, 0, len(files))
	for i := range files {
		ordered = append(ordered, &files[i])
	}
	last := func(file *File) int {
		if file.Repeatable {
			return 1
		}
		return 0
	}
	slices.SortStableFunc(ordered, func(a, b *File) int {
		return cmp.Or(cmp.Compare(last(a), last(b)), cmp.Compare(a.Version, b.Version), cmp.Compare(a.Name, b.Name))
	})
	return ordered
}

// changesSession reports a file with a statement that may give a name without a
// schema another meaning in the files behind it.
func changesSession(file *File) bool {
	return slices.ContainsFunc(file.contract, func(statement lintext.Statement) bool {
		return lintkit.ChangesSession(file.dialect, statement.Words)
	})
}
