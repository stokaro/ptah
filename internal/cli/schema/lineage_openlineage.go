package schema

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/openlineage"
	"ptah.run/internal/schemalineage"
	"ptah.run/internal/schemaselection"
)

// lineageFormatOpenLineage is the --format value for OpenLineage events.
const lineageFormatOpenLineage = "openlineage"

// lineageEventOptions reads the flags of the OpenLineage format, before anything
// is loaded or connected to. A flag typed beside another format is refused: it
// would change nothing.
func lineageEventOptions(cmd *cobra.Command, opts schemaLineageOptions) (openlineage.Options, error) {
	if opts.format != lineageFormatOpenLineage {
		for _, name := range []string{lineageNamespaceFlag, lineageEventTimeFlag} {
			if cmdflags.SetOnCommandLine(cmd.Flags(), name) {
				return openlineage.Options{}, fmt.Errorf("--%s requires --%s %s", name, lineageFormatFlag, lineageFormatOpenLineage)
			}
		}
		return openlineage.Options{}, nil
	}
	events := openlineage.Options{Namespace: opts.namespace, EventTime: openlineage.DefaultEventTime}
	if opts.eventTime != "" {
		at, err := time.Parse(time.RFC3339, opts.eventTime)
		if err != nil {
			return openlineage.Options{}, fmt.Errorf("invalid --%s %q: expected a time such as 2026-01-02T15:04:05Z", lineageEventTimeFlag, opts.eventTime)
		}
		events.EventTime = at
	}
	if events.Namespace == "" && opts.dbURL != "" {
		namespace, err := lineageNamespace(opts.dbURL)
		if err != nil {
			return openlineage.Options{}, err
		}
		events.Namespace = namespace
	}
	if events.Namespace == "" {
		return openlineage.Options{}, fmt.Errorf("--%s %s requires --%s: a schema source does not say which server its tables are on",
			lineageFormatFlag, lineageFormatOpenLineage, lineageNamespaceFlag)
	}
	if err := refuseNamespaceCredentials(events.Namespace); err != nil {
		return openlineage.Options{}, err
	}
	return events, nil
}

// refuseNamespaceCredentials refuses a namespace that would carry a secret into
// every event, which a database URL passed by mistake does. The value is not
// repeated.
func refuseNamespaceCredentials(namespace string) error {
	if strings.ContainsAny(namespace, "@?#") || strings.TrimSpace(namespace) != namespace {
		return fmt.Errorf("--%s takes the name of a server, such as postgres://db.example:5432, "+
			"with no user name, password, query or fragment", lineageNamespaceFlag)
	}
	return nil
}

// lineageNamespace is the namespace OpenLineage gives a database server: its
// scheme, host and port. Nothing else of the URL is used. An address without a
// host, a file or a socket, has no such name.
func lineageNamespace(dbURL string) (string, error) {
	parsed, err := url.Parse(dbURL)
	if err != nil || parsed.Hostname() == "" || namesAFile(dbURL) {
		return "", fmt.Errorf("--%s does not name a server by host and port; pass --%s", lineageDBURLFlag, lineageNamespaceFlag)
	}
	return platform.NormalizeDialect(strings.ToLower(parsed.Scheme)) + "://" + parsed.Host, nil
}

// namesAFile reports whether the scheme of dbURL belongs to an engine whose
// databases are files.
func namesAFile(dbURL string) bool {
	scheme, _, _ := strings.Cut(strings.ToLower(dbURL), ":")
	described, _ := platform.Lookup(platform.NormalizeDialect(scheme))
	return slices.Contains(described.URLs.FileSchemes, scheme)
}

// liveEventOptions completes the options for the datasets of a live database:
// the schema an unqualified name is in, and the database that holds it on a
// server whose schemas are not databases themselves. The path of a database file
// is no part of a name.
func liveEventOptions(events openlineage.Options, server catalog.ServerInfo, dbURL string) openlineage.Options {
	events.DefaultSchema = server.Schema
	described, _ := platform.Lookup(server.Dialect)
	if !described.SchemaIsDatabase && !namesAFile(dbURL) {
		// A URL that names no database has a name from the server's default,
		// which the datasets then go without.
		database, err := schemaselection.DatabaseName(dbURL)
		if err == nil {
			events.Database = database
		}
	}
	return events
}

// deriveViewLineage derives the lineage for format. An OpenLineage dataset is
// shared with other producers, so its name keeps the schema a body writes; the
// other formats write the table's name as the schema declares it.
func deriveViewLineage(format string, database *schemamodel.Database, dialect string) schemalineage.Result {
	if format == lineageFormatOpenLineage {
		return schemalineage.DeriveQualified(database, dialect)
	}
	return schemalineage.DeriveForDialect(database, dialect)
}

func lineageViews(database *schemamodel.Database) []openlineage.View {
	views := make([]openlineage.View, 0, len(database.Views)+len(database.MaterializedViews))
	for _, view := range database.Views {
		views = append(views, openlineage.View{Name: view.Name})
	}
	for _, view := range database.MaterializedViews {
		views = append(views, openlineage.View{Name: view.Name, Materialized: true})
	}
	return views
}

// writeLineageEvents writes the events of the resolved views to standard output,
// and to standard error what the events leave out, so that an incomplete graph
// does not pass for a complete one.
func writeLineageEvents(cmd *cobra.Command, document lineageDocument) error {
	unresolved := make(map[string]bool, len(document.Undecided))
	for _, undecided := range document.Undecided {
		unresolved[undecided.View] = true
	}
	resolved := slices.DeleteFunc(slices.Clone(document.views), func(view openlineage.View) bool { return unresolved[view.Name] })
	return errors.Join(
		openlineage.Write(cmd.OutOrStdout(), resolved, document.Result, document.events),
		reportOmittedLineage(cmd.ErrOrStderr(), document),
	)
}

func reportOmittedLineage(w io.Writer, document lineageDocument) error {
	var report strings.Builder
	for _, undecided := range document.Undecided {
		fmt.Fprintf(&report, "warning: view %s has no event, because its columns were not resolved: %s\n", undecided.View, undecided.Reason)
	}
	for _, source := range document.Sources {
		if source.Function {
			fmt.Fprintf(&report, "warning: the event of view %s has no input for %s, because a function is no dataset\n", source.ByView, source.Relation)
		}
	}
	reasons := make(map[string]string)
	for _, edge := range document.Routines.Edges {
		reasons[edge.ToRoutine] = ""
	}
	for _, read := range document.Routines.Reads {
		reasons[read.ByRoutine] = ""
	}
	for _, write := range document.Routines.Writes {
		reasons[write.ByRoutine] = ""
	}
	for _, undecided := range document.Routines.Undecided {
		reasons[undecided.Routine] = undecided.Reason
	}
	names := make([]string, 0, len(reasons))
	for name := range reasons {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(&report, "warning: routine %s is left out, because an OpenLineage event describes datasets", name)
		if reason := reasons[name]; reason != "" {
			fmt.Fprintf(&report, "; it was not fully resolved either: %s", reason)
		}
		report.WriteString("\n")
	}
	_, err := io.WriteString(w, report.String())
	return err
}
