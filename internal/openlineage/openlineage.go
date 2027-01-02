// Package openlineage writes the column lineage of a schema as OpenLineage
// events, the open format data catalogs such as Marquez and DataHub import.
//
// One event describes one view: a job event, the form the specification gives
// for lineage that comes from a definition rather than from a run. The view is
// the output dataset, with its column lineage facet, and the tables and views it
// reads are the inputs. Each event is one line of JSON, which is how OpenLineage
// transports a file of events, and each line validates against the published
// schema (testdata holds the versions this package writes).
//
// The package decides nothing about what a view reads. It renders what
// [ptah.run/internal/schemalineage] derived, and its caller reports what that
// could not resolve: an event for such a view would describe one that reads
// nothing.
package openlineage

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/schemalineage"
	"ptah.run/internal/tableref"
)

const (
	producer         = "https://github.com/stokaro/ptah"
	eventSchema      = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent"
	columnSchema     = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
	datasetTypeFacet = "https://openlineage.io/spec/facets/1-0-0/DatasetTypeDatasetFacet.json#/$defs/DatasetTypeDatasetFacet"
)

// DefaultEventTime is the time of every event when the caller names none. An
// event has to carry one, and a schema has none to give: a clock would make two
// runs over one schema differ.
var DefaultEventTime = time.Unix(0, 0).UTC()

// View is one view to write an event for.
type View struct {
	Name         string
	Materialized bool
}

// Namespace returns the namespace that the naming rules of OpenLineage
// (https://openlineage.io/docs/spec/naming) give the server of a database URL,
// such as postgres://db.example:5432. Nothing else of the URL is in it. It
// reports false for a URL that names no server by host and port.
func Namespace(dbURL string) (string, bool) {
	server, found := atlasurl.ServerOf(dbURL)
	if !found {
		return "", false
	}
	described, _ := platform.Lookup(server.Dialect)
	scheme := cmp.Or(described.URLs.OpenLineageScheme, server.Dialect)
	return scheme + "://" + net.JoinHostPort(server.Host, server.Port), true
}

// Options are the facts about the events the schema does not hold.
type Options struct {
	// Namespace identifies the server the datasets are on, such as
	// postgres://db.example:5432. It is written to every dataset and job.
	Namespace string
	// EventTime is the time of every event.
	EventTime time.Time
	// Database and DefaultSchema complete a dataset name. OpenLineage names a
	// table by its path on the server, app.public.users, and the lineage by what
	// a statement writes, users or public.users. An empty one adds nothing.
	Database      string
	DefaultSchema string
}

type event struct {
	EventTime string    `json:"eventTime"`
	Producer  string    `json:"producer"`
	SchemaURL string    `json:"schemaURL"`
	Job       name      `json:"job"`
	Inputs    []name    `json:"inputs"`
	Outputs   []dataset `json:"outputs"`
}

type name struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type dataset struct {
	name
	Facets facets `json:"facets"`
}

type facets struct {
	DatasetType   typeFacet   `json:"datasetType"`
	ColumnLineage columnFacet `json:"columnLineage"`
}

type facet struct {
	Producer  string `json:"_producer"`
	SchemaURL string `json:"_schemaURL"`
}

type typeFacet struct {
	facet
	DatasetType string `json:"datasetType"`
	SubType     string `json:"subType,omitempty"`
}

type columnFacet struct {
	facet
	Fields map[string]column `json:"fields"`
	// Dataset holds the columns that the view reads and that feed no column of
	// it: those of its WHERE, GROUP BY, HAVING and ORDER BY.
	Dataset []input `json:"dataset,omitempty"`
}

type column struct {
	InputFields []input `json:"inputFields"`
}

type input struct {
	name
	Field           string           `json:"field"`
	Transformations []transformation `json:"transformations,omitempty"`
}

type transformation struct {
	Type string `json:"type"`
}

// Write writes one event for each of views, in name order. result holds their
// lineage and the relations they read. Two calls with equal arguments write the same bytes.
func Write(w io.Writer, views []View, result schemalineage.Result, opts Options) error {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	ordered := slices.Clone(views)
	slices.SortFunc(ordered, func(a, b View) int { return strings.Compare(a.Name, b.Name) })
	for _, view := range ordered {
		if err := encoder.Encode(describe(view, result, opts)); err != nil {
			return fmt.Errorf("write the OpenLineage event of %s: %w", view.Name, err)
		}
	}
	return nil
}

func describe(view View, result schemalineage.Result, opts Options) event {
	target := opts.dataset(view.Name)
	lineage := columnFacet{facet: facet{Producer: producer, SchemaURL: columnSchema}, Fields: make(map[string]column)}
	inputs := make(map[name]bool)
	called := make(map[string]bool)
	for _, source := range result.Sources {
		switch {
		case source.ByView != view.Name:
		case source.Function:
			called[source.Relation] = true
		default:
			inputs[opts.dataset(source.Relation)] = true
		}
	}
	for _, edge := range result.Edges {
		// A function is no dataset, so its output columns feed the view from
		// nowhere that the event can name.
		if edge.ToView != view.Name || called[edge.FromTable] {
			continue
		}
		source := opts.dataset(edge.FromTable)
		inputs[source] = true
		field := lineage.Fields[edge.ToColumn]
		field.InputFields = append(field.InputFields, input{name: source, Field: edge.FromColumn})
		lineage.Fields[edge.ToColumn] = field
	}
	for _, read := range result.Reads {
		if read.ByView != view.Name {
			continue
		}
		source := opts.dataset(read.Table)
		inputs[source] = true
		lineage.Dataset = append(lineage.Dataset, input{
			name: source, Field: read.Column, Transformations: []transformation{{Type: "INDIRECT"}},
		})
	}
	sources := make([]name, 0, len(inputs))
	for source := range inputs {
		sources = append(sources, source)
	}
	slices.SortFunc(sources, func(a, b name) int { return strings.Compare(a.Name, b.Name) })
	kind := typeFacet{facet: facet{Producer: producer, SchemaURL: datasetTypeFacet}, DatasetType: "VIEW"}
	if view.Materialized {
		kind.SubType = "MATERIALIZED"
	}
	return event{
		EventTime: opts.EventTime.UTC().Format(time.RFC3339Nano), Producer: producer, SchemaURL: eventSchema,
		Job: target, Inputs: sources,
		Outputs: []dataset{{name: target, Facets: facets{DatasetType: kind, ColumnLineage: lineage}}},
	}
}

// dataset is the dataset an object of the schema is. OpenLineage has no quoting,
// so the parts of the name are written bare, whatever the schema quotes.
func (o Options) dataset(object string) name {
	parts := []string{object}
	if ref, ok := tableref.Parse(object); ok {
		parts = []string{ref.Name}
		if ref.Schema != "" {
			parts = []string{ref.Schema, ref.Name}
		}
	}
	if len(parts) == 1 && o.DefaultSchema != "" {
		parts = append([]string{o.DefaultSchema}, parts...)
	}
	if len(parts) == 2 && o.Database != "" {
		parts = append([]string{o.Database}, parts...)
	}
	return name{Namespace: o.Namespace, Name: strings.Join(parts, ".")}
}
