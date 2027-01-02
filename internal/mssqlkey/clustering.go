// Package mssqlkey owns the layout of SQL Server primary and unique keys.
package mssqlkey

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/engine"
	"ptah.run/internal/ownerservice"
)

// Owner is the SQL Server provider's codec namespace.
const Owner = "ptah.run/" + platform.SQLServer

const layoutMetric = "sqlserver_key_clustering"

// Kind identifies the rowstore clustering of a primary or unique key.
const Kind schemaext.Kind = "ptah.run/mssql/key-clustering"

const (
	// Clustered is the layout of the rowstore index that orders a table.
	Clustered = "CLUSTERED"
	// Nonclustered is the layout of a separate rowstore index.
	Nonclustered = "NONCLUSTERED"
)

// Clustering is a key's explicit or observed clustering. No facet leaves
// the layout to the server on creation and keeps the held layout on comparison.
type Clustering struct {
	Layout string `json:"layout"`
}

// Kind returns the identity of the key layout facet.
func (*Clustering) Kind() schemaext.Kind { return Kind }

// Clone returns an independent copy.
func (v *Clustering) Clone() schemaext.Value {
	if v == nil {
		return (*Clustering)(nil)
	}
	return new(*v)
}

// Equal compares two layouts.
func (v *Clustering) Equal(other schemaext.Value) bool {
	w, ok := other.(*Clustering)
	return ok && (v == nil && w == nil || v != nil && w != nil && *v == *w)
}

// ImpliedBy reports whether SQL Server gives a key of constraintType this layout
// where the statement writes none: CLUSTERED to a primary key and NONCLUSTERED
// to a UNIQUE constraint. A table that has a clustered index already gives its
// primary key the other layout, and takes no second clustered one.
func (v *Clustering) ImpliedBy(constraintType string) bool {
	switch {
	case v == nil:
		return false
	case strings.EqualFold(constraintType, "PRIMARY KEY"):
		return v.Layout == Clustered
	case strings.EqualFold(constraintType, "UNIQUE"):
		return v.Layout == Nonclustered
	default:
		return false
	}
}

func validate(v *Clustering) error {
	if v == nil || (v.Layout != Clustered && v.Layout != Nonclustered) {
		return fmt.Errorf("%w: SQL Server key clustering must be CLUSTERED or NONCLUSTERED", schemaext.ErrInvalidValue)
	}
	return nil
}

// Facets captures a rowstore layout from a key's declaration or backing
// index. A layout other than a supported rowstore layout supplies no facet.
func Facets(layout string) schemaext.Facets {
	if layout != Clustered && layout != Nonclustered {
		return schemaext.Facets{}
	}
	facets, err := schemaext.NewFacets(&Clustering{Layout: layout})
	if err != nil {
		panic(err)
	}
	return facets
}

// Layout returns the clustering keyword or an empty string when omitted.
func Layout(facets schemaext.Facets) (string, error) {
	value, found, err := schemaext.FacetAs[*Clustering](facets, Kind)
	if err != nil || !found {
		return "", err
	}
	if err := validate(value); err != nil {
		return "", err
	}
	return value.Layout, nil
}

// ValidateFacets checks the facets written by the SQL Server key renderer.
func ValidateFacets(facets schemaext.Facets) error {
	for _, kind := range facets.Kinds() {
		if kind != Kind {
			return fmt.Errorf("%w: SQL Server key does not take facet %q", ptaherr.ErrUnsupportedFeature, kind)
		}
	}
	_, err := Layout(facets)
	return err
}

type service struct{}

var serviceOwner = ownerservice.On("SQL Server key layout", platform.SQLServer)

func (service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convertLayout)
}

func convertLayout(_ schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	layout, _ := value.(*Clustering)
	if err := validate(layout); err != nil {
		return nil, err
	}
	return layout.Clone(), nil
}

// Codecs returns the desired and observed SQL Server key layout codecs.
func Codecs() []schemaext.Codec {
	codecs := make([]schemaext.Codec, 0, 2)
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		codecs = append(codecs, schemaext.ModelCodec[*Clustering]{
			Prototype: &Clustering{}, Representation: representation, Version: 1,
			Definition: json.RawMessage(`{"type":"object","required":["layout"],"additionalProperties":false,"properties":{"layout":{"enum":["CLUSTERED","NONCLUSTERED"]}}}`),
			Shape: func(data json.RawMessage) error {
				_, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Allowed: []string{"layout"}, Required: []string{"layout"}})
				return err
			},
			Validate: validate,
		}.Codec())
	}
	return codecs
}

// Register adds key layout codecs and source readers to the SQL Server provider.
func Register(provider *engine.Provider) {
	provider.Codecs = append(provider.Codecs, Codecs()...)
	provider.Conversions = append(provider.Conversions, engine.Conversion{
		Target: platform.SQLServer, Kinds: []schemaext.Kind{Kind}, Service: service{},
	})
	provider.FacetComparisons = append(provider.FacetComparisons, engine.FacetComparison{
		Target: platform.SQLServer, Kinds: []schemaext.Kind{Kind},
		OwnerKinds: []objectidentity.Kind{objectidentity.KindPrimaryKey, objectidentity.KindConstraint}, Service: service{},
	})
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		provider.Reporting = append(provider.Reporting, engine.Reporting{
			Representation: representation, Service: service{},
			Definitions: []schemaext.ReportDefinition{{
				Kind: Kind, DisplayName: "SQL Server key layouts",
				OmissionCountMetric: layoutMetric, OmissionLabel: "SQL Server key clustering",
				Metrics: []schemaext.MetricDefinition{{Name: layoutMetric, Help: "SQL Server primary and unique keys with a captured layout"}},
			}},
		})
	}
	provider.SQL = append(provider.SQL, sqlExtension())
	provider.HCL = append(provider.HCL, hclExtension())
}

func sqlExtension() sqlext.Extension {
	return sqlext.Extension{
		Owner: Owner, Targets: []string{platform.SQLServer}, Facets: []schemaext.Kind{Kind}, Parser: service{},
		Patterns: []sqlext.Pattern{
			{Name: Clustered, Site: sqlext.KeyModifier, Words: []string{Clustered}, Targeted: true},
			{Name: Nonclustered, Site: sqlext.KeyModifier, Words: []string{Nonclustered}, Targeted: true},
		},
	}
}

func (service) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	values := make([]sqlext.Value, len(request.Claims))
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		values[i].Facets = Facets(claim.Pattern)
	}
	return sqlext.Result{Values: values}, ctx.Err()
}

// CompareFacets produces no standalone operations. The target's structural
// constraint rules compare this facet together with the key definition, so
// the key and its dependent foreign keys are rebuilt at most once.
func (service) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	return schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}, ctx.Err()
}

func (service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, reportLayout)
}

func reportLayout(_ schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	layout, _ := value.(*Clustering)
	if err := validate(layout); err != nil {
		return schemaext.ValueReport{}, err
	}
	return ownerservice.Count(Kind, layoutMetric), nil
}

// KeepClusteredIndexSlot gives an unspecified primary key the remaining
// layout when a new table's clustered index is created separately.
func KeepClusteredIndexSlot(table *ast.CreateTableNode) {
	for _, key := range table.Constraints {
		if key.Type == ast.PrimaryKeyConstraint {
			if key.Facets.IsZero() {
				key.Facets = Facets(Nonclustered)
			}
			return
		}
	}
	for _, column := range table.Columns {
		if column.Primary && !column.Unique {
			column.Primary = false
			column.SetNotNull()
			key := ast.NewPrimaryKeyConstraint(column.Name)
			key.Facets = Facets(Nonclustered)
			table.AddConstraint(key)
			return
		}
	}
}
