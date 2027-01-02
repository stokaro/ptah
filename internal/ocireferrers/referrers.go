// Package ocireferrers lists and renders metadata attached to OCI artifacts.
package ocireferrers

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"ptah.run/internal/deploymentreport"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/ociartifact"
)

const (
	// FilterAll includes every direct referrer.
	FilterAll = "all"
	// FilterLint includes migration lint reports.
	FilterLint = "lint"
	// FilterPlan includes migration plans.
	FilterPlan = "plan"
	// FilterDeployment includes migration deployment reports.
	FilterDeployment = "deployment"

	// FormatText renders a human-readable table.
	FormatText = "text"
	// FormatJSON renders a machine-readable JSON array.
	FormatJSON = "json"
)

// Record is the stable machine-readable representation of a referrer.
type Record struct {
	Digest       string            `json:"digest"`
	ArtifactType string            `json:"artifact_type"`
	MediaType    string            `json:"media_type"`
	Size         int64             `json:"size"`
	Annotations  map[string]string `json:"annotations,omitempty"`
}

// ArtifactType converts the value of --type into its OCI artifact type, which
// is empty for the filter that keeps every type.
func ArtifactType(filter string) (string, error) {
	name, err := flagvalue.OneOf("type", filter, FilterAll, FilterLint, FilterPlan, FilterDeployment)
	if err != nil {
		return "", err
	}
	return map[string]string{
		FilterLint:       ociartifact.LintArtifactType,
		FilterPlan:       ociartifact.PlanArtifactType,
		FilterDeployment: ociartifact.DeploymentArtifactType,
	}[name], nil
}

// ParseFormat reads the value of --format.
func ParseFormat(value string) (string, error) {
	return flagvalue.OneOf("format", value, FormatText, FormatJSON)
}

// List returns sorted direct referrers for reference.
func List(
	ctx context.Context,
	client *ociartifact.Client,
	reference,
	filter string,
) ([]Record, error) {
	if client == nil {
		return nil, fmt.Errorf("OCI client is required")
	}
	artifactType, err := ArtifactType(filter)
	if err != nil {
		return nil, err
	}
	descriptors, err := client.Referrers(ctx, reference, artifactType)
	if err != nil {
		return nil, err
	}
	return NewRecords(descriptors), nil
}

// NewRecords converts descriptors into stable sorted records.
func NewRecords(descriptors []ocispec.Descriptor) []Record {
	records := make([]Record, 0, len(descriptors))
	for _, descriptor := range descriptors {
		records = append(records, Record{
			Digest:       descriptor.Digest.String(),
			ArtifactType: descriptor.ArtifactType,
			MediaType:    descriptor.MediaType,
			Size:         descriptor.Size,
			Annotations:  maps.Clone(descriptor.Annotations),
		})
	}
	slices.SortFunc(records, func(left, right Record) int {
		if order := strings.Compare(left.ArtifactType, right.ArtifactType); order != 0 {
			return order
		}
		return strings.Compare(left.Digest, right.Digest)
	})
	return records
}

// Write renders records in format. The text table has a column for the label a
// deployment report carries, when one of the records has a label.
func Write(w io.Writer, format string, records []Record) error {
	format, err := ParseFormat(format)
	if err != nil {
		return err
	}
	if format == FormatJSON {
		return writeJSON(w, records)
	}
	return writeText(w, records)
}

func writeText(w io.Writer, records []Record) error {
	if len(records) == 0 {
		_, err := fmt.Fprintln(w, "No referrers found.")
		return err
	}
	labeled := slices.ContainsFunc(records, func(record Record) bool { return deploymentLabel(record) != "" })
	header := []string{"DIGEST", "ARTIFACT TYPE", "MEDIA TYPE", "SIZE"}
	if labeled {
		header = append(header, "DEPLOYMENT LABEL")
	}
	if _, err := fmt.Fprintln(w, strings.Join(header, "\t")); err != nil {
		return err
	}
	for _, record := range records {
		row := []string{
			escapeText(record.Digest),
			escapeText(record.ArtifactType),
			escapeText(record.MediaType),
			strconv.FormatInt(record.Size, 10),
		}
		if labeled {
			row = append(row, cmp.Or(escapeText(deploymentLabel(record)), "-"))
		}
		if _, err := fmt.Fprintln(w, strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return nil
}

// deploymentLabel is the label a deployment report was published with, and
// empty for one without a label and for a referrer of another type.
func deploymentLabel(record Record) string {
	if record.ArtifactType != ociartifact.DeploymentArtifactType {
		return ""
	}
	return record.Annotations[deploymentreport.LabelAnnotation]
}

func escapeText(value string) string {
	quoted := strconv.QuoteToGraphic(value)
	return quoted[1 : len(quoted)-1]
}

func writeJSON(w io.Writer, records []Record) error {
	if records == nil {
		records = make([]Record, 0)
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(records)
}
