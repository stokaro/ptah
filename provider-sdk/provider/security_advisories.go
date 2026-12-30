package provider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

const (
	// VulnerabilityScanFeature says an engine can assess server advisories.
	VulnerabilityScanFeature = "security.vulnerability-scan"
	// VulnerabilityScanNotApplicableFeature marks an engine without a
	// server to assess. Both provider and engine must list it.
	VulnerabilityScanNotApplicableFeature = "security.vulnerability-scan-not-applicable"
	// SecurityAdvisorySnapshotFeature carries the engine's reviewed, offline
	// server advisory snapshot in Engine.advisory_snapshot_json.
	SecurityAdvisorySnapshotFeature = "security.advisory-snapshot"
)

const maxAdvisorySnapshotBytes = 1 << 20

func validateSecurityAdvisorySnapshot(description *protocol.Description, engine *protocol.Engine) error {
	declared := slices.Contains(engine.GetFeatures(), SecurityAdvisorySnapshotFeature)
	data := engine.GetAdvisorySnapshotJson()
	if !declared {
		if len(data) != 0 {
			return fmt.Errorf("%w: engine %s supplies an advisory snapshot without %s", ErrProtocol, engine.GetId(), SecurityAdvisorySnapshotFeature)
		}
		return nil
	}
	if !slices.Contains(description.GetFeatures(), SecurityAdvisorySnapshotFeature) ||
		!slices.Contains(engine.GetFeatures(), VulnerabilityScanFeature) ||
		len(data) == 0 || len(data) > maxAdvisorySnapshotBytes || !json.Valid(data) {
		return fmt.Errorf("%w: engine %s has an invalid advisory snapshot declaration", ErrProtocol, engine.GetId())
	}
	if advisory, ok := numericScore(data); ok {
		return fmt.Errorf("%w: engine %s has an advisory snapshot whose advisory %q writes cvss as a JSON number; "+
			"the host reads a decimal string with one digit after the point, such as \"9.8\"", ErrProtocol, engine.GetId(), advisory)
	}
	return nil
}

// numericScore reports the first advisory of a snapshot whose cvss is not a
// JSON string. The host refuses such a snapshot when a scan reads it, so the
// SDK refuses it when the provider describes itself, where its author sees the
// error rather than a user at a scan. The rest of the snapshot is the host's to
// validate. A snapshot this does not decode is left to the host as well.
func numericScore(data []byte) (string, bool) {
	var snapshot struct {
		Advisories []struct {
			ID   string          `json:"id"`
			CVSS json.RawMessage `json:"cvss"`
		} `json:"advisories"`
	}
	if json.Unmarshal(data, &snapshot) != nil {
		return "", false
	}
	for _, advisory := range snapshot.Advisories {
		score := bytes.TrimSpace(advisory.CVSS)
		if len(score) > 0 && score[0] != '"' && !bytes.Equal(score, []byte("null")) {
			return advisory.ID, true
		}
	}
	return "", false
}
