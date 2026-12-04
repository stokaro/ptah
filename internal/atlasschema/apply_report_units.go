package atlasschema

import (
	"context"
	"slices"

	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/planeffect"
	"ptah.run/migration/safety"
)

// ApplyUnitReport describes one planned SQL or native operation. Native reports
// summarize captured effects and identity; they are not executable artifacts.
type ApplyUnitReport struct {
	SQL    string                    `json:"sql,omitempty"`
	Native *NativeUnitReport         `json:"native,omitempty"`
	Inputs []renderer.InputReference `json:"inputs,omitempty"`
	// Change names the change the unit makes, in the words the Atlas CLI writes
	// above it. It is a display projection for the compatibility surface, which
	// writes it through [WriteNamedUnitReports]; the JSON evidence does not carry it.
	Change string `json:"-"`
	// ExplainingLines is [PlanStatement.ExplainingLines] for this unit.
	ExplainingLines int `json:"-"`
	// Effects is [PlanStatement.Effects] for this unit: what it does to the
	// objects it changes, and empty where the plan does not describe it.
	Effects []planeffect.Effect `json:"effects,omitempty"`
}

// NativeUnitReport describes the owner and effects without publishing opaque
// provider payloads. A missing effect remains unknown in the safety assessment.
// Text is the statement the owner writes the operation as, which a migration
// file holds, where the owner has a text form for it; execution still
// dispatches the native operation.
type NativeUnitReport struct {
	Kind         schemaext.Kind   `json:"kind"`
	Subject      string           `json:"subject,omitempty"`
	Severity     safety.Severity  `json:"severity"`
	Reason       string           `json:"reason"`
	Access       schemaext.Access `json:"access,omitempty"`
	AccessReason string           `json:"access_reason,omitempty"`
	Text         string           `json:"text,omitempty"`
}

// SQLApplyUnitReports preserves statement order in the apply report contract.
func SQLApplyUnitReports(statements []string) []ApplyUnitReport {
	if len(statements) == 0 {
		return nil
	}
	units := make([]ApplyUnitReport, len(statements))
	for i, statement := range statements {
		units[i].SQL = statement
	}
	return units
}

// SQLUnitReports lists the planned SQL statements in order, each with the
// effects the plan computed for it. A plan holding a native operation returns
// [renderer.ErrNativeSQL], as [ApplyRuntimePlan.Statements] does; use
// [ApplyRuntimePlan.ReportUnits] for it.
func (p ApplyRuntimePlan) SQLUnitReports() ([]ApplyUnitReport, error) {
	statements, err := p.Statements()
	if err != nil {
		return nil, err
	}
	units := SQLApplyUnitReports(statements)
	for i := range units {
		if i < len(p.plan.effects) {
			units[i].Effects = slices.Clone(p.plan.effects[i])
		}
	}
	return units, nil
}

// ReportUnits describes the captured batch without rendering it again. It
// records no native bytes that a reader could mistake for an executable plan:
// a native unit carries the owner's text form of it, captured with the plan,
// where the owner has one.
func (p ApplyRuntimePlan) ReportUnits(ctx context.Context, runtime safety.Runtime) ([]ApplyUnitReport, error) {
	assessments, err := p.Assessments(ctx, runtime)
	if err != nil {
		return nil, err
	}
	units, err := p.Units()
	if err != nil {
		return nil, err
	}
	report := make([]ApplyUnitReport, len(units))
	explaining := p.plan.ExplainingLines()
	for i, unit := range units {
		report[i].SQL = unit.SQL
		report[i].Inputs = slices.Clone(unit.Inputs)
		if i < len(p.plan.changes) {
			report[i].Change = p.plan.changes[i]
			report[i].ExplainingLines = explaining[i]
		}
		if i < len(p.plan.effects) {
			report[i].Effects = slices.Clone(p.plan.effects[i])
		}
		if unit.Native != nil {
			assessment := assessments[i]
			report[i].Native = &NativeUnitReport{Kind: unit.Native.Kind(), Subject: assessment.Subject, Severity: assessment.Severity, Reason: assessment.Reason, Access: assessment.Access, AccessReason: assessment.AccessReason}
			if i < len(p.plan.texts) {
				report[i].Native.Text = p.plan.texts[i]
			}
		}
	}
	return report, nil
}
