package chast

import (
	"encoding/json"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ProbeViewSecurityKind identifies the check that a server lets the account
// that runs the plan create a view with the rights it asks for.
const ProbeViewSecurityKind schemaext.Kind = "ptah.run/clickhouse/probe-view-security"

// ProbeViewSecurityName is the name of the view [ProbeViewSecurity] creates and
// drops. It is Ptah's own: a read of a database leaves out a view of the name,
// which an interrupted plan left behind, and the next probe drops it.
const ProbeViewSecurityName = "_ptah_view_security_probe"

// ProbeViewSecurity asks the server whether it lets the account that runs the
// plan create a view with the clause Security: it creates a view that reads no
// table, and drops it. A server that refuses the clause refuses the first
// statement, and nothing has changed. Use it as an ast.ExtensionStatement ahead
// of a statement that drops a view the plan creates again.
//
// Database is the database of the view the clause is meant for, empty for the
// connection's. A RefreshEngine asks for more: whether the definer has the
// privileges that a refreshable materialized view of that database needs. The
// definer is the account the clause names, or else the one that runs the plan.
// It is the engine of the view the probe creates for that, one of the MergeTree
// family without arguments. That view is EMPTY and is dropped before its first
// refresh, so no query runs. Only a probe with a RefreshEngine may have the zero
// Security, which stands for a view without a clause.
type ProbeViewSecurity struct {
	Database      string                `json:"database,omitempty"`
	Security      chschema.ViewSecurity `json:"security,omitzero"`
	RefreshEngine string                `json:"refresh_engine,omitempty"`
}

// Kind returns the stable operation identity.
func (*ProbeViewSecurity) Kind() schemaext.Kind { return ProbeViewSecurityKind }

// CloneExtension returns an independent operation; a nil receiver remains typed
// nil.
func (v *ProbeViewSecurity) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [ProbeViewSecurity.CloneExtension] without the interface. A nil
// receiver returns nil.
func (v *ProbeViewSecurity) Copy() *ProbeViewSecurity {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Effect reports that the probe leaves nothing behind.
func (*ProbeViewSecurity) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Additive, Reason: "the probe creates a view that reads no table and drops it; it checks that the server accepts the security clause"}
}

// refreshEngines are the engines of a probe that asks for the privileges of a
// refreshable view.
var refreshEngines = []string{"MergeTree", "ReplicatedMergeTree", "SharedMergeTree"}

// Validate requires a valid clause. Where RefreshEngine is set, the clause can be
// missing, and must be one that a materialized view can have.
func (v *ProbeViewSecurity) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: a ClickHouse view security probe requires a clause", schemaext.ErrInvalidValue)
	}
	if v.RefreshEngine != "" && !slices.Contains(refreshEngines, v.RefreshEngine) {
		return fmt.Errorf("%w: a ClickHouse view security probe does not use the engine %q", schemaext.ErrInvalidValue, v.RefreshEngine)
	}
	if v.RefreshEngine != "" && v.Security.Mode == chschema.SecurityInvoker {
		return fmt.Errorf("%w: ClickHouse does not run a materialized view with SQL SECURITY INVOKER", schemaext.ErrInvalidValue)
	}
	if v.RefreshEngine != "" && v.Security == (chschema.ViewSecurity{}) {
		return nil
	}
	return chschema.ValidateDesiredViewSecurity(&chschema.DesiredViewSecurity{ViewSecurity: v.Security})
}

func viewSecurityProbeCodec() schemaext.Codec {
	return schemaext.ModelCodec[*ProbeViewSecurity]{
		Prototype: &ProbeViewSecurity{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"database":{"type":"string","minLength":1},"security":%s,"refresh_engine":{"enum":["MergeTree","ReplicatedMergeTree","SharedMergeTree"]}}`, chschema.ViewSecurityWireDefinition())),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{
				Name: "ClickHouse view security probe", Allowed: []string{"database", "security", "refresh_engine"},
				NonEmpty: []string{"database", "security", "refresh_engine"},
			})
			if err != nil || fields["security"] == nil {
				return err
			}
			return viewSecurityShape(fields["security"])
		},
		Validate: (*ProbeViewSecurity).Validate,
		Clone:    (*ProbeViewSecurity).Copy,
	}.Codec()
}
