// Package columnoverride defines the column keys shared by all targets.
package columnoverride

// Common keys are applied during field preparation after feature owners
// have taken their target-specific properties.
const (
	Type        = "type"
	Check       = "check"
	CheckName   = "check_name"
	Comment     = "comment"
	Collate     = "collate"
	Default     = "default"
	DefaultExpr = "default_expr"
)

// Known reports whether field preparation reads the key.
func Known(key string) bool {
	switch key {
	case Type, Check, CheckName, Comment, Collate, Default, DefaultExpr:
		return true
	}
	return false
}
