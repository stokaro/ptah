package pgobjects

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/schemaext"
)

func serverOptions(d *Definition) map[string]string {
	options := make(map[string]string, len(d.Options))
	for _, pair := range d.Options {
		key, value, _ := strings.Cut(pair, "=")
		options[key] = value
	}
	return options
}

func (op *Operation) alterServer() (string, error) {
	if op.Drop || op.Object.Class != Server || op.Previous.Class != Server || op.Previous.Name != op.Object.Name || op.Previous.Wrapper != op.Object.Wrapper {
		return "", fmt.Errorf("%w: ALTER SERVER requires the same server and foreign data wrapper", schemaext.ErrInvalidValue)
	}
	if err := op.Previous.Validate(); err != nil {
		return "", err
	}
	before, after := serverOptions(op.Previous), serverOptions(op.Object)
	var changes []string
	for _, k := range slices.Sorted(maps.Keys(before)) {
		value, kept := after[k]
		switch {
		case !kept:
			changes = append(changes, "DROP "+quote(k))
		case value != before[k]:
			changes = append(changes, "SET "+quote(k)+" "+literal(value))
		}
		delete(after, k)
	}
	for _, k := range slices.Sorted(maps.Keys(after)) {
		changes = append(changes, "ADD "+quote(k)+" "+literal(after[k]))
	}
	if len(changes) == 0 {
		return "", fmt.Errorf("%w: ALTER SERVER requires an option change", schemaext.ErrInvalidValue)
	}
	return "ALTER " + op.Object.target() + " OPTIONS (" + strings.Join(changes, ", ") + ");", nil
}

// Rehearsal holds the server declaration in memory. Apply even multiple
// edits to a local copy so an unrecognized trailing clause changes nothing.
func (p *Preview) alterServer(stmt string, scan *parser, d *Definition) string {
	if !scan.take("OPTIONS") {
		return stmt
	}
	scan.expect("(")
	key := d.Ref().Name.Normalized
	known := p.definitions[key]
	options := make(map[string]string)
	if known != nil {
		options = serverOptions(known)
	}
	for scan.err == nil {
		remove := scan.take("DROP")
		if !remove && !scan.take("SET") {
			scan.take("ADD")
		}
		name := scan.name()
		if secret(name) {
			return stmt
		}
		if remove {
			delete(options, name)
		} else {
			options[name] = scan.literal()
		}
		if !scan.take(",") {
			break
		}
	}
	scan.expect(")")
	scan.take(";")
	if scan.err != nil || len(scan.tokens) != 0 {
		return stmt
	}
	if known != nil {
		known.Options = nil
		for _, k := range slices.Sorted(maps.Keys(options)) {
			known.Options = append(known.Options, k+"="+options[k])
		}
	}
	return "SELECT 1"
}
