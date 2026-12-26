package dbschema

import (
	"fmt"
	"log/slog"

	"ptah.run/catalog"
)

// Format prints the connection as its [catalog.ServerInfo], which shows the
// address without its credentials. fmt would otherwise read the connection's
// fields one by one and print the address it was opened with.
func (dc *DatabaseConnection) Format(state fmt.State, verb rune) {
	fmt.Fprintf(state, fmt.FormatString(state, verb), dc.describe())
}

// LogValue is the [catalog.ServerInfo] of the connection, without the
// credentials of its address.
func (dc *DatabaseConnection) LogValue() slog.Value {
	return dc.describe().LogValue()
}

// describe is the description a display shows: the zero one for a nil
// connection, which has nothing to say.
func (dc *DatabaseConnection) describe() catalog.ServerInfo {
	if dc == nil {
		return catalog.ServerInfo{}
	}
	return dc.info
}
