package dbschema

import "ptah.run/internal/builtinconnectors"

// services is the registry a connection chooses its engine's connector from.
var services = builtinconnectors.Registry
