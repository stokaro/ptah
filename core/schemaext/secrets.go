package schemaext

import "ptah.run/core/objectidentity"

// SecretDeclarer is a declared value that states secrets, such as the values of
// a ClickHouse named collection. A plan, a migration file and a log name a
// secret by an environment variable whose name starts with PTAH_SECRET_, and
// only the execution that sends a statement to the server reads the secret.
//
// A caller that applies a schema in the run that read it passes the secrets to
// the execution, and never prints or stores them.
type SecretDeclarer interface {
	// DeclaredSecrets returns the secrets the value states itself, by the
	// variables that the statements about subject name them by. The map is the
	// caller's.
	DeclaredSecrets(subject objectidentity.ID) map[string]string
}
