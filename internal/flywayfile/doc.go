// Package flywayfile reads what Flyway takes from the files beside its migrations:
// the callbacks it runs around them, and the script configuration of one migration.
//
// Both migration importers and the commands that read a Flyway directory in place
// ask this package, so a file one of them honors is not one the other leaves out.
package flywayfile
