package dbcli

import "github.com/spf13/pflag"

// BackupFlagName is the CLI flag that names a repository mirroring the one an
// artifact push or pull addresses.
const BackupFlagName = "backup"

// RegisterBackupFlag registers the repeatable flag naming backup
// repositories: an oci:// repository or an s3://, gs:// or azureblob://
// location, without a tag or digest. One registrar, so every verb that mirrors
// an artifact describes the flag the same way.
func RegisterBackupFlag(flags *pflag.FlagSet, target *[]string, usage string) {
	flags.StringArrayVar(target, BackupFlagName, nil, usage)
}

// ServedBy names the store that served a pull for a receipt: "primary" or
// "backup", and empty when the pull named no backup and so had one store to
// read from. backup is the backup repository that served it, empty when the
// primary did.
func ServedBy(backups []string, backup string) string {
	switch {
	case len(backups) == 0:
		return ""
	case backup == "":
		return "primary"
	}
	return "backup"
}

// ServedByLine is the text receipt line for [ServedBy], newline included, and
// empty when there is nothing to say.
func ServedByLine(backups []string, backup string) string {
	switch ServedBy(backups, backup) {
	case "primary":
		return "Served by: primary\n"
	case "backup":
		return "Served by: backup " + backup + " (the primary was unavailable)\n"
	}
	return ""
}
