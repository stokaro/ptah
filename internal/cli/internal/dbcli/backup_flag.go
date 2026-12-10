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
