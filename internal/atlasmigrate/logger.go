package atlasmigrate

import (
	"log/slog"

	"ptah.run/internal/rundiag"
)

// The compatibility entry point installs a quiet default logger that honors
// PTAH_LOG_LEVEL and PTAH_LOG_FORMAT. Use the same handler for migration warnings.
func compatMigratorLogger() *slog.Logger {
	return slog.New(rundiag.WarnFloor(slog.Default().Handler()))
}
