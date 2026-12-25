package dbcli

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

// EffectiveInclude returns the include selectors a comparison applies, and the
// name a refusal gives them: flagValues where the command line, or a PTAH_*
// variable, set the command's include flag flagName, and the selected env's
// `include` otherwise. A command with no include flag passes an empty flagName
// and no values.
//
// The flag replaces the project list, as it replaces `env.schemas`: an include
// selection names what a run manages, so a flag that added to the list would
// widen it.
//
// The project list is validated here, under selections, so a malformed selector
// is refused naming the file that holds it, and so is a list that names nothing;
// see [CheckProjectInclude]. The name is empty when flagValues are returned.
func EffectiveInclude(
	cmd *cobra.Command,
	flagName string,
	flagValues []string,
	config projectconfig.Config,
	selections selectext.Set,
) ([]string, string, error) {
	if len(config.Include) == 0 || flagSet(cmd, flagName) {
		return flagValues, "", nil
	}
	source := IncludeSource(config)
	if err := CheckProjectInclude(config); err != nil {
		return nil, "", err
	}
	if err := atlasfilter.ValidateIncludeSelectors(config.Include, selections); err != nil {
		return nil, "", fmt.Errorf("invalid %s: %w", source, err)
	}
	return slices.Clone(config.Include), source, nil
}

// CheckProjectInclude refuses an env `include` whose entries are all empty. Such
// a list comes from a variable nothing filled, and read as no selection, as
// `--include ""` is, it would widen the run to every object, drops included.
// A null or empty list is not one: it is no selection at all.
func CheckProjectInclude(config projectconfig.Config) error {
	if len(config.Include) == 0 || slices.ContainsFunc(config.Include, atlasfilter.NamesSelector) {
		return nil
	}
	return fmt.Errorf("invalid %s: every entry is empty, so the list names no object; "+
		"remove include to manage every object", IncludeSource(config))
}

// RefuseProjectInclude refuses, for a run that cannot limit what it compares to
// a selection, a project config whose env `include` asks for one. A run that
// ignored the list would compare, and could drop, every object the env does not
// manage. what names the run.
func RefuseProjectInclude(config projectconfig.Config, what string) error {
	if len(config.Include) == 0 {
		return nil
	}
	return RefuseInclude(IncludeSource(config), what)
}

// RefuseInclude is the refusal [RefuseProjectInclude] gives for the include
// selection source names.
func RefuseInclude(source, what string) error {
	return fmt.Errorf(
		"%s cannot honor the %s: it would compare the objects the env does not manage too; "+
			"remove include from the env, or leave the other objects out with exclude",
		what, source)
}

// IncludeSource names the project list an include selection came from, as a
// diagnostic about it says.
func IncludeSource(config projectconfig.Config) string {
	return cmp.Or(config.IncludeOrigin, "project config") + " env include"
}

// NameEmptySelection names source, the project list an include selection came
// from, in front of err where err reports that selection as empty. It serves a
// library error that has no field for the name; an empty source returns err.
func NameEmptySelection(err error, source string) error {
	var empty *atlasfilter.EmptySelectionError
	if source == "" || !errors.As(err, &empty) {
		return err
	}
	return fmt.Errorf("%s: %w", source, err)
}

// flagSet reports whether the command registers the flag called name and the
// command line, or a PTAH_* variable, gave it a value.
func flagSet(cmd *cobra.Command, name string) bool {
	return cmd != nil && name != "" && cmd.Flags().Changed(name)
}
