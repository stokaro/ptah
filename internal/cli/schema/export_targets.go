package schema

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/internal/protobufrender"
	"ptah.run/internal/schemaexport"
)

// exportTargetFlag is a flag of schema export that only some targets use.
type exportTargetFlag struct {
	name string
	// targets are the values of --to that use the flag.
	targets []string
	// advisory marks a flag that says nothing about what the file holds, such
	// as its title. Another target ignores it with a warning. Any other flag is
	// refused there: a caller who asked for a filter, a field policy or a
	// compatibility rule would get a file without it and could take it for one
	// that has it.
	advisory bool
	// given reports whether the run gives the flag a value other than its
	// default. A flag left at its default asks for nothing.
	given func(opts exportOptions) bool
}

// exportTargetFlags lists every flag that some target does not use, in the
// order the help shows them. A run that gives several is always answered for
// the first one.
var exportTargetFlags = []exportTargetFlag{
	{
		name:    exportIncludeTablesFlag,
		targets: exportTargetsExcept(exportFormatHCL),
		given:   func(opts exportOptions) bool { return len(opts.includeTables) > 0 },
	},
	{
		name:    exportFieldPolicyFlag,
		targets: []string{exportFormatOpenAPI, exportFormatGraphQL, exportFormatProtobuf},
		given: func(opts exportOptions) bool {
			return givenValue(opts.fieldPolicy, string(schemaexport.FieldPolicyAll))
		},
	},
	{
		name:    exportExcludeTablesFlag,
		targets: exportTargetsExcept(exportFormatHCL),
		given:   func(opts exportOptions) bool { return len(opts.excludeTables) > 0 },
	},
	{
		name:     exportTitleFlag,
		targets:  []string{exportFormatOpenAPI, exportFormatMarkdown, exportFormatHTML},
		advisory: true,
		given:    func(opts exportOptions) bool { return givenValue(opts.title, "") },
	},
	{
		name:    graphqlOperationsFlag,
		targets: []string{exportFormatGraphQL},
		given:   func(opts exportOptions) bool { return len(opts.graphqlOperations) > 0 },
	},
	{
		name:     exportOpenFlag,
		targets:  []string{exportFormatHTML},
		advisory: true,
		given:    func(opts exportOptions) bool { return opts.open },
	},
	{
		name:    cleanupGoAnnotationsFlag,
		targets: []string{exportFormatHCL},
		given:   func(opts exportOptions) bool { return opts.cleanupAnnotations },
	},
	protobufFlag(protoPackageFlag, "", func(opts exportOptions) string { return opts.protoPackage }),
	protobufFlag(protoGoPackageFlag, "", func(opts exportOptions) string { return opts.protoGoPackage }),
	protobufFlag(protoTypeRemovalFlag, string(protobufrender.RemovalError),
		func(opts exportOptions) string { return opts.protoTypeRemoval }),
	protobufFlag(protoOnIncompatibleChangeFlag, string(protobufrender.ChangeError),
		func(opts exportOptions) string { return opts.protoOnIncompatibleChange }),
	protobufFlag(protoOnNameReuseFlag, string(protobufrender.NameReuseError),
		func(opts exportOptions) string { return opts.protoOnNameReuse }),
	protobufFlag(protoOnFieldRemovalFlag, string(protobufrender.FieldRemovalError),
		func(opts exportOptions) string { return opts.protoOnFieldRemoval }),
	protobufFlag(protoSplitFlag, string(protobufrender.SplitNone),
		func(opts exportOptions) string { return opts.protoSplit }),
	protobufFlag(protoOnTypeMoveFlag, string(protobufrender.MoveError),
		func(opts exportOptions) string { return opts.protoOnTypeMove }),
	protobufFlag(protoCommentsFlag, string(protobufrender.CommentsNone),
		func(opts exportOptions) string { return opts.protoComments }),
}

func protobufFlag(name, fallback string, value func(exportOptions) string) exportTargetFlag {
	return exportTargetFlag{
		name:    name,
		targets: []string{exportFormatProtobuf},
		given:   func(opts exportOptions) bool { return givenValue(value(opts), fallback) },
	}
}

// givenValue reports whether value asks for something: an empty one, and the
// default, ask for nothing.
func givenValue(value, fallback string) bool {
	value = strings.TrimSpace(value)
	return value != "" && value != fallback
}

// exportTargetsExcept returns every target but one, in the order the help
// names them.
func exportTargetsExcept(format string) []string {
	return slices.DeleteFunc(slices.Clone(exportTargetFormats), func(target string) bool { return target == format })
}

// unusedTargetFlags returns the flags the run gives and its target does not
// use, in the order the help shows them.
func unusedTargetFlags(opts exportOptions, advisory bool) []exportTargetFlag {
	return slices.DeleteFunc(slices.Clone(exportTargetFlags), func(flag exportTargetFlag) bool {
		return flag.advisory != advisory || slices.Contains(flag.targets, opts.to) || !flag.given(opts)
	})
}

// refuseUnusedTargetFlag refuses the first flag the target does not use, and
// names it.
func refuseUnusedTargetFlag(opts exportOptions) (flag string, err error) {
	unused := unusedTargetFlags(opts, false)
	if len(unused) == 0 {
		return "", nil
	}
	return unused[0].name, fmt.Errorf("--%s is only supported with --%s %s",
		unused[0].name, exportToFlag, orList(unused[0].targets))
}

// warnUnusedTargetFlags reports every advisory flag the target ignores.
func warnUnusedTargetFlags(out io.Writer, opts exportOptions) {
	for _, flag := range unusedTargetFlags(opts, true) {
		fmt.Fprintf(out, "warning: --%s is ignored for --%s %s\n", flag.name, exportToFlag, opts.to)
	}
}
