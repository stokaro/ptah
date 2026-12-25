// Package atlasargs maps Atlas-compatible command flags to native Ptah flags.
package atlasargs

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"ptah.run/internal/envbinding"
	"ptah.run/internal/envbool"
	"ptah.run/internal/fileurl"
)

// LocalDir describes a parsed local Atlas migration directory URL.
type LocalDir struct {
	Path        string
	Query       url.Values
	AllowedRoot string
}

type FlagKind int

const (
	// StringFlag describes an Atlas string flag.
	StringFlag FlagKind = iota
	// BoolFlag describes an Atlas boolean flag.
	BoolFlag
	// UintFlag describes an Atlas unsigned integer flag.
	UintFlag
	// StringArrayFlag describes a repeatable Atlas string flag. Every
	// occurrence contributes a value. The set is forwarded to the native flag
	// as one comma-separated value, or, with [Flag.ForwardEach], as one native
	// occurrence per value.
	//
	// Joining exists because forwarding each occurrence separately would
	// silently drop all but the last one against a native flag that takes a
	// single string, which is the failure shape a repeatable Atlas flag must
	// not have.
	StringArrayFlag
)

// Flag describes one Atlas-compatible CLI flag and how it maps to Ptah.
type Flag struct {
	Name        string
	Shorthand   string
	Usage       string
	Default     string
	Kind        FlagKind
	NativeName  string
	Unsupported bool
	// UnsupportedReason, when set on an Unsupported flag, replaces the generic
	// "not implemented yet" suffix with an explicit waiver rationale, so
	// permanently out-of-scope flags (for example registry-bound ones) do not
	// read as pending work.
	UnsupportedReason string
	// AcceptsFalse, on an Unsupported [BoolFlag], refuses only the value true.
	// A value that reads as false asks for what Ptah does without the flag, so
	// the occurrence is accepted and forwards nothing; the bare flag and a
	// value that reads as true are refused as on any Unsupported flag.
	AcceptsFalse bool
	MapValue     func(string) (string, error)
	EnvDisabled  bool
	// NativeEnv, on a flag with a NativeName, reads the native flag's PTAH_*
	// variable as a value of this flag when the flag's own variable is absent
	// or empty, so that value goes through MapValue like any other. Without it
	// the forwarded target reads the variable itself and skips MapValue. The
	// caller disables that binding on the target, so the value is read once.
	NativeEnv bool
	// EmptyEnv is what the flag's PTAH_* variable refuses, and on a
	// [Flag.NativeEnv] flag its native flag's variable, rather than reading the
	// value as unset; see [envbinding.EmptyRule]. The zero rule refuses
	// nothing.
	EmptyEnv envbinding.EmptyRule
	// ForwardEach, on a [StringArrayFlag], forwards every occurrence as its
	// own native --flag=value, in the order given, for a native flag that is
	// itself repeatable. Joined, such a flag reads `a,b` as one value: two
	// database URLs become one URL that names neither. A value is forwarded as
	// written, an empty one included, so the native flag judges it.
	ForwardEach bool
	// TargetEnvDisabled says the forwarded target reads no PTAH_* variable
	// for NativeName: the caller disabled that binding on the target. The
	// native variable then sets nothing, so it does not keep Default from
	// being forwarded.
	TargetEnvDisabled bool
}

// String creates an Atlas string flag descriptor.
func String(name, shorthand, usage string) Flag {
	return Flag{Name: name, Shorthand: shorthand, Usage: usage, Kind: StringFlag}
}

// Bool creates an Atlas boolean flag descriptor.
func Bool(name, shorthand, usage string) Flag {
	return Flag{Name: name, Shorthand: shorthand, Usage: usage, Kind: BoolFlag}
}

// Uint creates an Atlas unsigned integer flag descriptor.
func Uint(name, shorthand, usage string) Flag {
	return Flag{Name: name, Shorthand: shorthand, Usage: usage, Kind: UintFlag}
}

// NativeString creates an Atlas string flag that forwards to a native Ptah
// flag with a different name.
func NativeString(name, shorthand, usage, nativeName string) Flag {
	flag := String(name, shorthand, usage)
	flag.NativeName = nativeName
	return flag
}

// NativeStringDefault creates an Atlas string flag with an Atlas-compatible
// default value that forwards to a native Ptah flag.
func NativeStringDefault(name, shorthand, usage, nativeName, defaultValue string) Flag {
	flag := NativeString(name, shorthand, usage, nativeName)
	flag.Default = defaultValue
	return flag
}

// NativeStringArray creates a repeatable Atlas string flag that forwards every
// occurrence to a single native Ptah flag as one comma-separated value. Set
// [Flag.ForwardEach] when the native flag is itself repeatable.
func NativeStringArray(name, shorthand, usage, nativeName string) Flag {
	flag := Flag{Name: name, Shorthand: shorthand, Usage: usage, Kind: StringArrayFlag}
	flag.NativeName = nativeName
	return flag
}

// NativeUint creates an Atlas unsigned integer flag that forwards to a native
// Ptah flag with a different name.
func NativeUint(name, shorthand, usage, nativeName string) Flag {
	flag := Uint(name, shorthand, usage)
	flag.NativeName = nativeName
	return flag
}

// NativeLocalDir creates an Atlas string flag that accepts local file://
// migration directory URLs and forwards the local path to Ptah.
func NativeLocalDir(name, shorthand, usage, nativeName string) Flag {
	flag := NativeString(name, shorthand, usage, nativeName)
	flag.MapValue = LocalDirValue
	return flag
}

// NativeLocalDirDefault is [NativeLocalDir] carrying the Atlas-documented
// default directory URL for the flag.
//
// The default is what [registerAtlasFlags] prints in `--help` and what
// [withDefaultArgs] folds into the arguments when no layer named a directory,
// so declaring it here is what makes the help line and the runtime agree. On
// the pinned community binary every migrate verb that registers --dir
// documents `(default "file://migrations")`; Ptah honored it on some verbs and
// not others, and `migrate new` printed the flag with no default at all while
// refusing to run without one (stokaro/ptah#1241 item 3).
//
// It is a DEFAULT, not a fallback: a --dir naming a directory that is not there
// still fails, because the value only ever fills in for an absent flag and is
// never consulted after a failed open.
func NativeLocalDirDefault(name, shorthand, usage, nativeName, defaultValue string) Flag {
	flag := NativeLocalDir(name, shorthand, usage, nativeName)
	flag.Default = defaultValue
	return flag
}

// NativeBool creates an Atlas boolean flag that forwards to a native Ptah flag
// with a different name.
func NativeBool(name, shorthand, usage, nativeName string) Flag {
	flag := Bool(name, shorthand, usage)
	flag.NativeName = nativeName
	return flag
}

// ExplicitNativeBool creates a native boolean mapping that intentionally does
// not read a PTAH_<FLAG> environment value.
func ExplicitNativeBool(name, shorthand, usage, nativeName string) Flag {
	flag := NativeBool(name, shorthand, usage, nativeName)
	flag.EnvDisabled = true
	return flag
}

// UnsupportedString creates an Atlas string flag that Ptah accepts for help
// parity but rejects at runtime.
func UnsupportedString(name, shorthand, usage string) Flag {
	flag := String(name, shorthand, usage)
	flag.Unsupported = true
	return flag
}

// UnsupportedBool creates an Atlas boolean flag that Ptah accepts for help
// parity but rejects at runtime.
func UnsupportedBool(name, shorthand, usage string) Flag {
	flag := Bool(name, shorthand, usage)
	flag.Unsupported = true
	return flag
}

// UnsupportedStringReason creates an Atlas string flag that Ptah accepts for
// help parity but rejects at runtime with an explicit waiver rationale.
func UnsupportedStringReason(name, shorthand, usage, reason string) Flag {
	flag := UnsupportedString(name, shorthand, usage)
	flag.UnsupportedReason = reason
	return flag
}

// UnsupportedBoolReason creates an Atlas boolean flag that Ptah accepts for
// help parity but rejects at runtime with an explicit waiver rationale.
func UnsupportedBoolReason(name, shorthand, usage, reason string) Flag {
	flag := UnsupportedBool(name, shorthand, usage)
	flag.UnsupportedReason = reason
	return flag
}

// UnsupportedTrueBoolReason is [UnsupportedBoolReason] for a waiver whose
// false value asks for what Ptah does anyway, as `--skip-lock=false` asks for
// the lock a verb takes on every run. It refuses the bare flag and a value
// that reads as true with reason, and accepts a value that reads as false
// ([Flag.AcceptsFalse]). Its PTAH_<FLAG> variable reads the same way: false
// asks for nothing, and true is refused.
func UnsupportedTrueBoolReason(name, shorthand, usage, reason string) Flag {
	flag := UnsupportedBoolReason(name, shorthand, usage, reason)
	flag.AcceptsFalse = true
	return flag
}

// ExplicitUnsupportedBoolReason creates an unsupported boolean waiver that is
// reachable only from the command line, never from a PTAH_<FLAG> environment
// value.
//
// This is NOT the default for waivers, and the distinction is the whole point.
// Setting PTAH_TO_TAG or PTAH_PLAN is a request for a capability Ptah lacks, so
// the loud refusal is the right answer and those flags keep their environment
// twin. The exception is a waiver whose name another verb has repurposed for a
// different capability: `migrate apply` reads PTAH_SKIP_CHECKS as its
// pre-migration check bypass (internal/cli/atlas/migrate_apply.go), so on `migrate down`
// that same variable is not a request for hosted down checks and must not
// refuse a rollback. Reach for this only when a name genuinely collides.
func ExplicitUnsupportedBoolReason(name, shorthand, usage, reason string) Flag {
	flag := UnsupportedBoolReason(name, shorthand, usage, reason)
	flag.EnvDisabled = true
	return flag
}

// UnsupportedFlagError is the loud rejection returned when an accepted Atlas
// flag has no implemented behavior. Callers that intercept args before Map
// runs (for example dedicated format paths) use it so the rejection text stays
// identical on every path.
func UnsupportedFlagError(group, use string, flag Flag, displayName string) error {
	if displayName == "" {
		displayName = "--" + flag.Name
	}
	if flag.UnsupportedReason != "" {
		return fmt.Errorf("atlas %s %s accepts %s, but Ptah does not implement its behavior: %s",
			group, use, displayName, flag.UnsupportedReason)
	}
	return fmt.Errorf("atlas %s %s accepts %s, but Ptah does not implement its behavior yet",
		group, use, displayName)
}

// LocalDirValue converts a local Atlas file:// directory URL to a native local
// path and rejects remote migration directory URLs.
func LocalDirValue(value string) (string, error) {
	dir, err := ParseLocalDir(value)
	if err != nil {
		return "", err
	}
	if len(dir.Query) > 0 {
		return "", fmt.Errorf("migration directory URL query parameters are not supported for this command")
	}
	return dir.Path, nil
}

// RequireDirScheme rejects a migration directory URL that names no scheme at
// all, the way the pinned community binary v1.3.0 does.
//
// Measured on 2026-08-06, `migrate new addcol --dir mig --dir-format goose`
// and `migrate diff demo --dir mig2 --dev-url … --to …` both exit 1 with
//
//	Error: missing scheme for dir url. Did you mean "file://mig"?
//
// and create nothing. [ParseLocalDir] deliberately keeps accepting the bare
// path, so compatibility commands own where the Atlas-facing scheme gate runs
// while native and local-path adapters keep their own input contract.
//
// The format intentionally ends with one ASCII space. That makes the final two
// stderr bytes `20 0a` after the compatibility command appends its line feed,
// matching the pinned binary byte for byte. Native Ptah commands do not call
// this compatibility-only diagnostic.
//
// The suggestion carries the URL's path component only. Measured on the same
// day, `--dir 'sub/dir?format=goose&x=1'` and `--dir 'sub/dir#frag'` both
// suggest `"file://sub/dir"` there, while `--dir ./rel` suggests
// `"file://./rel"` — so the query and fragment are dropped and the path is
// otherwise passed through uncleaned.
//
// A value carrying some other scheme is not this function's business: it is
// [ParseLocalDir] that decides which schemes a local directory may be named
// with, and answering that twice is how the two answers drift.
func RequireDirScheme(value string) error {
	if strings.Contains(value, "://") {
		return nil
	}
	path, _, _ := strings.Cut(value, "?")
	path, _, _ = strings.Cut(path, "#")
	return fmt.Errorf("missing scheme for dir url. Did you mean %q? ", "file://"+path)
}

// ParseLocalDir parses a local Atlas file:// migration directory URL while
// preserving its query parameters for command-specific validation. Plain
// filesystem paths are preserved verbatim and do not have query semantics.
func ParseLocalDir(value string) (LocalDir, error) {
	if !fileurl.Is(value) {
		if strings.Contains(value, "://") {
			return LocalDir{}, fmt.Errorf("only local file:// migration directories are supported")
		}
		return LocalDir{Path: value, Query: url.Values{}}, nil
	}
	base, rawQuery, _ := strings.Cut(value, "?")
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return LocalDir{}, fmt.Errorf("parse migration directory URL query: %w", err)
	}
	path := fileurl.Trim(base)
	if path == "" {
		return LocalDir{Query: query}, nil
	}
	path, err = url.PathUnescape(path)
	if err != nil {
		return LocalDir{}, fmt.Errorf("decode migration directory URL path: %w", err)
	}
	return LocalDir{
		Path:  filepath.Clean(filepath.FromSlash(path)),
		Query: query,
	}, nil
}

// Map translates Atlas-style args to native Ptah args using the provided flag
// descriptors. It reads a group of shorthands as [ExpandShorthands] splits it.
func Map(group, use string, flags []Flag, args []string) ([]string, error) {
	args, err := withEnvArgs(flags, ExpandShorthands(flags, args))
	if err != nil {
		return nil, err
	}
	args = withDefaultArgs(flags, args)
	out := make([]string, 0, len(args))
	// Repeatable flags are accumulated instead of emitted in place: their
	// native counterpart takes one value, so the occurrences have to be joined
	// rather than forwarded one by one.
	arrays := newStringArrayValues(flags)
	var positional []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			positional = args[i:]
			break
		}
		emitted, consumed, err := mapOneArg(group, use, flags, arrays, args, i)
		if err != nil {
			return nil, err
		}
		out = append(out, emitted...)
		i += consumed - 1
	}
	// The repeatable flags go before the separator: after it, the native
	// command reads them as positional arguments.
	return append(arrays.appendTo(out), positional...), nil
}

// mapOneArg translates the argument at index and reports how many arguments it
// consumed (1 for a flag carrying its value inline or none, 2 when the value is
// the following argument). A repeatable flag emits nothing here: its value is
// recorded in arrays and joined once at the end.
func mapOneArg(
	group, use string,
	flags []Flag,
	arrays *stringArrayValues,
	args []string,
	index int,
) (emitted []string, consumed int, err error) {
	parsed, flag, found := readArg(flags, args[index])
	if !found {
		return []string{args[index]}, 1, nil
	}
	displayName := parsed.Spelling()
	if flag.Unsupported {
		return unsupportedOccurrence(group, use, flag, parsed)
	}
	if flag.Kind != BoolFlag && !parsed.HasValue && index+1 >= len(args) {
		return nil, 0, missingValueError(parsed)
	}
	nativeFlag := "--" + nativeFlagName(flag)
	emitted, consumed, err = mapFlagOccurrence(flag, parsed, arrays, nativeFlag, args, index)
	if err != nil {
		return nil, 0, fmt.Errorf("atlas %s %s %s: %w", group, use, displayName, err)
	}
	return emitted, consumed, nil
}

// unsupportedOccurrence answers one occurrence of an Unsupported flag: it is
// refused, except that a flag marked [Flag.AcceptsFalse] takes a value that
// reads as false and forwards nothing for it. A value that reads as no boolean
// is refused as pflag refuses it.
func unsupportedOccurrence(group, use string, flag Flag, parsed Arg) (emitted []string, consumed int, err error) {
	if !flag.AcceptsFalse || flag.Kind != BoolFlag {
		return nil, 0, UnsupportedFlagError(group, use, flag, parsed.Spelling())
	}
	value, err := parsed.boolValue()
	if err != nil {
		return nil, 0, err
	}
	if value {
		return nil, 0, UnsupportedFlagError(group, use, flag, parsed.Spelling())
	}
	return nil, 1, nil
}

// mapFlagOccurrence emits the native spelling of one recognized flag.
func mapFlagOccurrence(
	flag Flag,
	parsed Arg,
	arrays *stringArrayValues,
	nativeFlag string,
	args []string,
	index int,
) (emitted []string, consumed int, err error) {
	switch {
	case flag.Kind == StringArrayFlag:
		consumed, err = collectStringArrayValue(arrays, flag, parsed, args, index)
		if err != nil {
			return nil, 0, err
		}
		return nil, consumed, nil
	case flag.Kind == BoolFlag && parsed.HasValue:
		return []string{nativeFlag + "=" + parsed.Value}, 1, nil
	case flag.Kind == BoolFlag:
		return []string{nativeFlag}, 1, nil
	case parsed.HasValue:
		value, err := mapFlagValue(flag, parsed.Value)
		if err != nil {
			return nil, 0, err
		}
		return []string{nativeFlag + "=" + value}, 1, nil
	default:
		value, err := mapFlagValue(flag, args[index+1])
		if err != nil {
			return nil, 0, err
		}
		return []string{nativeFlag, value}, 2, nil
	}
}

// missingValueError is pflag's refusal of a flag that takes a value and ends
// the arguments without one, spelled as the caller typed the flag. It is
// refused here rather than forwarded bare, because the native command would
// name its own flag, `--db-url` for `-u`, which this surface does not accept.
func missingValueError(arg Arg) error {
	if arg.Shorthand {
		return fmt.Errorf("flag needs an argument: %q in %s", rune(arg.Name[0]), arg.Spelling())
	}
	return fmt.Errorf("flag needs an argument: %s", arg.Spelling())
}

func nativeFlagName(flag Flag) string {
	if flag.NativeName != "" {
		return flag.NativeName
	}
	return flag.Name
}

// collectStringArrayValue records one occurrence of a repeatable flag and
// reports how many args it consumed: 1 for an inline `--flag=value` and 2 when
// the value is the next arg. A trailing occurrence with no value is refused
// before it gets here.
func collectStringArrayValue(
	arrays *stringArrayValues,
	flag Flag,
	parsed Arg,
	args []string,
	index int,
) (consumed int, err error) {
	value := parsed.Value
	consumed = 1
	if !parsed.HasValue {
		value = args[index+1]
		consumed = 2
	}
	mapped, err := mapFlagValue(flag, value)
	if err != nil {
		return 0, err
	}
	arrays.add(flag.Name, mapped)
	return consumed, nil
}

// stringArrayValues accumulates the values of repeatable flags in flag
// declaration order, so the forwarded args are deterministic whatever order the
// occurrences arrived in.
type stringArrayValues struct {
	order  []Flag
	values map[string][]string
}

func newStringArrayValues(flags []Flag) *stringArrayValues {
	acc := &stringArrayValues{values: make(map[string][]string)}
	for _, flag := range flags {
		if flag.Kind == StringArrayFlag {
			acc.order = append(acc.order, flag)
		}
	}
	return acc
}

func (a *stringArrayValues) add(name, value string) {
	a.values[name] = append(a.values[name], value)
}

// appendTo emits the native form of every repeatable flag that was used: one
// native flag carrying every occurrence's value comma-separated, or with
// ForwardEach one native flag per occurrence.
func (a *stringArrayValues) appendTo(out []string) []string {
	for _, flag := range a.order {
		values := a.values[flag.Name]
		if len(values) == 0 {
			continue
		}
		nativeFlag := "--" + nativeFlagName(flag) + "="
		if !flag.ForwardEach {
			out = append(out, nativeFlag+strings.Join(values, ","))
			continue
		}
		for _, value := range values {
			out = append(out, nativeFlag+value)
		}
	}
	return out
}

// withDefaultArgs puts a --flag=default before args for each flag with a
// default that args and the native environment leave unset. The added
// arguments go first and carry their values, so a flag the caller wrote last
// still ends the arguments, and nothing lands after a `--`.
func withDefaultArgs(flags []Flag, args []string) []string {
	var added []string
	for _, flag := range flags {
		if flag.Default == "" || FlagPresent(flags, args, flag.Name) || nativeEnvironmentPresent(flag) {
			continue
		}
		added = append(added, "--"+flag.Name+"="+flag.Default)
	}
	return append(added, args...)
}

func nativeEnvironmentPresent(flag Flag) bool {
	if flag.EnvDisabled || flag.TargetEnvDisabled || flag.NativeName == "" || flag.NativeName == flag.Name {
		return false
	}
	value, ok := os.LookupEnv(envName("PTAH", flag.NativeName))
	return ok && value != ""
}

// withEnvArgs fills unset flags from their PTAH_<FLAG> environment twins,
// including unsupported ones: setting PTAH_TO_TAG is a request for --to-tag,
// and the loud refusal is the correct answer to a request Ptah cannot honor.
// It puts the added arguments before args, as [withDefaultArgs] does. A flag
// marked [Flag.NativeEnv] falls back to its native flag's variable.
//
// Only a flag marked EnvDisabled opts out. No flag on this surface carries the
// mark today: the one that did was `migrate down --skip-checks`, a waiver whose
// name `migrate apply` had repurposed, and it stopped needing the mark when the
// rollback capability became real rather than refused (stokaro/ptah#951). Both
// verbs now mean "skip the pre-migration checks" by it, so one PTAH_SKIP_CHECKS
// serving both is the right answer rather than a collision.
//
// The mark stays, and so do [ExplicitNativeBool] and
// [ExplicitUnsupportedBoolReason], because the shape recurs whenever a name is
// repurposed. TestNoFlagCarriesTheEnvironmentMarkUnexplained is what keeps this
// paragraph from becoming a count nobody rechecks: it fails when a flag takes
// the mark, so whoever adds one has to say here why the name collides
// (stokaro/ptah#2496).
func withEnvArgs(flags []Flag, args []string) ([]string, error) {
	var added []string
	for _, flag := range flags {
		if flag.EnvDisabled {
			continue
		}
		if FlagPresent(flags, args, flag.Name) {
			if err := checkGivenFlagEnv(flag); err != nil {
				return nil, err
			}
			continue
		}
		found, ok, err := lookupFlagEnv(flag)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		value := found.value
		if flag.Kind == StringArrayFlag && flag.ForwardEach && envbinding.ListName(nativeFlagName(flag)) {
			values, err := envbinding.SplitList(found.name, value)
			if err != nil {
				return nil, err
			}
			for _, one := range values {
				added = append(added, "--"+flag.Name+"="+one)
			}
			continue
		}
		if err := checkFlagEnvValue(flag, envName("PTAH", flag.Name), value); err != nil {
			return nil, err
		}
		if flag.Kind == BoolFlag {
			if parsed, _ := envbool.Parse(envName("PTAH", flag.Name), value); !parsed {
				continue
			}
		} else if value == "" {
			continue
		}
		added = append(added, "--"+flag.Name+"="+value)
	}
	return append(added, args...), nil
}

// checkGivenFlagEnv refuses a value that the variable of a flag given on the
// command line cannot hold. The flag wins and the value is never used, but a
// present boolean or unsigned value must parse on every invocation of the verb
// that recognizes it, or a typo stays dormant until a run leaves the flag out.
// It reads the variable [lookupFlagEnv] would read without the flag. An empty
// value of another kind is not refused here: it selects nothing the given flag
// does not already decide.
func checkGivenFlagEnv(flag Flag) error {
	name := envName("PTAH", flag.Name)
	value, ok := os.LookupEnv(name)
	if (!ok || value == "") && flag.NativeEnv && flag.NativeName != "" {
		nativeName := envName("PTAH", flag.NativeName)
		if native, present := os.LookupEnv(nativeName); present {
			name, value, ok = nativeName, native, true
		}
	}
	if !ok {
		return nil
	}
	return checkFlagEnvValue(flag, name, value)
}

// checkFlagEnvValue refuses a value of the variable name that flag cannot
// hold: a boolean that does not parse, an explicitly empty boolean among them,
// and an unsigned integer that does not parse. One grammar and one error serve
// every boolean PTAH_* variable; see [ptah.run/internal/envbool] and
// stokaro/ptah#1334.
func checkFlagEnvValue(flag Flag, name, value string) error {
	switch flag.Kind {
	case BoolFlag:
		_, err := envbool.Parse(name, value)
		return err
	case UintFlag:
		if value == "" {
			return nil
		}
		if _, err := strconv.ParseUint(value, 0, 64); err != nil {
			return fmt.Errorf("invalid unsigned integer value %q for %s", value, name)
		}
	}
	return nil
}

// CheckEmptyEnv returns the refusal [Map] gives the variable flag reads when it
// names nothing under [Flag.EmptyEnv], and nil for a flag marked
// [Flag.EnvDisabled], one that declares no EmptyEnv, and a variable that is
// absent or names something. A caller that puts a value for the flag into the
// arguments before Map runs asks it first: Map then reads the flag as present
// and never consults the variable, so the refusal would not run.
func CheckEmptyEnv(flag Flag) error {
	if flag.EnvDisabled {
		return nil
	}
	_, _, err := lookupFlagEnv(flag)
	return err
}

// flagVariable is a variable a flag reads, and its value.
type flagVariable struct{ name, value string }

// lookupFlagEnv returns the variable flag reads, and whether one is set: the
// flag's own PTAH_* variable, else on a [Flag.NativeEnv] flag the native flag's
// variable. On a flag that declares [Flag.EmptyEnv], a value of either variable
// that names nothing is refused, so the native variable is read only when the
// flag's own is absent; on one that declares none, it is read when the flag's
// own is absent or empty.
func lookupFlagEnv(flag Flag) (found flagVariable, ok bool, err error) {
	found.name = envName("PTAH", flag.Name)
	found.value, ok = os.LookupEnv(found.name)
	if ok {
		if err := flag.EmptyEnv.Check(found.name, flag.Name, found.value); err != nil {
			return flagVariable{}, false, err
		}
	}
	if !flag.NativeEnv || flag.NativeName == "" || found.value != "" {
		return found, ok, nil
	}
	nativeName := envName("PTAH", flag.NativeName)
	native, present := os.LookupEnv(nativeName)
	if !present {
		return found, ok, nil
	}
	if err := flag.EmptyEnv.Check(nativeName, flag.NativeName, native); err != nil {
		return flagVariable{}, false, err
	}
	return flagVariable{name: nativeName, value: native}, true, nil
}

func envName(prefix, flagName string) string {
	name := strings.NewReplacer("-", "_", ".", "_").Replace(flagName)
	return strings.ToUpper(prefix + "_" + name)
}

func mapFlagValue(flag Flag, value string) (string, error) {
	if flag.MapValue == nil {
		return value, nil
	}
	return flag.MapValue(value)
}
