package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/mysqlroutine"
)

// TestFromCharacteristics_ReadsWhatAStatementStates pins the declared half of
// the round trip: what a procedure written in SQL states, read as the catalog
// reports the same procedure.
//
// Without reading the characteristics, a routine declared SQL SECURITY
// DEFINER and DETERMINISTIC reaches the model with the defaults, INVOKER and
// VOLATILE, and is created that way. A data access the volatility does not
// imply is kept beside it, so a procedure declared MODIFIES SQL DATA is not
// created READS SQL DATA.
func TestFromCharacteristics_ReadsWhatAStatementStates(t *testing.T) {
	for _, test := range []struct {
		name            string
		characteristics []string
		want            mysqlroutine.Stated
	}{
		{name: "nothing stated", characteristics: nil},
		{name: "invoker", characteristics: []string{"SQL SECURITY INVOKER"}, want: mysqlroutine.Stated{Security: "INVOKER"}},
		{name: "definer, spelled loosely", characteristics: []string{"sql  security\tdefiner"}, want: mysqlroutine.Stated{Security: "DEFINER"}},
		{name: "deterministic", characteristics: []string{"DETERMINISTIC"}, want: mysqlroutine.Stated{Volatility: "IMMUTABLE"}},
		{name: "deterministic with data access", characteristics: []string{"DETERMINISTIC", "READS SQL DATA"},
			want: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "READS SQL DATA"}},
		{name: "deterministic, no sql", characteristics: []string{"DETERMINISTIC NO SQL"},
			want: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "NO SQL"}},
		{name: "deterministic, contains sql", characteristics: []string{"DETERMINISTIC CONTAINS SQL"}, want: mysqlroutine.Stated{Volatility: "IMMUTABLE"}},
		{name: "not deterministic, no sql", characteristics: []string{"NOT DETERMINISTIC", "NO SQL"}, want: mysqlroutine.Stated{Volatility: "STABLE"}},
		{name: "no sql alone", characteristics: []string{"NO SQL"}, want: mysqlroutine.Stated{Volatility: "STABLE"}},
		{name: "reads sql data", characteristics: []string{"READS SQL DATA"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "modifies sql data", characteristics: []string{"MODIFIES SQL DATA"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA"}},
		{name: "contains sql", characteristics: []string{"CONTAINS SQL"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "CONTAINS SQL"}},
		{name: "not deterministic alone", characteristics: []string{"NOT DETERMINISTIC"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "CONTAINS SQL"}},
		{name: "the last one counts", characteristics: []string{"DETERMINISTIC", "SQL SECURITY DEFINER", "NOT DETERMINISTIC", "SQL SECURITY INVOKER", "READS SQL DATA"},
			want: mysqlroutine.Stated{Security: "INVOKER", Volatility: "VOLATILE"}},
		{name: "others are skipped", characteristics: []string{"COMMENT ' SQL SECURITY DEFINER NO SQL '", "LANGUAGE SQL"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			stated := mysqlroutine.FromCharacteristics(test.characteristics)

			c.Assert(stated, qt.Equals, test.want)
		})
	}
}

// TestFromCharacteristics_AFunctionKeepsWhatItStates reads a function's
// characteristics. A NOT DETERMINISTIC function keeps CONTAINS SQL and
// MODIFIES SQL DATA as well: whether a CREATE writes them back depends on the
// server ([mysqlroutine.WrittenDataAccess]), and the model keeps what the
// statement states.
func TestFromCharacteristics_AFunctionKeepsWhatItStates(t *testing.T) {
	for _, test := range []struct {
		name            string
		characteristics []string
		want            mysqlroutine.Stated
	}{
		{name: "not deterministic alone", characteristics: []string{"NOT DETERMINISTIC"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "CONTAINS SQL"}},
		{name: "contains sql", characteristics: []string{"NOT DETERMINISTIC CONTAINS SQL"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "CONTAINS SQL"}},
		{name: "modifies sql data", characteristics: []string{"MODIFIES SQL DATA"},
			want: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA"}},
		{name: "reads sql data", characteristics: []string{"NOT DETERMINISTIC READS SQL DATA"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "no sql", characteristics: []string{"NOT DETERMINISTIC NO SQL"}, want: mysqlroutine.Stated{Volatility: "STABLE"}},
		{name: "deterministic, modifies sql data", characteristics: []string{"DETERMINISTIC MODIFIES SQL DATA"},
			want: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "MODIFIES SQL DATA"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			stated := mysqlroutine.FromCharacteristics(test.characteristics)

			c.Assert(stated, qt.Equals, test.want)
		})
	}
}

// TestCharacteristics_HappyPath closes the round trip a renderer starts: what
// [mysqlroutine.Characteristics] writes for a routine's volatility and data
// access reads back as the same pair, for every cell the servers accept. A
// procedure's is written on every target; see
// TestCharacteristics_AFunctionInAnError1418Cell for a function's.
func TestCharacteristics_HappyPath(t *testing.T) {
	for _, test := range []struct {
		volatility, dataAccess string
		want                   string
		wantRead               mysqlroutine.Stated
	}{
		{volatility: "IMMUTABLE", want: "DETERMINISTIC", wantRead: mysqlroutine.Stated{Volatility: "IMMUTABLE"}},
		{volatility: "STABLE", want: "NOT DETERMINISTIC NO SQL", wantRead: mysqlroutine.Stated{Volatility: "STABLE"}},
		{volatility: "VOLATILE", want: "READS SQL DATA", wantRead: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{volatility: "", want: "READS SQL DATA", wantRead: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{volatility: "IMMUTABLE", dataAccess: "NO SQL", want: "DETERMINISTIC NO SQL",
			wantRead: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "NO SQL"}},
		{volatility: "IMMUTABLE", dataAccess: "reads  sql data", want: "DETERMINISTIC READS SQL DATA",
			wantRead: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "READS SQL DATA"}},
		{volatility: "IMMUTABLE", dataAccess: "MODIFIES SQL DATA", want: "DETERMINISTIC MODIFIES SQL DATA",
			wantRead: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "MODIFIES SQL DATA"}},
		{volatility: "VOLATILE", dataAccess: "MODIFIES SQL DATA", want: "NOT DETERMINISTIC MODIFIES SQL DATA",
			wantRead: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA"}},
		{volatility: "VOLATILE", dataAccess: "CONTAINS SQL", want: "NOT DETERMINISTIC CONTAINS SQL",
			wantRead: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "CONTAINS SQL"}},
		{volatility: "", dataAccess: "MODIFIES SQL DATA", want: "NOT DETERMINISTIC MODIFIES SQL DATA",
			wantRead: mysqlroutine.Stated{Volatility: "VOLATILE", DataAccess: "MODIFIES SQL DATA"}},
	} {
		t.Run(test.volatility+"/"+test.dataAccess, func(t *testing.T) {
			c := qt.New(t)

			written, err := mysqlroutine.Characteristics("procedure", test.volatility, test.dataAccess, capability.MySQL84())

			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.Equals, test.want)
			c.Assert(mysqlroutine.FromCharacteristics([]string{written}), qt.Equals, test.wantRead)
		})
	}
}

// TestCharacteristics_AFunctionInAnError1418Cell writes a NOT DETERMINISTIC
// function's CONTAINS SQL or MODIFIES SQL DATA where the target accepts it,
// and the volatility's READS SQL DATA where it is not known to: with binary
// logging on and log_bin_trust_function_creators off, MySQL 26.10 and MariaDB
// 12.3 refuse the cell with Error 1418.
func TestCharacteristics_AFunctionInAnError1418Cell(t *testing.T) {
	for _, test := range []struct {
		name, volatility, dataAccess string
		unchecked                    bool
		want                         string
	}{
		{name: "contains sql, accepted", volatility: "VOLATILE", dataAccess: "CONTAINS SQL", unchecked: true,
			want: "NOT DETERMINISTIC CONTAINS SQL"},
		{name: "modifies sql data, accepted", volatility: "", dataAccess: "MODIFIES SQL DATA", unchecked: true,
			want: "NOT DETERMINISTIC MODIFIES SQL DATA"},
		{name: "contains sql, not known to be accepted", volatility: "VOLATILE", dataAccess: "CONTAINS SQL",
			want: "READS SQL DATA"},
		{name: "modifies sql data, not known to be accepted", volatility: "", dataAccess: "MODIFIES SQL DATA",
			want: "READS SQL DATA"},
		{name: "deterministic, on any target", volatility: "IMMUTABLE", dataAccess: "MODIFIES SQL DATA",
			want: "DETERMINISTIC MODIFIES SQL DATA"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written, err := mysqlroutine.Characteristics("function", test.volatility, test.dataAccess,
				capability.MySQL84().With(capability.UncheckedFunctionDataAccess, test.unchecked))

			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.Equals, test.want)
		})
	}
}

// TestCharacteristics_FailurePath refuses a data access no cell writes with
// the volatility, which would read back as another volatility and be planned
// on every run, and one the engines do not have.
func TestCharacteristics_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, kind, volatility, dataAccess string
		wantErr                            string
	}{
		{name: "stable reads", kind: "procedure", volatility: "STABLE", dataAccess: "READS SQL DATA",
			wantErr: `a STABLE routine cannot state READS SQL DATA: the pair reads back as volatility VOLATILE, since STABLE is written NOT DETERMINISTIC NO SQL`},
		{name: "volatile no sql", kind: "procedure", volatility: "VOLATILE", dataAccess: "NO SQL",
			wantErr: `a VOLATILE routine cannot state NO SQL: the pair reads back as volatility STABLE, since STABLE is written NOT DETERMINISTIC NO SQL`},
		{name: "unknown", kind: "procedure", volatility: "IMMUTABLE", dataAccess: "WRITES SQL",
			wantErr: `unknown routine data access "WRITES SQL": MySQL and MariaDB have NO SQL, CONTAINS SQL, READS SQL DATA and MODIFIES SQL DATA`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written, err := mysqlroutine.Characteristics(test.kind, test.volatility, test.dataAccess,
				capability.MySQL84().With(capability.UncheckedFunctionDataAccess, true))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(written, qt.Equals, "")
		})
	}
}

// TestKeptDataAccess_KeepsOnlyWhatTheVolatilityDoesNotImply reads each cell
// the catalog reports. The implied data access is left out, so a routine a
// declaration without one created compares equal to it. Every other one is
// kept, a NOT DETERMINISTIC function's included.
func TestKeptDataAccess_KeepsOnlyWhatTheVolatilityDoesNotImply(t *testing.T) {
	for _, test := range []struct {
		deterministic, reported string
		want                    string
	}{
		{deterministic: "YES", reported: "CONTAINS SQL"},
		{deterministic: "YES", reported: "NO SQL", want: "NO SQL"},
		{deterministic: "YES", reported: "READS SQL DATA", want: "READS SQL DATA"},
		{deterministic: "YES", reported: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
		{deterministic: "NO", reported: "NO SQL"},
		{deterministic: "NO", reported: "READS SQL DATA"},
		{deterministic: "NO", reported: "CONTAINS SQL", want: "CONTAINS SQL"},
		{deterministic: "NO", reported: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
	} {
		t.Run(test.deterministic+"/"+test.reported, func(t *testing.T) {
			c := qt.New(t)
			volatility := mysqlroutine.VolatilityFromCatalog(test.deterministic, test.reported)

			got := mysqlroutine.KeptDataAccess(volatility, test.reported)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestWrittenDataAccess_KeepsWhatTheTargetAccepts reads what a CREATE writes
// for each kept data access, and what it cannot keep. Only a NOT
// DETERMINISTIC function with CONTAINS SQL or MODIFIES SQL DATA depends on
// the target: Error 1418 refuses it with binary logging on and
// log_bin_trust_function_creators off.
func TestWrittenDataAccess_KeepsWhatTheTargetAccepts(t *testing.T) {
	for _, test := range []struct {
		name, kind, volatility, access string
		unchecked                      bool
		wantWritten, wantLost          string
	}{
		{name: "function contains sql, not known", kind: "function", volatility: "VOLATILE", access: "CONTAINS SQL",
			wantLost: "CONTAINS SQL"},
		{name: "function modifies, not known", kind: "function", volatility: "VOLATILE", access: "modifies  sql data",
			wantLost: "MODIFIES SQL DATA"},
		{name: "function modifies, no volatility, not known", kind: "function", access: "MODIFIES SQL DATA",
			wantLost: "MODIFIES SQL DATA"},
		{name: "function contains sql, accepted", kind: "function", volatility: "VOLATILE", access: "CONTAINS SQL",
			unchecked: true, wantWritten: "CONTAINS SQL"},
		{name: "procedure contains sql", kind: "procedure", volatility: "VOLATILE", access: "CONTAINS SQL",
			wantWritten: "CONTAINS SQL"},
		{name: "deterministic function", kind: "function", volatility: "IMMUTABLE", access: "MODIFIES SQL DATA",
			wantWritten: "MODIFIES SQL DATA"},
		{name: "implied", kind: "function", volatility: "VOLATILE", access: "READS SQL DATA"},
		{name: "none", kind: "function", volatility: "VOLATILE"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written, lost := mysqlroutine.WrittenDataAccess(test.kind, test.volatility, test.access,
				capability.MySQL84().With(capability.UncheckedFunctionDataAccess, test.unchecked))

			c.Assert(written, qt.Equals, test.wantWritten)
			c.Assert(lost, qt.Equals, test.wantLost)
		})
	}
}
