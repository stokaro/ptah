package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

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

			stated := mysqlroutine.FromCharacteristics("procedure", test.characteristics)

			c.Assert(stated, qt.Equals, test.want)
		})
	}
}

// TestFromCharacteristics_AFunctionKeepsOnlyWhatEveryServerAccepts reads a
// function's characteristics. A NOT DETERMINISTIC function keeps no data
// access: written back NOT DETERMINISTIC CONTAINS SQL or MODIFIES SQL DATA,
// MySQL 26.10 with binary logging refuses it with Error 1418. A DETERMINISTIC
// function keeps it.
func TestFromCharacteristics_AFunctionKeepsOnlyWhatEveryServerAccepts(t *testing.T) {
	for _, test := range []struct {
		name            string
		characteristics []string
		want            mysqlroutine.Stated
	}{
		{name: "not deterministic alone", characteristics: []string{"NOT DETERMINISTIC"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "contains sql", characteristics: []string{"NOT DETERMINISTIC CONTAINS SQL"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "modifies sql data", characteristics: []string{"MODIFIES SQL DATA"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "reads sql data", characteristics: []string{"NOT DETERMINISTIC READS SQL DATA"}, want: mysqlroutine.Stated{Volatility: "VOLATILE"}},
		{name: "no sql", characteristics: []string{"NOT DETERMINISTIC NO SQL"}, want: mysqlroutine.Stated{Volatility: "STABLE"}},
		{name: "deterministic, modifies sql data", characteristics: []string{"DETERMINISTIC MODIFIES SQL DATA"},
			want: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "MODIFIES SQL DATA"}},
		{name: "deterministic, no sql", characteristics: []string{"DETERMINISTIC NO SQL"},
			want: mysqlroutine.Stated{Volatility: "IMMUTABLE", DataAccess: "NO SQL"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			stated := mysqlroutine.FromCharacteristics("function", test.characteristics)

			c.Assert(stated, qt.Equals, test.want)
		})
	}
}

// TestCharacteristics_HappyPath closes the round trip a renderer starts: what
// [mysqlroutine.Characteristics] writes for a procedure's volatility and data
// access reads back as the same pair, for every cell the servers accept.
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

			written, err := mysqlroutine.Characteristics("procedure", test.volatility, test.dataAccess)

			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.Equals, test.want)
			c.Assert(mysqlroutine.FromCharacteristics("procedure", []string{written}), qt.Equals, test.wantRead)
		})
	}
}

// TestCharacteristics_FailurePath refuses a data access no cell writes with
// the volatility, which would read back as another volatility and be planned
// on every run, one the engines do not have, and a NOT DETERMINISTIC
// function's data access, which a server with binary logging refuses with
// Error 1418.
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
		{name: "volatile function modifies", kind: "function", volatility: "VOLATILE", dataAccess: "MODIFIES SQL DATA",
			wantErr: `a VOLATILE function cannot state MODIFIES SQL DATA: written NOT DETERMINISTIC MODIFIES SQL DATA, a server ` +
				`with binary logging and log_bin_trust_function_creators off refuses it with Error 1418; declare the function ` +
				`IMMUTABLE or leave the data access out`},
		{name: "volatile function contains", kind: "function", volatility: "", dataAccess: "CONTAINS SQL",
			wantErr: `a VOLATILE function cannot state CONTAINS SQL: .*Error 1418.*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			written, err := mysqlroutine.Characteristics(test.kind, test.volatility, test.dataAccess)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(written, qt.Equals, "")
		})
	}
}

// TestKeptDataAccess_KeepsOnlyWhatTheVolatilityDoesNotImply reads each cell
// the catalog reports. The implied data access is left out, so a routine a
// declaration without one created compares equal to it. A function keeps a
// data access only where it is DETERMINISTIC: the other two cells are ones a
// server with binary logging refuses with Error 1418.
func TestKeptDataAccess_KeepsOnlyWhatTheVolatilityDoesNotImply(t *testing.T) {
	for _, test := range []struct {
		kind, deterministic, reported string
		want                          string
	}{
		{kind: "procedure", deterministic: "YES", reported: "CONTAINS SQL"},
		{kind: "procedure", deterministic: "YES", reported: "NO SQL", want: "NO SQL"},
		{kind: "procedure", deterministic: "YES", reported: "READS SQL DATA", want: "READS SQL DATA"},
		{kind: "procedure", deterministic: "YES", reported: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
		{kind: "procedure", deterministic: "NO", reported: "NO SQL"},
		{kind: "procedure", deterministic: "NO", reported: "READS SQL DATA"},
		{kind: "procedure", deterministic: "NO", reported: "CONTAINS SQL", want: "CONTAINS SQL"},
		{kind: "procedure", deterministic: "NO", reported: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
		{kind: "function", deterministic: "YES", reported: "NO SQL", want: "NO SQL"},
		{kind: "function", deterministic: "YES", reported: "MODIFIES SQL DATA", want: "MODIFIES SQL DATA"},
		{kind: "function", deterministic: "NO", reported: "CONTAINS SQL"},
		{kind: "function", deterministic: "NO", reported: "MODIFIES SQL DATA"},
	} {
		t.Run(test.kind+"/"+test.deterministic+"/"+test.reported, func(t *testing.T) {
			c := qt.New(t)
			volatility := mysqlroutine.VolatilityFromCatalog(test.deterministic, test.reported)

			got := mysqlroutine.KeptDataAccess(test.kind, volatility, test.reported)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
