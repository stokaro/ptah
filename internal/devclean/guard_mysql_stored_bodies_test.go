package devclean_test

import (
	"context"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/dataext"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
)

// In a MySQL or MariaDB dev database, the guard reads the statements of a
// trigger or a stored function and holds each to the rules it holds a
// statement of the history to. The guards below run in the database dev as
// 'replay'@'%'; see replaySession.

// storedBodiesRead are definitions whose body the guard reads and accepts.
var storedBodiesRead = []struct {
	name, statement string
}{
	{name: "trigger that writes its own database", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO audit VALUES (NEW.id)"},
	{name: "trigger that sets a column", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW SET NEW.code = UPPER(NEW.code)"},
	{name: "trigger with a compound body", statement: "CREATE TRIGGER items_bu BEFORE UPDATE ON items FOR EACH ROW BEGIN " +
		"IF NEW.n < 0 THEN SET NEW.n = 0; ELSEIF NEW.n > 9 THEN SET NEW.n = 9; END IF; INSERT INTO audit VALUES (NEW.id); END"},
	{name: "trigger named in the dev database", statement: "CREATE TRIGGER dev.items_ai AFTER INSERT ON dev.items FOR EACH ROW INSERT INTO dev.audit VALUES (NEW.id)"},
	{name: "trigger ordered after another", statement: "CREATE TRIGGER items_ai2 AFTER INSERT ON items FOR EACH ROW FOLLOWS items_ai INSERT INTO audit VALUES (NEW.id)"},
	{name: "trigger MariaDB replaces", statement: "CREATE OR REPLACE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO audit VALUES (NEW.id)"},
	{name: "trigger created if it does not exist", statement: "CREATE TRIGGER IF NOT EXISTS items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"},
	{name: "function created if it does not exist", statement: "CREATE FUNCTION IF NOT EXISTS one() RETURNS INT DETERMINISTIC RETURN 1"},
	{name: "trigger that reads another database", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW SET NEW.n = (SELECT COUNT(*) FROM archive.t)"},
	{name: "trigger that writes a column named language", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW " +
		"INSERT INTO audit (id, language) VALUES (NEW.id, NEW.language)"},
	{name: "trigger the session's account defines", statement: "CREATE DEFINER = 'replay'@'%' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO audit VALUES (NEW.id)"},
	{name: "function of one RETURN", statement: "CREATE FUNCTION add_one(i INT) RETURNS INT DETERMINISTIC RETURN i + 1"},
	{name: "function that writes its own database", statement: "CREATE FUNCTION bump() RETURNS INT MODIFIES SQL DATA BEGIN UPDATE counters SET n = n + 1; RETURN 1; END"},
	{name: "function with a handler", statement: "CREATE FUNCTION safe() RETURNS INT MODIFIES SQL DATA BEGIN " +
		"DECLARE CONTINUE HANDLER FOR SQLEXCEPTION INSERT INTO errors VALUES (1); INSERT INTO audit VALUES (1); RETURN 1; END"},
	{name: "function that reads a column named language", statement: "CREATE FUNCTION english() RETURNS INT READS SQL DATA " +
		"RETURN (SELECT COUNT(*) FROM items WHERE language = 'en')"},
	{name: "function in SQL", statement: "CREATE FUNCTION one() RETURNS INT LANGUAGE SQL DETERMINISTIC RETURN 1"},
	{name: "function CURRENT_USER defines", statement: "CREATE DEFINER = CURRENT_USER FUNCTION one() RETURNS INT DETERMINISTIC RETURN 1"},
	{name: "function CURRENT_USER() defines", statement: "CREATE DEFINER = CURRENT_USER() FUNCTION one() RETURNS INT DETERMINISTIC RETURN 1"},
}

func TestReplayGuardMySQLStoredBodies_HappyPath(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		guard := mysqlGuard(qt.New(t), dialect, devclean.ReplayRealmDatabase)
		for _, test := range storedBodiesRead {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(guard.ValidateStatement(test.statement), qt.IsNil)
			})
		}
	}
}

// storedBodiesRefused are definitions the guard refuses, each with the
// operation the refusal names: a body it does not read names the definition
// alone, and a body it reads names what refused it.
var storedBodiesRefused = []struct {
	name, statement, refused string
}{
	{name: "procedure", statement: "CREATE PROCEDURE p() BEGIN DELETE FROM audit; END", refused: "CREATE executable stored body"},
	{name: "event", statement: "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM audit", refused: "CREATE executable stored body"},
	{name: "function changed", statement: "ALTER FUNCTION add_one COMMENT 'adds one'", refused: "ALTER executable stored body"},
	{name: "loadable function", statement: "CREATE FUNCTION sys_exec RETURNS integer SONAME 'lib_mysqludf_sys.so'", refused: "CREATE executable stored body"},
	{name: "aggregate function", statement: "CREATE AGGREGATE FUNCTION total(x INT) RETURNS INT BEGIN " +
		"DECLARE s INT DEFAULT 0; DECLARE CONTINUE HANDLER FOR NOT FOUND RETURN s; LOOP FETCH GROUP NEXT ROW; SET s = s + x; END LOOP; END",
		refused: "CREATE executable stored body"},
	{name: "function in another language", statement: "CREATE FUNCTION js() RETURNS INT LANGUAGE JAVASCRIPT AS $$ return 1 $$",
		refused: "CREATE executable stored body"},
	{name: "function whose language is a string", statement: "CREATE FUNCTION js() RETURNS INT LANGUAGE 'JAVASCRIPT' AS 'return 1'",
		refused: "CREATE executable stored body"},
	{name: "trigger another account defines", statement: "CREATE DEFINER = 'root'@'localhost' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id",
		refused: "CREATE executable stored body"},
	{name: "trigger the session's user on another host defines", statement: "CREATE DEFINER = 'replay'@'localhost' TRIGGER items_ai AFTER INSERT ON items " +
		"FOR EACH ROW SET @last = NEW.id", refused: "CREATE executable stored body"},
	{name: "trigger the session's user with an empty host defines", statement: "CREATE DEFINER = 'replay'@'' TRIGGER items_ai AFTER INSERT ON items " +
		"FOR EACH ROW SET @last = NEW.id", refused: "CREATE executable stored body"},
	{name: "trigger a user padded with a space defines", statement: "CREATE DEFINER = ' replay'@'%' TRIGGER items_ai AFTER INSERT ON items " +
		"FOR EACH ROW SET @last = NEW.id", refused: "CREATE executable stored body"},
	{name: "trigger whose table cannot be read", statement: "CREATE TRIGGER items_ai AFTER INSERT ON", refused: "CREATE executable stored body"},
	{name: "trigger CURRENT_ROLE defines", statement: "CREATE DEFINER = CURRENT_ROLE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id",
		refused: "CREATE executable stored body"},
	{name: "trigger a name without a host defines", statement: "CREATE DEFINER = replay TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id",
		refused: "CREATE executable stored body"},
	{name: "trigger on a table of another database", statement: "CREATE TRIGGER items_ai AFTER INSERT ON archive.items FOR EACH ROW SET @last = NEW.id",
		refused: `CREATE executable stored body with cross-database target "archive.items"`},
	{name: "trigger named in another database", statement: "CREATE TRIGGER archive.items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id",
		refused: `CREATE executable stored body with cross-database target "archive.items_ai"`},
	{name: "function named in another database", statement: "CREATE FUNCTION archive.one() RETURNS INT DETERMINISTIC RETURN 1",
		refused: `CREATE executable stored body with cross-database target "archive.one"`},
	{name: "trigger that writes another database", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO archive.audit VALUES (NEW.id)",
		refused: `CREATE executable stored body with cross-database target "archive.audit"`},
	{name: "trigger that writes another database in a branch", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW BEGIN " +
		"IF NEW.n > 0 THEN SET NEW.n = 0; ELSE DELETE FROM archive.t; END IF; END",
		refused: `CREATE executable stored body with cross-database target "archive.t"`},
	{name: "trigger whose handler writes another database", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW BEGIN " +
		"DECLARE CONTINUE HANDLER FOR SQLSTATE '23000' DELETE FROM archive.t; SET NEW.n = 0; END",
		refused: `CREATE executable stored body with cross-database target "archive.t"`},
	{name: "function that calls a function of another database", statement: "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN archive.g()",
		refused: `CREATE executable stored body with cross-database target "archive.g"`},
	{name: "trigger whose condition calls a function of another database", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW BEGIN " +
		"IF archive.g() THEN SET NEW.n = 0; END IF; END",
		refused: `CREATE executable stored body with cross-database target "archive.g"`},
	{name: "trigger that advances a sequence of another database", statement: "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW " +
		"SET NEW.id = NEXT VALUE FOR archive.s", refused: `CREATE executable stored body with cross-database target "archive.s"`},
	{name: "trigger that calls a procedure", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW CALL copy_item(NEW.id)",
		refused: "CREATE executable stored body with CALL sublanguage"},
	{name: "trigger that writes a file", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SELECT NEW.id INTO OUTFILE '/tmp/items'",
		refused: "CREATE executable stored body with external file operation"},
	{name: "trigger that sets a global variable", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET GLOBAL max_connect_errors = 101",
		refused: "CREATE executable stored body with global or persistent SET"},
	{name: "function that ends a session", statement: "CREATE FUNCTION stop() RETURNS INT NO SQL BEGIN KILL 1; RETURN 1; END",
		refused: "CREATE executable stored body with KILL"},
	{name: "trigger created if it does not exist on a table of another database", statement: "CREATE TRIGGER IF NOT EXISTS items_ai " +
		"AFTER INSERT ON archive.items FOR EACH ROW SET @last = NEW.id", refused: `CREATE executable stored body with cross-database target "archive.items"`},
	{name: "function created if it does not exist in another database", statement: "CREATE FUNCTION IF NOT EXISTS archive.one() RETURNS INT DETERMINISTIC RETURN 1",
		refused: `CREATE executable stored body with cross-database target "archive.one"`},
	{name: "trigger that creates an object the guard cannot read", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW " +
		"CREATE LIBRARY lib LANGUAGE JAVASCRIPT AS 'export function f() {}'",
		refused: "CREATE executable stored body with CREATE statement whose object kind cannot be read"},
	{name: "trigger that creates a temporary table", statement: "CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW CREATE TEMPORARY TABLE scratch (id INT)",
		refused: "CREATE executable stored body with TEMP object"},
}

func TestReplayGuardMySQLStoredBodies_FailurePath(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		guard := mysqlGuard(qt.New(t), dialect, devclean.ReplayRealmDatabase)
		for _, test := range storedBodiesRefused {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(guard.ValidateStatement(test.statement), qt.ErrorMatches,
					dialect+` migration replay rejects `+regexp.QuoteMeta(test.refused)+
						` because its effects cannot be confined to the disposable database realm.*`)
			})
		}
	}
}

// A guard that read no session cannot tell the account a DEFINER clause
// names from the run's, the anonymous account on an empty host among them,
// so it refuses the body; one without the clause it reads.
func TestReplayGuardMySQLStoredBodies_DefinerWithoutASession(t *testing.T) {
	c := qt.New(t)
	guard := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "dev"}, devclean.ReplayRealmDatabase)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = 'replay'@'%' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"),
		qt.ErrorMatches, `mysql migration replay rejects CREATE executable stored body because .*`)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = ''@'' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"),
		qt.ErrorMatches, `mysql migration replay rejects CREATE executable stored body because .*`)
	c.Assert(guard.ValidateStatement("CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"), qt.IsNil)
}

// A dev URL that names no database gives the run every user database, and a
// stored body there stays refused whatever its statements are.
func TestReplayGuardMySQLStoredBodies_WholeServerKeepsThemRefused(t *testing.T) {
	c := qt.New(t)
	guard := forSession(c, devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.MySQL}, devclean.ReplayRealmServerDatabases))
	c.Assert(guard.ValidateStatement("CREATE TRIGGER dev.items_ai AFTER INSERT ON dev.items FOR EACH ROW INSERT INTO dev.audit VALUES (NEW.id)"),
		qt.ErrorMatches, `mysql migration replay rejects CREATE executable stored body because .*`)
}

// accountSession is replaySession for a session that runs as account.
type accountSession struct {
	account string
}

func (s accountSession) QueryRowContext(context.Context, string, ...any) dataext.Row {
	return replaySessionRow{"utf8mb4", s.account, "[]"}
}

// A session whose account row has an empty host, which MySQL keeps as a host
// of its own, is matched by no DEFINER clause: 'replay'@'%' is another
// account there.
func TestReplayGuardMySQLStoredBodies_SessionWithAnEmptyHost(t *testing.T) {
	c := qt.New(t)
	guard, err := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "dev"}, devclean.ReplayRealmDatabase).
		BindSessionForTest(c.Context(), accountSession{account: "replay@"})
	c.Assert(err, qt.IsNil)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = 'replay'@'%' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"),
		qt.ErrorMatches, `mysql migration replay rejects CREATE executable stored body because .*`)
	c.Assert(guard.ValidateStatement("CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"), qt.IsNil)
}

// A host compares in either case, as the server compares it.
func TestReplayGuardMySQLStoredBodies_DefinerHostInAnotherCase(t *testing.T) {
	c := qt.New(t)
	guard, err := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "dev"}, devclean.ReplayRealmDatabase).
		BindSessionForTest(c.Context(), accountSession{account: "replay@localhost"})
	c.Assert(err, qt.IsNil)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = 'replay'@'LOCALHOST' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"), qt.IsNil)
}

// A DEFINER clause is read where the server reads it, so an account whose
// user is spelled like a kind of object does not stand in for the trigger's
// name, and the table the trigger is on is still checked.
func TestReplayGuardMySQLStoredBodies_DefinerSpelledLikeAKind(t *testing.T) {
	c := qt.New(t)
	guard, err := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "dev"}, devclean.ReplayRealmDatabase).
		BindSessionForTest(c.Context(), accountSession{account: "table@%"})
	c.Assert(err, qt.IsNil)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = 'table'@'%' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id"), qt.IsNil)
	c.Assert(guard.ValidateStatement("CREATE DEFINER = 'table'@'%' TRIGGER items_ai AFTER INSERT ON archive.items FOR EACH ROW SET @last = NEW.id"),
		qt.ErrorMatches, `mysql migration replay rejects CREATE executable stored body with cross-database target "archive.items" because .*`)
}
