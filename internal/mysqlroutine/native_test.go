package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlroutine"
)

// TestNativeFunction_HappyPath pins names a bare call reaches as a built-in
// function on MySQL or MariaDB, in any letter case, among them functions only
// one engine has and the ones whose help topic carries the word FUNCTION.
func TestNativeFunction_HappyPath(t *testing.T) {
	for _, name := range []string{"abs", "ABS", " lower ", "if", "replace", "json_extract", "nextval", "uuid_to_bin", "group_concat", "VEC_FromText", "vec_distance_cosine", "kdf"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.NativeFunction(name), qt.IsTrue)
		})
	}
}

// TestNativeFunction_FailurePath pins names no engine builds in, which a bare
// call reaches as a stored function, and the operator words a help topic
// lists that are not functions.
func TestNativeFunction_FailurePath(t *testing.T) {
	for _, name := range []string{"f", "app_total", "", "and", "like", "regexp"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.NativeFunction(name), qt.IsFalse)
		})
	}
}
