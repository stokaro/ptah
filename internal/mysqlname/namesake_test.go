package mysqlname_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlname"
)

// The message of a refusal of namesakes names what met them, the names, the
// one the server reaches by either spelling, and the way out that fits what
// met them: another selection, another URL, or leaving the database out.
func TestFoldedNamesakeError_Message(t *testing.T) {
	const cause = `, which the server holds as separate names although it folds names and reads them all as "nm2": ` +
		`a server started with lower_case_table_names 1 or 2 holds such names only when the setting was raised ` +
		`after they were created, and a statement that names any of them reaches "nm2", so the run is refused; ` +
		`drop or rename all but one of them under the setting they were created with, or `
	tests := []struct {
		name    string
		refusal mysqlname.FoldedNamesakeError
		want    string
	}{
		{
			name:    "a read",
			refusal: mysqlname.FoldedNamesakeError{Names: []string{"NM2", "nm2"}},
			want:    `the read covers "NM2" and "nm2"` + cause + `leave their database out of the run`,
		},
		{
			name:    "a selector",
			refusal: mysqlname.FoldedNamesakeError{Selector: "nm2", Names: []string{"NM2", "nm2"}},
			want:    `selector "nm2" meets "NM2" and "nm2"` + cause + `select neither with --schemas or --include`,
		},
		{
			name:    "a URL",
			refusal: mysqlname.FoldedNamesakeError{URLDatabase: "NM2", Names: []string{"NM2", "nm2"}},
			want:    `database "NM2" in the URL meets "NM2" and "nm2"` + cause + `name another database in the URL`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.refusal.Error(), qt.Equals, test.want)
		})
	}
}

// HeldNamesakes groups names by the server's lowering: the first group in
// byte order of the lowered name, sorted. Letters the server's case table
// keeps apart are no group: ẞ and ß, and s and ſ.
func TestHeldNamesakes(t *testing.T) {
	tests := []struct {
		name string
		held []string
		want []string
	}{
		{name: "two spellings of one name", held: []string{"nm2", "plain", "NM2"}, want: []string{"NM2", "nm2"}},
		{name: "the first group in lowered order", held: []string{"b", "B", "A", "a"}, want: []string{"A", "a"}},
		{name: "a qualified table", held: []string{"db.T", "db.t"}, want: []string{"db.T", "db.t"}},
		{name: "letters the server keeps apart", held: []string{"ẞ", "ß", "s", "ſ"}},
		{name: "one spelling held twice", held: []string{"nm2", "nm2"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(mysqlname.HeldNamesakes(test.held), qt.DeepEquals, test.want)
		})
	}
}
