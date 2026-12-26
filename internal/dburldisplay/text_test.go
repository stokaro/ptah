package dburldisplay_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dburldisplay"
)

func TestFormatText_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{
			name: "a URL in a sentence",
			text: "Compare postgres://app:S3cretPw@db.prod:5432/app with the models.",
			want: "Compare postgres://app:***@db.prod:5432/app with the models.",
		},
		{
			name: "a URL at the end of a sentence",
			text: "Read postgres://app:S3cretPw@db.prod/app.",
			want: "Read postgres://app:***@db.prod/app.",
		},
		{
			name: "a URL with a host alone at the end of a sentence",
			text: "Is it postgres://app:S3cretPw@localhost? Ask bob@example.com or x@y.",
			want: "Is it postgres://app:***@localhost? Ask bob@example.com or x@y.",
		},
		{
			name: "a host alone and a mail address",
			text: "postgres://app:S3cretPw@localhost belongs to bob@example.com",
			want: "postgres://app:***@localhost belongs to bob@example.com",
		},
		{
			name: "reserved characters and a space",
			text: "Compare postgres://app:s3cr%et/p@ss word@db.prod:5432/app with the models.",
			want: "Compare postgres://app:***@db.prod:5432/app with the models.",
		},
		{
			name: "a space and no other reserved character",
			text: "Compare postgres://app:s3cr et@db/app with a@b.c",
			want: "Compare postgres://app:***@db/app with a@b.c",
		},
		{
			name: "a # and an escaped password",
			text: "one postgres://app:s3cr#et@db/a two mysql://app:s3%2Fcr%40et@db:3306/b end",
			want: "one postgres://app:***@db/a two mysql://app:***@db:3306/b end",
		},
		{
			name: "a short password",
			text: "postgres://app:x@db:5432/execute x",
			want: "postgres://app:***@db:5432/execute x",
		},
		{
			name: "a quoted URL with a space in its password",
			text: `parse "postgres://app:s3cr et@db/app": invalid character`,
			want: `parse "postgres://app:***@db/app": invalid character`,
		},
		{
			name: "a JSON document",
			text: `{"a":"postgres://app:S3cretPw@db/app","owner":"x@y.z"}`,
			want: `{"a":"postgres://app:***@db/app","owner":"x@y.z"}`,
		},
		{
			name: "a secret query parameter keeps the others in their order",
			text: "open sqlite://l.db?mode=rw&password=s3cr%25et+x&cache=shared now",
			want: "open sqlite://l.db?mode=rw&password=***&cache=shared now",
		},
		{
			name: "two addresses with one separator",
			text: "postgres://a:S3cretOne@h1/d,postgres://b:S3cretTwo@h2/d",
			want: "postgres://a:***@h1/d,postgres://b:***@h2/d",
		},
		{
			name: "a driver DSN",
			text: "use app:s3cr/et@tcp(db:3306)/shop?parseTime=true please",
			want: "use app:***@tcp(db:3306)/shop?parseTime=true please",
		},
		{
			name: "a quoted driver DSN with a space in its password",
			text: `dsn: "app:s3cr et@tcp(db:3306)/shop" was refused`,
			want: `dsn: "app:***@tcp(db:3306)/shop" was refused`,
		},
		{
			name: "a keyword/value string",
			text: "try host=db user=app password='s3cr et' dbname=shop or not",
			want: "try host=db user=app password=*** dbname=shop or not",
		},
		{
			name: "a web address with a secret parameter",
			text: "GET https://api.example:8443/v1/@me?token=s3cr%2Fet&page=2 failed",
			want: "GET https://api.example:8443/v1/@me?token=***&page=2 failed",
		},
		{
			name: "a registry password before a digest",
			text: "pull oci://bob:s3cr/et@ghcr.io/acme/app@" + digest + ".",
			want: "pull oci://bob:***@ghcr.io/acme/app@" + digest + ".",
		},
		{
			name: "a keyword/value string with spaces",
			text: "try host = db user = app password = s3cr%et/x dbname = shop or not",
			want: "try host = db user = app password = *** dbname = shop or not",
		},
		{
			name: "SQL Server's JDBC address",
			text: "open jdbc:sqlserver://db:1433;databaseName=shop;user=app;password=s3cr%et/x#1;encrypt=true now",
			want: "open jdbc:sqlserver://db:1433;databaseName=shop;user=app;password=***;encrypt=true now",
		},
		{
			name: "a JDBC address with no port",
			text: "jdbc:sqlserver://db;password={s3cr}et}}x};user=app",
			want: "jdbc:sqlserver://db;password=***;user=app",
		},
		{
			name: "a driver DSN of a network a program registered",
			text: "at 10:30 open app:s3cr/et@corp(db)/shop",
			want: "at 10:30 open app:***@corp(db)/shop",
		},
		{
			name: "a password that reads as a name, a call or a comparison",
			text: "host=db user=app password=my.secret_1 or user=app password=s3cr(et) or user=app password==s3cret",
			want: "host=db user=app password=*** or user=app password=*** or user=app password=***",
		},
		{
			name: "a password beside a column",
			text: "SET user = excluded.user, password = 's3cr%et' and token",
			want: "SET user = excluded.user, password = *** and token",
		},
		{
			name: "a gRPC address whose password starts as a port",
			text: "open grpcs://bob:12/s3cr%et@h/db and postgis://bob:12/s3cr@h/db",
			want: "open grpcs://bob:***@h/db and postgis://bob:***@h/db",
		},
		{
			name: "an address inside a web address",
			text: "GET https://host:8080/a@b?contact=me@corp.com&next=https://bob:s3cr%et@h/x",
			want: "GET https://host:8080/a@b?contact=me@corp.com&next=https://bob:***@h/x",
		},
		{
			name: "a password that holds a setting",
			text: "open postgres://bob:s3cr%et&word=x9%y@db/shop now",
			want: "open postgres://bob:***@db/shop now",
		},
		{
			name: "an environment assignment",
			text: "export DATABASE_URL=app:s3cr/et@tcp(db:3306)/shop; run",
			want: "export DATABASE_URL=app:***@tcp(db:3306)/shop; run",
		},
		{
			name: "an ADO string",
			text: "Server=db,1433;User Id=app;Password=s3cr@et;Database=shop",
			want: "Server=db,1433;User Id=app;Password=***;Database=shop",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := dburldisplay.FormatText(test.text)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(dburldisplay.FormatText(got), qt.Equals, got)
		})
	}
}

func TestFormatText_KeepsATextWithNothingToHide(t *testing.T) {
	texts := []string{
		"",
		"who owns a:b@example.com?",
		"clone git@github.com:acme/x.git and see https://example.com:8080/a@b",
		"postgres://db.internal:5432/app and postgres://app@db/shop",
		"oci://redacted@ghcr.io/acme carries credentials",
		"sqlite://l.db?password=redacted&mode=rw",
		"host=db password=redacted",
		"SELECT * FROM users WHERE user = 'x' AND password = $1",
		"UPDATE users SET user = 'x', password = ? WHERE id = 1",
		"SELECT 1 FROM users u WHERE user = 'x' AND (password = 'x' OR u.password = 'y')",
		`if user == nil || password == "" {`,
		`if user=="" || password=="x" {`,
		`user = find(id); if password == cfg {`,
		"INSERT INTO a (user, password) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET user = excluded.user, password = excluded.password;",
		`SET user=excluded.user,password=excluded."password" WHERE true`,
		"SET NEW.user = OLD.user, password = NEW.password;",
		"user = req.User, password = req.Auth.Password, host = h",
		`user = "bob"; password = os.Getenv("DB_PASS")`,
		"at time 10:30 meet a@b(c)",
		"time 10:30 a@b(c)",
		"PRIMARY KEY=id password=x",
		"set http://localhost:PORT/ or postgres://HOST:PORT/db",
		"a scheme alone: postgres://",
		"postgres://<user>@<host>:<port>/<db> or http://${HOST}:${DB_PORT}/",
		"it moved to http://127.0.0.1:60136; use (postgres://db:5432), <postgres://db:5433> or postgres://db:5434.",
		`{"from":"http://127.0.0.1:8080","to":"http://127.0.0.1:8081"}`,
		"npm at https://unpkg.example:8443/@scope/pkg?version=2",
		"two\nlines postgres://db/x\nand bob@h:1",
		"pull oci://localhost:5009/acme/app@" + digest + " as bob@h:1/x",
		"it reads oci://ghcr.io/acme/app:v1@" + digest + ".",
		"read file:///tmp/a:b@c/x.sql and s3://bucket/k:ey@v1, then stop",
		"start docker+postgres://localhost:5009/ns/image:tag@" + digest + "/dev?search_path=public now",
		"start docker+mysql://localhost:5009/ns/image:8@1/dev now",
		"see https://host/schema.sql?contact=me@corp.com and git+https://host:8443/a.git?ref=v@1",
	}
	for _, text := range texts {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dburldisplay.FormatText(text), qt.Equals, text)
		})
	}
}

// Every address form the display reads loses the password inside a sentence
// too, whatever the password holds.
func TestFormatText_HidesEveryPartOfThePassword(t *testing.T) {
	passwords := []struct {
		value string
		parts []string
	}{
		{value: "Zq7KpXk9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K%k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K/k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K#k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K?k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K@k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K:k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: `Zq7K"k9Lm`, parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K'k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{value: "Zq7K%25/p@ss#x k9Lm", parts: []string{"Zq7K", "p@ss", "k9Lm"}},
	}
	forms := []string{
		"postgres://app:%s@db.internal:5432/shop",
		"mysql://app:%s@tcp(db.internal:3306)/shop",
		"app:%s@tcp(db.internal:3306)/shop",
		"https://app:%s@db.internal/shop",
	}
	for _, form := range forms {
		for _, password := range passwords {
			address := fmt.Sprintf(form, password.value)
			for _, sentence := range []string{"Compare %s with the models.", `refused "%s": no`, "url=%s"} {
				text := fmt.Sprintf(sentence, address)
				t.Run(text, func(t *testing.T) {
					c := qt.New(t)
					got := dburldisplay.FormatText(text)
					for _, part := range password.parts {
						c.Assert(got, qt.Not(qt.Contains), part)
					}
					c.Assert(got, qt.Contains, "app:***@")
					c.Assert(got, qt.Contains, "db.internal")
					c.Assert(got, qt.Contains, "/shop")
				})
			}
		}
	}
}
