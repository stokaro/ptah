package devdocker

import (
	"net/url"

	"ptah.run/internal/devdocker/dockerengine"
)

// additionalEngines describes short names outside the CE contract. An
// unauthenticated server may only be published on a local loopback port.
func additionalEngines() []engine {
	return []engine{
		{Name: "crdb", Image: "cockroachdb/cockroach", Port: "26257", ServerDatabase: "defaultdb",
			Command: []string{"start-single-node", "--insecure", "--advertise-addr=localhost:26257"},
			Params:  map[string]string{"sslmode": "disable"}, CreatesDatabase: true, Anonymous: true,
			Env: noCredentials, URL: anonymousServer("cockroachdb", "root")},
		{Name: "ysql", Image: "yugabytedb/yugabyte", Port: "5433", ServerDatabase: "yugabyte",
			Command: []string{"/bin/bash", "-c", yugabyteStart},
			Params:  map[string]string{"sslmode": "disable"}, CreatesDatabase: true, Anonymous: true,
			Env: noCredentials, URL: anonymousServer("yugabytedb", "yugabyte")},
		{Name: "clickhouse", Image: "clickhouse/clickhouse-server", Port: "9000", ServerDatabase: "default",
			CreatesDatabase: true, Routing: []string{"username", "database", "addr", "hosts", "protocol", "http_proxy"},
			Env: func(_, password string) []string {
				return []string{"CLICKHOUSE_USER=ptah", "CLICKHOUSE_PASSWORD=" + password, "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1"}
			},
			URL: func(host, database, password, query string) string {
				return "clickhouse://" + url.UserPassword("ptah", password).String() + "@" + host + "/" + url.PathEscape(database) + dockerengine.QuerySuffix(query)
			}},
		{Name: "sqlserver", Image: "mcr.microsoft.com/mssql/server", Port: "1433", ServerDatabase: "master",
			CreatesDatabase: true, Params: map[string]string{"encrypt": "disable"},
			Routing: []string{"database", "server", "failoverpartner", "failover partner", "failoverport", "failover port", "user id", "fedauth", "authentication", "integrated security"},
			Env: func(_, password string) []string {
				return []string{"ACCEPT_EULA=Y", "MSSQL_PID=Developer", "MSSQL_SA_PASSWORD=" + saPassword(password)}
			},
			URL: func(host, database, password, query string) string {
				return "sqlserver://" + url.UserPassword("sa", saPassword(password)).String() + "@" + host + "?database=" + url.QueryEscape(database) + "&" + query
			}},
	}
}

func noCredentials(_, _ string) []string { return nil }

func anonymousServer(scheme, user string) func(string, string, string, string) string {
	return func(host, database, _, query string) string {
		return scheme + "://" + user + "@" + host + "/" + url.PathEscape(database) + dockerengine.QuerySuffix(query)
	}
}

// SQL Server requires several character classes even for a randomly
// generated password. Keep the entire random suffix.
func saPassword(random string) string { return "Aa9!" + random }

// Docker records the container address in /etc/hosts. Read it with shell
// builtins so startup does not depend on a working hostname utility.
const yugabyteStart = `while read -r ip name rest; do
 if [[ "$name" == "$HOSTNAME" ]]; then
  exec bin/yugabyted start --daemon=false --advertise_address="$ip" --ui=false
 fi
done < /etc/hosts
exit 1`
