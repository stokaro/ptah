package capabilityline

const (
	// MySQL8 is the measured MySQL 8 LTS release line.
	MySQL8 = "8.4"
	// MySQL9 is the measured MySQL 9 LTS release line.
	MySQL9 = "9.7"
	// MySQL267 is the measured MySQL 26.7 innovation release line.
	MySQL267 = "26.7"
	// MySQL2610 is the newest measured MySQL release line.
	//
	// Measured on 26.10.0 against the preset the cell declares: 147 rows, 97
	// agreements, 0 disagreements, and the cell's floor of 97 met.
	MySQL2610 = "26.10"
	// MariaDB10 is the measured MariaDB 10 LTS release line.
	MariaDB10 = "10.11"
	// MariaDB114 is the measured MariaDB 11.4 release line.
	MariaDB114 = "11.4"
	// MariaDB11LTS is the measured MariaDB 11 LTS release line.
	MariaDB11LTS = "11.8"
	// MariaDB12 is the newest measured MariaDB release line.
	MariaDB12 = "12.3"
	// CockroachDB25 is the measured CockroachDB 25 release line.
	CockroachDB25 = "25.4"
	// CockroachDB26 is the measured CockroachDB 26.2 release line.
	CockroachDB26 = "26.2"
	// CockroachDB263 is the first CockroachDB release line carrying CREATE DOMAIN.
	CockroachDB263 = "26.3"
	// CockroachDB264 is the newest measured CockroachDB release line.
	CockroachDB264 = "26.4"
	// ClickHouse24 is the measured ClickHouse 24 release line, and the only one
	// below the 24.11 CHECK GRANT step.
	ClickHouse24 = "24.10"
	// ClickHouse25 is the measured ClickHouse 25 LTS release line, and the only
	// one between the 24.11 CHECK GRANT step and the 25.10 step where a table
	// may store the null-safe comparison.
	ClickHouse25 = "25.8"
	// ClickHouse263 is the measured ClickHouse 26.3 LTS release line.
	ClickHouse263 = "26.3"
	// ClickHouse267 is the measured ClickHouse 26.7 release line, and the one
	// the dialect's statement-level findings are recorded against:
	// engine/builtin/internal/dialects/clickhouse pins them to a live 26.7.3.19
	// throughout.
	ClickHouse267 = "26.7"
	// ClickHouse268 is the measured ClickHouse 26.8 release line.
	//
	// Measured on 26.8.2.7 against ClickHouse2411: 54 rows, 34 agreements, 0
	// disagreements, and the cell's floor of 34 met (stokaro/ptah#2802).
	ClickHouse268 = "26.8"
	// ClickHouse269 is the measured ClickHouse 26.9 release line.
	//
	// Measured on 26.9.1.1629 against ClickHouse2411: 58 rows, 35 agreements,
	// 0 disagreements, and the cell's floor of 35 met.
	ClickHouse269 = "26.9"
	// ClickHouse2610 is the measured ClickHouse 26.10 release line.
	//
	// Measured on 26.10.3.7 against ClickHouse2411: 149 rows, 99 agreements, 0
	// disagreements, and the cell's floor of 99 met.
	ClickHouse2610 = "26.10"
	// ClickHouse2611 is the measured ClickHouse 26.11 release line.
	//
	// Measured on 26.11.1.2942 against ClickHouse2411: 159 rows, 103
	// agreements, 0 disagreements, and the cell's floor of 103 met.
	ClickHouse2611 = "26.11"
	// ClickHouse2612 is the newest measured ClickHouse release line.
	//
	// Measured on 26.12.4.14 against ClickHouse2611: 167 rows, 107 agreements,
	// 0 disagreements, and the cell's floor of 107 met.
	// Declaring the line without this constant is what the probe refuses: a
	// server past the newest measured line resolves as saturated, without this
	// line's measurement behind its answer, and the probe exits non-zero rather
	// than papering over the gap.
	ClickHouse2612 = "26.12"
	// YugabyteDB2024 is the measured YugabyteDB 2024 LTS release line, and the
	// only one below the PostgreSQL 11 to 15 engine swap.
	YugabyteDB2024 = "2024.2"
	// YugabyteDB2025 is the measured YugabyteDB 2025 release line, and the
	// first one above that swap.
	YugabyteDB2025 = "2025.2"
	// YugabyteDB2026 is the newest measured YugabyteDB release line.
	YugabyteDB2026 = "2026.1"
	// SQLServer2019 is the measured SQL Server 2019 release line.
	SQLServer2019 = "15.0"
	// SQLServer2022 is the measured SQL Server 2022 release line.
	SQLServer2022 = "16.0"
	// SQLServer2025 is the newest measured SQL Server release line.
	SQLServer2025 = "17.0"
	// Oracle19 is the measured Oracle 19c release line, the oldest one Ptah
	// declares and the only one below the step that added the native JSON
	// type.
	Oracle19 = "19.3"
	// Oracle21 is the measured Oracle 21 release line, the first one carrying
	// the native JSON type and the only one between the two steps.
	Oracle21 = "21.3"
	// Oracle23 is the newest measured Oracle release line, and the first one
	// carrying those guards.
	Oracle23 = "23.26"
)

// YugabyteDBMeasured returns every YugabyteDB release line with direct matrix
// evidence.
func YugabyteDBMeasured() []string {
	return []string{YugabyteDB2024, YugabyteDB2025, YugabyteDB2026}
}

// ClickHouseMeasured returns every ClickHouse release line with direct matrix
// evidence.
func ClickHouseMeasured() []string {
	return []string{ClickHouse24, ClickHouse25, ClickHouse263, ClickHouse267, ClickHouse268, ClickHouse269, ClickHouse2610, ClickHouse2611, ClickHouse2612}
}

// MySQLMeasured returns every MySQL release line with direct matrix evidence.
func MySQLMeasured() []string {
	return []string{MySQL8, MySQL9, MySQL267, MySQL2610}
}

// MariaDBMeasured returns every MariaDB release line with direct matrix evidence.
func MariaDBMeasured() []string {
	return []string{MariaDB10, MariaDB114, MariaDB11LTS, MariaDB12}
}

// CockroachDBMeasured returns every CockroachDB release line with direct matrix evidence.
func CockroachDBMeasured() []string {
	return []string{CockroachDB25, CockroachDB26, CockroachDB263, CockroachDB264}
}

// SQLServerMeasured returns every SQL Server release line with direct matrix
// evidence.
func SQLServerMeasured() []string {
	return []string{SQLServer2019, SQLServer2022, SQLServer2025}
}

// OracleMeasured returns every Oracle release line with direct matrix evidence.
func OracleMeasured() []string {
	return []string{Oracle19, Oracle21, Oracle23}
}
