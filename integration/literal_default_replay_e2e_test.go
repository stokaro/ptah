//go:build integration

package integration_test

// literalDefaultSchema holds a default in each literal form the MySQL family
// writes beside a plain string: a bit string, a hexadecimal string, MySQL's
// 0x and 0b forms on a binary, an integer and a bit column, a string
// expression on a varbinary, a call MariaDB prints by another name and calls
// each engine takes by another, a character set introducer, adjacent strings,
// a double-quoted string, hexadecimal and bit literals on text columns, one of
// them spelling a backslash and a quote, a string holding a line feed and a
// tab, and a string that starts and ends with a quote.
const literalDefaultSchema = "CREATE TABLE literals (\n" +
	"  id int PRIMARY KEY,\n" +
	"  b bit(3) DEFAULT b'101',\n" +
	"  x varbinary(8) DEFAULT X'6A6B',\n" +
	"  h varbinary(8) DEFAULT 0x61626364,\n" +
	"  n int DEFAULT 0x1F,\n" +
	"  o bit(3) DEFAULT 0b110,\n" +
	"  p varbinary(8) DEFAULT ('xy'),\n" +
	"  w varchar(30) DEFAULT (upper('abc')),\n" +
	"  u varchar(30) DEFAULT _utf8mb4'u',\n" +
	"  j varchar(30) DEFAULT 'a' 'b',\n" +
	"  d varchar(30) DEFAULT \"d'q\",\n" +
	"  t varchar(8) DEFAULT 0x41,\n" +
	"  s varchar(8) DEFAULT b'1100010',\n" +
	"  q varchar(8) DEFAULT 0x5C27,\n" +
	"  m int DEFAULT b'101',\n" +
	"  v varchar(30) DEFAULT (ucase('abc')),\n" +
	"  l varchar(30) DEFAULT (LCASE('ABC')),\n" +
	"  f varchar(8) DEFAULT 'a\\nb\\tc',\n" +
	"  k varchar(8) DEFAULT '''k'''\n" +
	");\n"
