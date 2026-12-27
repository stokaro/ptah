package viewcolumns_test

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// namedBody is a view body with one select item, and the same body with that
// item named n.
type namedBody struct {
	body, want string
}

// clauseWordNames are bodies in which a word that can start a clause is a name.
var clauseWordNames = []namedBody{
	{body: "SELECT 1 WHERE offset > 1", want: "SELECT 1 AS n WHERE offset > 1"},
	{body: "SELECT 1 WHERE limit = 1 LIMIT 1", want: "SELECT 1 AS n WHERE limit = 1 LIMIT 1"},
	{body: "SELECT offset offset", want: "SELECT offset AS n"},
	{body: "SELECT a offset ORDER BY 1", want: "SELECT a AS n ORDER BY 1"},
	{body: "SELECT NOT offset AND limit < 3 OFFSET 1", want: "SELECT NOT offset AND limit < 3 AS n OFFSET 1"},
	{body: "SELECT f(a) MINUS SELECT 1", want: "SELECT f(a) AS n MINUS SELECT 1"},
	{body: "SELECT minus - 1 MINUS (SELECT 1)", want: "SELECT minus - 1 AS n MINUS (SELECT 1)"},
	{body: "SELECT a IN (offset, 1) OR window IS NULL WINDOW w AS (ORDER BY b)", want: "SELECT a IN (offset, 1) OR window IS NULL AS n WINDOW w AS (ORDER BY b)"},
	{body: "SELECT a UNION FROM u", want: "SELECT a AS n UNION FROM u"},
	{body: "SELECT whatever some b + offset FROM t", want: "SELECT whatever some b + offset AS n FROM t"},
	{body: "SELECT whatever some b.limit + 1 FROM t", want: "SELECT whatever some b.limit + 1 AS n FROM t"},
	{body: "SELECT whatever some b IS DISTINCT FROM 1 FROM t", want: "SELECT whatever some b IS DISTINCT FROM 1 AS n FROM t"},
	{body: "SELECT whatever some NEXT VALUE FOR s + 1 FROM t", want: "SELECT whatever some NEXT VALUE FOR s + 1 AS n FROM t"},
}

// namedBodies are the bodies of a dialect with the item named, whatever the item
// was called before.
var namedBodies = map[string][]namedBody{
	"clickhouse": {
		{body: "SELECT INTERVAL 1 HOUR lbl FROM t", want: "SELECT INTERVAL 1 HOUR AS n FROM t"},
		{body: "SELECT a::Nullable(String) lbl FROM t", want: "SELECT a::Nullable(String) AS n FROM t"},
		{body: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END FROM t", want: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END AS n FROM t"},
		{body: "SELECT b AND offset > 1 FROM t", want: "SELECT b AND offset > 1 AS n FROM t"},
		{body: "SELECT CASE WHEN limit > 1 THEN 1 END FROM t", want: "SELECT CASE WHEN limit > 1 THEN 1 END AS n FROM t"},
		{body: "SELECT quantile(0.5)(a) q FROM t", want: "SELECT quantile(0.5)(a) AS n FROM t"},
		{body: "SELECT a ? 1 : 0 lbl FROM t", want: "SELECT a ? 1 : 0 AS n FROM t"},
		{body: "SELECT arrayMap(x -> x + 1, a) m FROM t", want: "SELECT arrayMap(x -> x + 1, a) AS n FROM t"},
		{body: "SELECT [1,2,3] arr FROM t", want: "SELECT [1,2,3] AS n FROM t"},
		{body: "SELECT tuple(1,2).1 t FROM t", want: "SELECT tuple(1,2).1 AS n FROM t"},
		{body: "SELECT (1,2).1 x FROM t", want: "SELECT (1,2).1 AS n FROM t"},
		{body: "SELECT toDate(a) d FROM t", want: "SELECT toDate(a) AS n FROM t"},
		{body: "SELECT a::Array(String) s FROM t", want: "SELECT a::Array(String) AS n FROM t"},
		{body: "SELECT CAST(a AS Nullable(String)) c FROM t", want: "SELECT CAST(a AS Nullable(String)) AS n FROM t"},
		{body: "SELECT INTERVAL 1 WEEK w FROM t", want: "SELECT INTERVAL 1 WEEK AS n FROM t"},
		{body: "SELECT toStartOfInterval(a, INTERVAL 5 MINUTE) b FROM t", want: "SELECT toStartOfInterval(a, INTERVAL 5 MINUTE) AS n FROM t"},
		{body: "SELECT count() c FROM t", want: "SELECT count() AS n FROM t"},
		{body: "SELECT row_number() OVER (ORDER BY a) r FROM t", want: "SELECT row_number() OVER (ORDER BY a) AS n FROM t"},
		{body: "SELECT a IS NOT DISTINCT FROM b FROM t", want: "SELECT a IS NOT DISTINCT FROM b AS n FROM t"},
		{body: "SELECT 0b11 lbl FROM t", want: "SELECT 0b11 AS n FROM t"},
		{body: "SELECT 1e10 lbl FROM t", want: "SELECT 1e10 AS n FROM t"},
		{body: "SELECT `a b` lbl FROM t", want: "SELECT `a b` AS n FROM t"},
		{body: `SELECT "a" lbl FROM t`, want: `SELECT "a" AS n FROM t`},
		{body: "SELECT a.b.:Int64 x FROM t", want: "SELECT a.b.:Int64 AS n FROM t"},
		{body: "SELECT a[-1] l FROM t", want: "SELECT a[-1] AS n FROM t"},
		{body: "SELECT DATE '2020-01-01' d FROM t", want: "SELECT DATE '2020-01-01' AS n FROM t"},
		{body: "SELECT TIMESTAMP '2020-01-01' t FROM t", want: "SELECT TIMESTAMP '2020-01-01' AS n FROM t"},
		{body: "SELECT a BETWEEN 1 AND 2 b FROM t", want: "SELECT a BETWEEN 1 AND 2 AS n FROM t"},
		{body: "SELECT multiIf(a, 1, 2) m FROM t", want: "SELECT multiIf(a, 1, 2) AS n FROM t"},
		{body: "SELECT now64() ts FROM t", want: "SELECT now64() AS n FROM t"},
	},
	"mysql": {
		{body: "SELECT a `lbl` FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT CURRENT_TIMESTAMP(6) lbl FROM t", want: "SELECT CURRENT_TIMESTAMP(6) AS n FROM t"},
		{body: "SELECT a week FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a quarter FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT NOW() + INTERVAL 1 MONTH lbl FROM t", want: "SELECT NOW() + INTERVAL 1 MONTH AS n FROM t"},
		{body: "SELECT NOW() + INTERVAL 1 WEEK lbl FROM t", want: "SELECT NOW() + INTERVAL 1 WEEK AS n FROM t"},
		{body: "SELECT a offset FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END FROM t", want: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END AS n FROM t"},
		{body: "SELECT b AND offset > 5 FROM t", want: "SELECT b AND offset > 5 AS n FROM t"},
		{body: "SELECT b BETWEEN offset AND 9 FROM t", want: "SELECT b BETWEEN offset AND 9 AS n FROM t"},
		{body: "SELECT b = 1 OR offset = 2 FROM t", want: "SELECT b = 1 OR offset = 2 AS n FROM t"},
		{body: "SELECT a + INTERVAL 1 DAY lbl FROM t", want: "SELECT a + INTERVAL 1 DAY AS n FROM t"},
		{body: "SELECT a + INTERVAL b DAY lbl FROM t", want: "SELECT a + INTERVAL b DAY AS n FROM t"},
		{body: "SELECT CAST(a AS SIGNED) lbl FROM t", want: "SELECT CAST(a AS SIGNED) AS n FROM t"},
		{body: "SELECT CAST(a AS CHAR(10)) lbl FROM t", want: "SELECT CAST(a AS CHAR(10)) AS n FROM t"},
		{body: "SELECT GROUP_CONCAT(DISTINCT a ORDER BY b DESC SEPARATOR ',') g FROM t", want: "SELECT GROUP_CONCAT(DISTINCT a ORDER BY b DESC SEPARATOR ',') AS n FROM t"},
		{body: "SELECT a REGEXP '^x' lbl FROM t", want: "SELECT a REGEXP '^x' AS n FROM t"},
		{body: "SELECT a NOT IN (1) lbl FROM t", want: "SELECT a NOT IN (1) AS n FROM t"},
		{body: "SELECT a->>'$.x' lbl FROM t", want: "SELECT a->>'$.x' AS n FROM t"},
		{body: "SELECT a COLLATE utf8mb4_bin lbl FROM t", want: "SELECT a COLLATE utf8mb4_bin AS n FROM t"},
		{body: "SELECT CONVERT(a USING latin1) lbl FROM t", want: "SELECT CONVERT(a USING latin1) AS n FROM t"},
		{body: "SELECT _binary a FROM t", want: "SELECT _binary AS n FROM t"},
		{body: "SELECT BINARY a lbl FROM t", want: "SELECT BINARY a AS n FROM t"},
		{body: "SELECT SUM(a) OVER (PARTITION BY b) s FROM t", want: "SELECT SUM(a) OVER (PARTITION BY b) AS n FROM t"},
		{body: "SELECT a IS UNKNOWN lbl FROM t", want: "SELECT a IS UNKNOWN AS n FROM t"},
		{body: "SELECT RIGHT(a, 3) r FROM t", want: "SELECT RIGHT(a, 3) AS n FROM t"},
		{body: `SELECT "x" lbl FROM t`, want: `SELECT "x" AS n FROM t`},
		{body: "SELECT 'a' 'b' lbl FROM t", want: "SELECT 'a' 'b' AS n FROM t"},
		{body: "SELECT N'x' lbl FROM t", want: "SELECT N'x' AS n FROM t"},
		{body: "SELECT x'41' lbl FROM t", want: "SELECT x'41' AS n FROM t"},
		{body: "SELECT 0x41 lbl FROM t", want: "SELECT 0x41 AS n FROM t"},
		{body: "SELECT 1.5e3 lbl FROM t", want: "SELECT 1.5e3 AS n FROM t"},
		{body: "SELECT 1e3 lbl FROM t", want: "SELECT 1e3 AS n FROM t"},
		{body: "SELECT NEXT VALUE FOR s FROM t", want: "SELECT NEXT VALUE FOR s AS n FROM t"},
		{body: "SELECT a window FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a minus FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT CASE a WHEN 1 THEN offset END FROM t", want: "SELECT CASE a WHEN 1 THEN offset END AS n FROM t"},
	},
	"oracle": {
		{body: "SELECT a KEEP FROM t", want: "SELECT a AS n FROM t"},
		{body: `SELECT a "Lbl" FROM t`, want: "SELECT a AS n FROM t"},
		{body: "SELECT ROWNUM lbl FROM t", want: "SELECT ROWNUM AS n FROM t"},
		{body: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END FROM t", want: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END AS n FROM t"},
		{body: "SELECT CASE WHEN limit > 1 THEN 1 END FROM t", want: "SELECT CASE WHEN limit > 1 THEN 1 END AS n FROM t"},
		{body: "SELECT a window FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT SYSDATE d FROM t", want: "SELECT SYSDATE AS n FROM t"},
		{body: "SELECT INTERVAL '4 5:12' DAY TO MINUTE lbl FROM t", want: "SELECT INTERVAL '4 5:12' DAY TO MINUTE AS n FROM t"},
		{body: "SELECT a + INTERVAL '1' DAY lbl FROM t", want: "SELECT a + INTERVAL '1' DAY AS n FROM t"},
		{body: "SELECT LISTAGG(a, ',') WITHIN GROUP (ORDER BY b) lbl FROM t", want: "SELECT LISTAGG(a, ',') WITHIN GROUP (ORDER BY b) AS n FROM t"},
		{body: "SELECT MAX(a) KEEP (DENSE_RANK LAST ORDER BY b) OVER (PARTITION BY c) m FROM t", want: "SELECT MAX(a) KEEP (DENSE_RANK LAST ORDER BY b) OVER (PARTITION BY c) AS n FROM t"},
		{body: "SELECT CONNECT_BY_ROOT a lbl FROM t", want: "SELECT CONNECT_BY_ROOT a AS n FROM t"},
		{body: "SELECT PRIOR a lbl FROM t", want: "SELECT PRIOR a AS n FROM t"},
		{body: "SELECT s.CURRVAL c FROM t", want: "SELECT s.CURRVAL AS n FROM t"},
		{body: "SELECT a.b.c lbl FROM t", want: "SELECT a.b.c AS n FROM t"},
		{body: "SELECT DATE '2020-01-01' d FROM t", want: "SELECT DATE '2020-01-01' AS n FROM t"},
		{body: "SELECT TIMESTAMP '2020-01-01 00:00:00' t FROM t", want: "SELECT TIMESTAMP '2020-01-01 00:00:00' AS n FROM t"},
		{body: "SELECT CAST(a AS NUMBER(10)) n FROM t", want: "SELECT CAST(a AS NUMBER(10)) AS n FROM t"},
		{body: "SELECT a IS NAN lbl FROM t", want: "SELECT a IS NAN AS n FROM t"},
		{body: "SELECT a IS JSON FORMAT JSON FROM t", want: "SELECT a IS JSON FORMAT JSON AS n FROM t"},
		{body: "SELECT a IS NOT JSON lbl FROM t", want: "SELECT a IS NOT JSON AS n FROM t"},
		{body: "SELECT 1.5e3f lbl FROM t", want: "SELECT 1.5e3f AS n FROM t"},
		{body: "SELECT NVL(a, b) n FROM t", want: "SELECT NVL(a, b) AS n FROM t"},
		{body: "SELECT EXTRACT(YEAR FROM a) y FROM t", want: "SELECT EXTRACT(YEAR FROM a) AS n FROM t"},
		{body: "SELECT a || b c FROM t", want: "SELECT a || b AS n FROM t"},
		{body: "SELECT MOD(a, 2) m FROM t", want: "SELECT MOD(a, 2) AS n FROM t"},
		{body: "SELECT LEVEL l FROM t", want: "SELECT LEVEL AS n FROM t"},
		{body: "SELECT XMLAGG(a ORDER BY b).getClobVal() c FROM t", want: "SELECT XMLAGG(a ORDER BY b).getClobVal() AS n FROM t"},
		{body: "SELECT q'[a'b]' lbl FROM t", want: "SELECT q'[a'b]' AS n FROM t"},
		{body: "SELECT JSON_VALUE(a, '$.x' RETURNING NUMBER) v FROM t", want: "SELECT JSON_VALUE(a, '$.x' RETURNING NUMBER) AS n FROM t"},
		{body: "SELECT FIRST_VALUE(a) RESPECT NULLS OVER (ORDER BY b) f FROM t", want: "SELECT FIRST_VALUE(a) RESPECT NULLS OVER (ORDER BY b) AS n FROM t"},
		{body: "SELECT RATIO_TO_REPORT(a) OVER () r FROM t", want: "SELECT RATIO_TO_REPORT(a) OVER () AS n FROM t"},
		{body: "SELECT MAX(a) minus FROM t", want: "SELECT MAX(a) AS n FROM t"},
	},
	"postgres": {
		{body: `SELECT a COLLATE "C" lbl FROM t`, want: `SELECT a COLLATE "C" AS n FROM t`},
		{body: "SELECT CASE a WHEN 1 THEN 2 END lbl FROM t", want: "SELECT CASE a WHEN 1 THEN 2 END AS n FROM t"},
		{body: "SELECT a[1] lbl FROM t", want: "SELECT a[1] AS n FROM t"},
		{body: "SELECT (a).b lbl FROM t", want: "SELECT (a).b AS n FROM t"},
		{body: "SELECT a IS DISTINCT FROM b FROM t", want: "SELECT a IS DISTINCT FROM b AS n FROM t"},
		{body: "SELECT a IS NOT DISTINCT FROM b FROM t", want: "SELECT a IS NOT DISTINCT FROM b AS n FROM t"},
		{body: `SELECT E'x\'y' FROM t`, want: `SELECT E'x\'y' AS n FROM t`},
		{body: `SELECT a "Lbl" FROM t`, want: "SELECT a AS n FROM t"},
		{body: "SELECT a::numeric(10,2) lbl FROM t", want: "SELECT a::numeric(10,2) AS n FROM t"},
		{body: "SELECT a::double precision lbl FROM t", want: "SELECT a::double precision AS n FROM t"},
		{body: "SELECT a::timestamp with time zone lbl FROM t", want: "SELECT a::timestamp with time zone AS n FROM t"},
		{body: "SELECT CURRENT_DATE lbl FROM t", want: "SELECT CURRENT_DATE AS n FROM t"},
		{body: "SELECT a year FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a day FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a value FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a name FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT (SELECT max(x) FROM y) lbl FROM t", want: "SELECT (SELECT max(x) FROM y) AS n FROM t"},
		{body: "SELECT a::public.typ lbl FROM t", want: "SELECT a::public.typ AS n FROM t"},
		{body: "SELECT a+1 lbl FROM t", want: "SELECT a+1 AS n FROM t"},
		{body: "SELECT t.a union_id FROM t", want: "SELECT t.a AS n FROM t"},
		{body: "SELECT a limit_x FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a /* c */ lbl FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a -- c\n FROM t", want: "SELECT a AS n -- c\n FROM t"},
		{body: `SELECT lower(a) COLLATE "C" lbl FROM t`, want: `SELECT lower(a) COLLATE "C" AS n FROM t`},
		{body: "SELECT date 'x' lbl FROM t", want: "SELECT date 'x' AS n FROM t"},
		{body: "SELECT a::time lbl FROM t", want: "SELECT a::time AS n FROM t"},
		{body: "SELECT a::date lbl FROM t", want: "SELECT a::date AS n FROM t"},
		{body: "SELECT 1.5e3 lbl FROM t", want: "SELECT 1.5e3 AS n FROM t"},
		{body: "SELECT x'1F' lbl FROM t", want: "SELECT x'1F' AS n FROM t"},
		{body: "SELECT B'01' lbl FROM t", want: "SELECT B'01' AS n FROM t"},
		{body: "SELECT E'a' lbl FROM t", want: "SELECT E'a' AS n FROM t"},
		{body: "SELECT (f(a)).b lbl FROM t", want: "SELECT (f(a)).b AS n FROM t"},
		{body: "SELECT a[1][2] lbl FROM t", want: "SELECT a[1][2] AS n FROM t"},
		{body: "SELECT ARRAY[1,2]::int[] lbl FROM t", want: "SELECT ARRAY[1,2]::int[] AS n FROM t"},
		{body: "SELECT a IN (1,2) lbl FROM t", want: "SELECT a IN (1,2) AS n FROM t"},
		{body: "SELECT a IS NULL lbl FROM t", want: "SELECT a IS NULL AS n FROM t"},
		{body: "SELECT a IS NOT NULL AND b IS NULL lbl FROM t", want: "SELECT a IS NOT NULL AND b IS NULL AS n FROM t"},
		{body: "SELECT a LIKE 'x' lbl FROM t", want: "SELECT a LIKE 'x' AS n FROM t"},
		{body: "SELECT a NOT BETWEEN 1 AND 2 lbl FROM t", want: "SELECT a NOT BETWEEN 1 AND 2 AS n FROM t"},
		{body: "SELECT a ~ 'x' lbl FROM t", want: "SELECT a ~ 'x' AS n FROM t"},
		{body: "SELECT a &&  b lbl FROM t", want: "SELECT a &&  b AS n FROM t"},
		{body: "SELECT a ->> 'k' lbl FROM t", want: "SELECT a ->> 'k' AS n FROM t"},
		{body: "SELECT count(*) lbl FROM t", want: "SELECT count(*) AS n FROM t"},
		{body: "SELECT first_value(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) lbl FROM t", want: "SELECT first_value(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM t"},
		{body: "SELECT sum(a) FILTER (WHERE b) OVER w lbl FROM t", want: "SELECT sum(a) FILTER (WHERE b) OVER w AS n FROM t"},
		{body: "SELECT COALESCE(a, b) lbl FROM t", want: "SELECT COALESCE(a, b) AS n FROM t"},
		{body: "SELECT now() - INTERVAL '1 day' lbl FROM t", want: "SELECT now() - INTERVAL '1 day' AS n FROM t"},
		{body: "SELECT date_trunc('day', a) d FROM t", want: "SELECT date_trunc('day', a) AS n FROM t"},
		{body: "SELECT a::date - b::date days FROM t", want: "SELECT a::date - b::date AS n FROM t"},
		{body: "SELECT a::timestamptz AT TIME ZONE 'UTC' lbl FROM t", want: "SELECT a::timestamptz AT TIME ZONE 'UTC' AS n FROM t"},
		{body: "SELECT ROW(a, b) lbl FROM t", want: "SELECT ROW(a, b) AS n FROM t"},
		{body: "SELECT a.*::text FROM t", want: "SELECT a.*::text AS n FROM t"},
		{body: "SELECT JSON_VALUE(a, '$.x' RETURNING int) v FROM t", want: "SELECT JSON_VALUE(a, '$.x' RETURNING int) AS n FROM t"},
		{body: "SELECT a::geometry(Point,4326) geom FROM t", want: "SELECT a::geometry(Point,4326) AS n FROM t"},
		{body: "SELECT ST_X(a::geometry) x FROM t", want: "SELECT ST_X(a::geometry) AS n FROM t"},
		{body: "SELECT a::character varying(10) lbl FROM t", want: "SELECT a::character varying(10) AS n FROM t"},
		{body: "SELECT a::time(3) with time zone lbl FROM t", want: "SELECT a::time(3) with time zone AS n FROM t"},
		{body: "SELECT 1 one FROM t", want: "SELECT 1 AS n FROM t"},
		{body: "SELECT 'x'::text lbl FROM t", want: "SELECT 'x'::text AS n FROM t"},
		{body: "SELECT 'x' lbl FROM t", want: "SELECT 'x' AS n FROM t"},
		{body: "SELECT CAST(a AS numeric(10,2)) lbl FROM t", want: "SELECT CAST(a AS numeric(10,2)) AS n FROM t"},
		{body: "SELECT EXTRACT(epoch FROM a)::int secs FROM t", want: "SELECT EXTRACT(epoch FROM a)::int AS n FROM t"},
		{body: "SELECT TRIM(BOTH 'x' FROM a) t FROM t", want: "SELECT TRIM(BOTH 'x' FROM a) AS n FROM t"},
		{body: "SELECT COLLATION FOR (a) FROM t", want: "SELECT COLLATION FOR (a) AS n FROM t"},
		{body: "SELECT a level FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a type FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a key FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a status FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a date FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a time FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a interval FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a timestamp FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a text FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a position FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a language FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a object FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a json FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a over FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a filter FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a keep FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a within FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a member FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a at FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a prior FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a new FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a binary FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a signed FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a unsigned FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a array FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT exists (select 1) lbl FROM t", want: "SELECT exists (select 1) AS n FROM t"},
		{body: "SELECT a + b c FROM t", want: "SELECT a + b AS n FROM t"},
		{body: "SELECT a||b c FROM t", want: "SELECT a||b AS n FROM t"},
		{body: "SELECT a / b ratio FROM t", want: "SELECT a / b AS n FROM t"},
		{body: "SELECT (a + b) total FROM t", want: "SELECT (a + b) AS n FROM t"},
		{body: "SELECT a INTO b FROM t", want: "SELECT a AS n INTO b FROM t"},
		{body: "SELECT 1 ORDER BY 1", want: "SELECT 1 AS n ORDER BY 1"},
		{body: "SELECT 1 LIMIT 1", want: "SELECT 1 AS n LIMIT 1"},
		{body: "/* c */ SELECT a FROM t", want: "/* c */ SELECT a AS n FROM t"},
		{body: "-- c\nSELECT a FROM t", want: "-- c\nSELECT a AS n FROM t"},
		{body: "SELECT/**/a FROM t", want: "SELECT /**/a AS n FROM t"},
		{body: "SELECT a offset FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT 1 a UNION SELECT 2", want: "SELECT 1 AS n UNION SELECT 2"},
		{body: "SELECT a union FROM t", want: "SELECT a AS n union FROM t"},
		{body: "SELECT 1 EXCEPT SELECT 2", want: "SELECT 1 AS n EXCEPT SELECT 2"},
		{body: "SELECT 1 INTERSECT ALL SELECT 1", want: "SELECT 1 AS n INTERSECT ALL SELECT 1"},
		{body: "SELECT 1 UNION (SELECT 2)", want: "SELECT 1 AS n UNION (SELECT 2)"},
		{body: "SELECT 1 FETCH FIRST 1 ROW ONLY", want: "SELECT 1 AS n FETCH FIRST 1 ROW ONLY"},
		{body: "SELECT 1 OFFSET 1", want: "SELECT 1 AS n OFFSET 1"},
		{body: "SELECT 1 GROUP BY 1", want: "SELECT 1 AS n GROUP BY 1"},
		{body: "SELECT 1 HAVING true", want: "SELECT 1 AS n HAVING true"},
		{body: "SELECT count(*) HAVING count(*) > 1", want: "SELECT count(*) AS n HAVING count(*) > 1"},
		{body: "SELECT 1 FOR UPDATE", want: "SELECT 1 AS n FOR UPDATE"},
		{body: "SELECT 1 UNION TABLE t", want: "SELECT 1 AS n UNION TABLE t"},
		{body: "SELECT 1 UNION VALUES (2)", want: "SELECT 1 AS n UNION VALUES (2)"},
		{body: "SELECT 'x' WHERE true", want: "SELECT 'x' AS n WHERE true"},
		{body: "SELECT f(1) WHERE true", want: "SELECT f(1) AS n WHERE true"},
		{body: "SELECT 1 lbl WHERE true", want: "SELECT 1 AS n WHERE true"},
		{body: "SELECT NULL WHERE false", want: "SELECT NULL AS n WHERE false"},
		{body: "SELECT 1 ORDER BY 1 LIMIT 1", want: "SELECT 1 AS n ORDER BY 1 LIMIT 1"},
		{body: "SELECT ARRAY[1] WHERE true", want: "SELECT ARRAY[1] AS n WHERE true"},
		{body: "SELECT 1 WINDOW w AS ()", want: "SELECT 1 AS n WINDOW w AS ()"},
		{body: "SELECT 1 -- x", want: "SELECT 1 AS n -- x"},
		{body: "SELECT 1 /* x */", want: "SELECT 1 AS n /* x */"},
		{body: "SELECT 1 /* a /* b */ c */ lbl", want: "SELECT 1 AS n"},
		{body: "SELECT a\tb FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT $$x$$ lbl", want: "SELECT $$x$$ AS n"},
		{body: "SELECT $q$ from $q$ FROM t", want: "SELECT $q$ from $q$ AS n FROM t"},
		{body: "SELECT 1 LIMIT 1 OFFSET 1", want: "SELECT 1 AS n LIMIT 1 OFFSET 1"},
		{body: "SELECT 1 LIMIT offset_x", want: "SELECT 1 AS n LIMIT offset_x"},
	},
	"sqlite": {
		{body: "SELECT a COLLATE NOCASE lbl FROM t", want: "SELECT a COLLATE NOCASE AS n FROM t"},
		{body: "SELECT a [lbl] FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a IS NOT DISTINCT FROM b FROM t", want: "SELECT a IS NOT DISTINCT FROM b AS n FROM t"},
		{body: "SELECT CASE WHEN offset > 5 THEN 1 END FROM t", want: "SELECT CASE WHEN offset > 5 THEN 1 END AS n FROM t"},
		{body: "SELECT a offset FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT a IS NOT NULL lbl FROM t", want: "SELECT a IS NOT NULL AS n FROM t"},
		{body: "SELECT a NOT GLOB 'x' lbl FROM t", want: "SELECT a NOT GLOB 'x' AS n FROM t"},
		{body: "SELECT CAST(a AS TEXT) lbl FROM t", want: "SELECT CAST(a AS TEXT) AS n FROM t"},
		{body: "SELECT a || b lbl FROM t", want: "SELECT a || b AS n FROM t"},
		{body: "SELECT 1.5e3 lbl FROM t", want: "SELECT 1.5e3 AS n FROM t"},
		{body: "SELECT a NOT NULL lbl FROM t", want: "SELECT a NOT NULL AS n FROM t"},
		{body: "SELECT a NOTNULL lbl FROM t", want: "SELECT a NOTNULL AS n FROM t"},
		{body: "SELECT -a lbl FROM t", want: "SELECT -a AS n FROM t"},
		{body: "SELECT a key FROM t", want: "SELECT a AS n FROM t"},
		{body: `SELECT "a" lbl FROM t`, want: `SELECT "a" AS n FROM t`},
		{body: "SELECT 'a' lbl FROM t", want: "SELECT 'a' AS n FROM t"},
		{body: `SELECT a "lbl" FROM t`, want: "SELECT a AS n FROM t"},
	},
	"sqlserver": {
		{body: "SELECT a COLLATE Latin1_General_CI_AS lbl FROM t", want: "SELECT a COLLATE Latin1_General_CI_AS AS n FROM t"},
		{body: "SELECT [a] [lbl] FROM t", want: "SELECT [a] AS n FROM t"},
		{body: "SELECT a.b lbl FROM t", want: "SELECT a.b AS n FROM t"},
		{body: "SELECT CASE WHEN a=1 THEN 1 END lbl FROM t", want: "SELECT CASE WHEN a=1 THEN 1 END AS n FROM t"},
		{body: "SELECT 1.5e3 lbl FROM t", want: "SELECT 1.5e3 AS n FROM t"},
		{body: "SELECT CASE WHEN limit > 5 THEN 1 ELSE 0 END FROM t", want: "SELECT CASE WHEN limit > 5 THEN 1 ELSE 0 END AS n FROM t"},
		{body: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END FROM t", want: "SELECT CASE WHEN offset > 5 THEN 1 ELSE 0 END AS n FROM t"},
		{body: "SELECT a limit FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT CASE WHEN a = 1 THEN window ELSE 1 END FROM t", want: "SELECT CASE WHEN a = 1 THEN window ELSE 1 END AS n FROM t"},
		{body: "SELECT CAST(a AS varchar(10)) lbl FROM t", want: "SELECT CAST(a AS varchar(10)) AS n FROM t"},
		{body: "SELECT CONVERT(varchar(10), a, 120) lbl FROM t", want: "SELECT CONVERT(varchar(10), a, 120) AS n FROM t"},
		{body: "SELECT STRING_AGG(a, ',') WITHIN GROUP (ORDER BY b) lbl FROM t", want: "SELECT STRING_AGG(a, ',') WITHIN GROUP (ORDER BY b) AS n FROM t"},
		{body: "SELECT ROW_NUMBER() OVER (ORDER BY a) rn FROM t", want: "SELECT ROW_NUMBER() OVER (ORDER BY a) AS n FROM t"},
		{body: "SELECT a AT TIME ZONE 'UTC' AT TIME ZONE 'CET' x FROM t", want: "SELECT a AT TIME ZONE 'UTC' AT TIME ZONE 'CET' AS n FROM t"},
		{body: "SELECT a.value('(/x)[1]', 'int') lbl FROM t", want: "SELECT a.value('(/x)[1]', 'int') AS n FROM t"},
		{body: "SELECT a.query('x').value('y','int') v FROM t", want: "SELECT a.query('x').value('y','int') AS n FROM t"},
		{body: "SELECT geography::Point(a, b, 4326) g FROM t", want: "SELECT geography::Point(a, b, 4326) AS n FROM t"},
		{body: "SELECT a.Lat lbl FROM t", want: "SELECT a.Lat AS n FROM t"},
		{body: "SELECT dbo.f(a) lbl FROM t", want: "SELECT dbo.f(a) AS n FROM t"},
		{body: "SELECT NEXT VALUE FOR s FROM t", want: "SELECT NEXT VALUE FOR s AS n FROM t"},
		{body: "SELECT TRY_CAST(a AS int) i FROM t", want: "SELECT TRY_CAST(a AS int) AS n FROM t"},
		{body: "SELECT 0x1F lbl FROM t", want: "SELECT 0x1F AS n FROM t"},
		{body: "SELECT N'x' lbl FROM t", want: "SELECT N'x' AS n FROM t"},
		{body: `SELECT "a" "b" FROM t`, want: `SELECT "a" AS n FROM t`},
		{body: "SELECT COUNT_BIG(*) c FROM t", want: "SELECT COUNT_BIG(*) AS n FROM t"},
		{body: "SELECT IIF(a = 1, 'x', 'y') z FROM t", want: "SELECT IIF(a = 1, 'x', 'y') AS n FROM t"},
		{body: "SELECT LAG(a) IGNORE NULLS OVER (ORDER BY b) l FROM t", want: "SELECT LAG(a) IGNORE NULLS OVER (ORDER BY b) AS n FROM t"},
		{body: "SELECT CURRENT_TIMESTAMP lbl FROM t", want: "SELECT CURRENT_TIMESTAMP AS n FROM t"},
		{body: "SELECT GETDATE() d FROM t", want: "SELECT GETDATE() AS n FROM t"},
		{body: "SELECT a b FROM t", want: "SELECT a AS n FROM t"},
		{body: "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY a) OVER (PARTITION BY b) p FROM t", want: "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY a) OVER (PARTITION BY b) AS n FROM t"},
	},
}

// TestWithAliases_NamesTheItem_HappyPath pins, for each body, where its select
// item ends and which name in it is an alias. An operator word is neither an
// operand nor an alias, so a word behind one is an operand, also where it can
// start a clause elsewhere.
func TestWithAliases_NamesTheItem_HappyPath(t *testing.T) {
	bodies := maps.Clone(namedBodies)
	bodies["mariadb"] = namedBodies["mysql"]
	bodies["mysql"] = slices.Concat(namedBodies["mysql"], clauseWordNames)
	for dialect, rows := range bodies {
		for _, row := range rows {
			t.Run(dialect+" "+row.body, func(t *testing.T) {
				c := qt.New(t)

				got, err := viewcolumns.WithAliases(row.body, dialect, []string{"n"})

				c.Assert(err, qt.IsNil)
				c.Assert(got, qt.Equals, row.want)
			})
		}
	}
}

// TestWithAliases_RefusesABody_FailurePath pins the bodies whose item this
// reader cannot name: the last word can be a part of the expression, the item
// is a star, or a word can be a name as well as the start of a clause.
func TestWithAliases_RefusesABody_FailurePath(t *testing.T) {
	for _, row := range []struct{ dialect, body, want string }{
		{dialect: "postgres", body: "SELECT a zone FROM t", want: `cannot tell the expression from its alias in "a zone"`},
		{dialect: "postgres", body: "SELECT a precision FROM t", want: `cannot tell the expression from its alias in "a precision"`},
		{dialect: "postgres", body: "SELECT a varying FROM t", want: `cannot tell the expression from its alias in "a varying"`},
		{dialect: "postgres", body: "SELECT a match FROM t", want: `cannot tell the expression from its alias in "a match"`},
		{dialect: "postgres", body: "SELECT a mod FROM t", want: `cannot tell the expression from its alias in "a mod"`},
		{dialect: "postgres", body: "SELECT a contains FROM t", want: `cannot tell the expression from its alias in "a contains"`},
		{dialect: "postgres", body: "SELECT a escape FROM t", want: `cannot tell the expression from its alias in "a escape"`},
		{dialect: "postgres", body: "SELECT a glob FROM t", want: `cannot tell the expression from its alias in "a glob"`},
		{dialect: "postgres", body: "SELECT a div FROM t", want: `cannot tell the expression from its alias in "a div"`},
		{dialect: "postgres", body: "SELECT a overlaps FROM t", want: `cannot tell the expression from its alias in "a overlaps"`},
		{dialect: "postgres", body: "SELECT a is FROM t", want: `cannot tell the expression from its alias in "a is"`},
		{dialect: "postgres", body: "SELECT a unique FROM t", want: `cannot tell the expression from its alias in "a unique"`},
		{dialect: "sqlite", body: "SELECT a IS b lbl FROM t", want: `cannot tell the expression from its alias in "a IS b lbl"`},
		{dialect: "sqlite", body: "SELECT a IS NOT b lbl FROM t", want: `cannot tell the expression from its alias in "a IS NOT b lbl"`},
		{dialect: "postgres", body: "SELECT a.* FROM t", want: "an item is a star"},
		{dialect: "postgres", body: "SELECT * FROM t", want: "an item is a star"},
		{dialect: "postgres", body: "SELECT *", want: "an item is a star"},
		{dialect: "clickhouse", body: "SELECT a.* EXCEPT (b) FROM t", want: "an item is a star"},
		{dialect: "clickhouse", body: "SELECT * EXCEPT (b) FROM t", want: "an item is a star"},
		{dialect: "clickhouse", body: "SELECT a.* APPLY(sum) FROM t", want: "an item is a star"},
		{dialect: "mysql", body: "SELECT whatever some b offset > 5 FROM t", want: `cannot tell whether offset in "whatever some b offset" is a name or starts a clause`},
		{dialect: "sqlserver", body: "SELECT a 'total' FROM t", want: `cannot tell the expression from its alias in "a 'total'"; write AS before the alias`},
		{dialect: "sqlserver", body: "SELECT t.a 'total' FROM t", want: `cannot tell the expression from its alias in "t.a 'total'"`},
		{dialect: "oracle", body: "SELECT whatever some b MINUS SELECT 1 FROM dual", want: `cannot tell whether MINUS in "whatever some b MINUS" is a name or starts a clause`},
	} {
		t.Run(row.dialect+" "+row.body, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases(row.body, row.dialect, []string{"n"})

			c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
			c.Assert(err.Error(), qt.Contains, row.want)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestWithAliases_ReplacesATransactSQLAlias_HappyPath names an item that T-SQL
// lets name itself before the expression or with a string. Another alias behind
// either is a syntax error. On another engine `a = b` is a comparison, whose
// value the view returns.
func TestWithAliases_ReplacesATransactSQLAlias_HappyPath(t *testing.T) {
	for _, row := range []struct{ dialect, body, want string }{
		{dialect: "sqlserver", body: "SELECT total = a + b FROM t", want: "SELECT a + b AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT [my total]=t.a FROM t", want: "SELECT t.a AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT 'total' = a FROM t", want: "SELECT a AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT total = /* why */ a FROM t", want: "SELECT /* why */ a AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT f(a) 'total' FROM t", want: "SELECT f(a) AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT a AS 'total' FROM t", want: "SELECT a AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT N'x' FROM t", want: "SELECT N'x' AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT a AT TIME ZONE 'UTC' FROM t", want: "SELECT a AT TIME ZONE 'UTC' AS n FROM t"},
		{dialect: "sqlserver", body: "SELECT CASE WHEN a = 1 THEN 'x' END FROM t", want: "SELECT CASE WHEN a = 1 THEN 'x' END AS n FROM t"},
		{dialect: "postgres", body: "SELECT total = a FROM t", want: "SELECT total = a AS n FROM t"},
		{dialect: "mysql", body: "SELECT total = a FROM t", want: "SELECT total = a AS n FROM t"},
	} {
		t.Run(row.dialect+" "+row.body, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases(row.body, row.dialect, []string{"n"})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, row.want)
		})
	}
}

// TestWithAliases_NamesTheQueryBehindAWithClause_HappyPath names the items of
// the query a WITH clause belongs to. The SELECT of a common table expression is
// inside parentheses and keeps its names.
func TestWithAliases_NamesTheQueryBehindAWithClause_HappyPath(t *testing.T) {
	for _, row := range []struct{ dialect, body, want string }{
		{dialect: "sqlserver", body: "WITH c AS (SELECT a FROM t) SELECT a FROM c", want: "WITH c AS (SELECT a FROM t) SELECT a AS n FROM c"},
		{dialect: "postgres", body: "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c), d AS (SELECT 2) SELECT x FROM c",
			want: "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c), d AS (SELECT 2) SELECT x AS n FROM c"},
		{dialect: "mysql", body: "WITH c AS (SELECT a FROM t) SELECT a FROM c UNION SELECT 2", want: "WITH c AS (SELECT a FROM t) SELECT a AS n FROM c UNION SELECT 2"},
		{dialect: "postgres", body: "WITH RECURSIVE c(x) AS (SELECT 1) SEARCH DEPTH FIRST BY x SET o SELECT x FROM c",
			want: "WITH RECURSIVE c(x) AS (SELECT 1) SEARCH DEPTH FIRST BY x SET o SELECT x AS n FROM c"},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases(row.body, row.dialect, []string{"n"})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, row.want)
		})
	}
}

// TestWithAliases_NamesTheQueryBehindAWithClause_FailurePath refuses a body whose
// first branch is not the SELECT that follows the WITH clause. The first branch
// names the columns of the view, and names written into another branch are lost.
func TestWithAliases_NamesTheQueryBehindAWithClause_FailurePath(t *testing.T) {
	for _, dialect := range []string{"sqlserver", "postgres", "mysql", "mariadb", "sqlite", "clickhouse"} {
		for _, body := range []string{
			"WITH c AS (SELECT 1 AS x) (SELECT x FROM c) UNION ALL SELECT 2 AS y",
			"WITH c AS (SELECT 1 AS x), d (y) AS (SELECT 2) (SELECT x FROM c) UNION ALL SELECT 2 AS y",
			"WITH c AS (SELECT 1 AS x) VALUES (1) UNION ALL SELECT 2 AS y",
			"WITH c AS (SELECT 1 AS x) TABLE c UNION ALL SELECT 2 AS y",
		} {
			t.Run(dialect+": "+body, func(t *testing.T) {
				c := qt.New(t)

				got, err := viewcolumns.WithAliases(body, dialect, []string{"n"})

				c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
				c.Assert(got, qt.Equals, "")
			})
		}
	}
}
