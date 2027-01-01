package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgobjects"
)

// Keep mapping secrets on the server. pg_user_mappings also hides options
// from a caller without the right to read them.
const databaseObjectsSQL = `
WITH scope AS (
 SELECT n.oid,n.nspname FROM pg_catalog.pg_namespace n
 WHERE n.nspname IN (SELECT pg_catalog.json_array_elements_text($1::json))
), objects AS (
 SELECT 'pg_catalog.pg_event_trigger'::regclass AS classid,e.oid,
  jsonb_build_object('class','event_trigger','name',e.evtname,'event',e.evtevent,
    'function',format('%I.%I',n.nspname,p.proname),'tags',e.evttags,
    'mode',CASE e.evtenabled WHEN 'D' THEN 'DISABLE' WHEN 'A' THEN 'ENABLE ALWAYS' WHEN 'R' THEN 'ENABLE REPLICA' ELSE '' END) AS value
 FROM pg_catalog.pg_event_trigger e JOIN pg_catalog.pg_proc p ON p.oid=e.evtfoid
 JOIN scope n ON n.oid=p.pronamespace
 UNION ALL
 SELECT 'pg_catalog.pg_collation'::regclass,c.oid,
  jsonb_build_object('class','collation','schema',n.nspname,'name',c.collname,'options',
   array_remove(ARRAY[
    'provider='||CASE c.collprovider WHEN 'i' THEN 'icu' WHEN 'b' THEN 'builtin' ELSE 'libc' END,
    CASE WHEN c.collprovider IN ('i','b') THEN 'locale='||COALESCE(to_jsonb(c)->>'colllocale',to_jsonb(c)->>'colliculocale',c.collcollate)
     WHEN c.collcollate=c.collctype THEN 'locale='||c.collcollate ELSE 'lc_collate='||c.collcollate END,
    CASE WHEN c.collprovider='c' AND c.collcollate<>c.collctype THEN 'lc_ctype='||c.collctype END,
    CASE WHEN to_jsonb(c)->>'collisdeterministic'='false' THEN 'deterministic=false' END,
    'rules='||NULLIF(to_jsonb(c)->>'collicurules','')],NULL))
 FROM pg_catalog.pg_collation c JOIN scope n ON n.oid=c.collnamespace WHERE c.oid>=16384
 UNION ALL
 SELECT 'pg_catalog.pg_foreign_server'::regclass,s.oid,
  jsonb_build_object('class','server','name',s.srvname,'wrapper',w.fdwname,
    'options',ARRAY(SELECT v FROM unnest(s.srvoptions) v WHERE split_part(v,'=',1)!~*'password|^(passfile|secret|token|sslkey)$'),
    'secret',EXISTS(SELECT FROM unnest(s.srvoptions) v WHERE split_part(v,'=',1)~*'password|^(passfile|secret|token|sslkey)$'))
 FROM pg_catalog.pg_foreign_server s JOIN pg_catalog.pg_foreign_data_wrapper w ON w.oid=s.srvfdw
 UNION ALL
 SELECT 'pg_catalog.pg_user_mapping'::regclass,m.umid,
  jsonb_build_object('class','user_mapping','server',m.srvname,'name',CASE WHEN m.umuser=0 THEN 'PUBLIC' ELSE m.usename END,
    'options',ARRAY(SELECT v FROM unnest(m.umoptions) v WHERE split_part(v,'=',1)!~*'password|^(passfile|secret|token|sslkey)$'),
    'secret',EXISTS(SELECT FROM unnest(m.umoptions) v WHERE split_part(v,'=',1)~*'password|^(passfile|secret|token|sslkey)$'))
 FROM pg_catalog.pg_user_mappings m
 UNION ALL
 SELECT 'pg_catalog.pg_class'::regclass,t.oid,
  jsonb_build_object('class','foreign_table','name',t.relname,'schema',n.nspname,'server',s.srvname,'options',f.ftoptions,
   'columns',(SELECT jsonb_agg(jsonb_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod),'required',a.attnotnull) ORDER BY a.attnum)
   FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped))
 FROM pg_catalog.pg_class t JOIN scope n ON n.oid=t.relnamespace
 JOIN pg_catalog.pg_foreign_table f ON f.ftrelid=t.oid JOIN pg_catalog.pg_foreign_server s ON s.oid=f.ftserver
 UNION ALL
 SELECT 'pg_catalog.pg_cast'::regclass,c.oid,
  jsonb_build_object('class','cast','name',format_type(c.castsource,NULL),'target',format_type(c.casttarget,NULL),
   'mode',CASE c.castcontext WHEN 'i' THEN 'IMPLICIT' WHEN 'a' THEN 'ASSIGNMENT' ELSE '' END,
   'method',CASE c.castmethod WHEN 'i' THEN 'INOUT' WHEN 'b' THEN 'BINARY' ELSE 'FUNCTION' END,
   'function',CASE WHEN p.oid IS NOT NULL THEN format('%I.%I',n.nspname,p.proname) END)
 FROM pg_catalog.pg_cast c LEFT JOIN pg_catalog.pg_proc p ON p.oid=c.castfunc
 LEFT JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
 WHERE c.oid>=16384
 AND (p.oid IS NULL OR p.pronamespace='pg_catalog'::regnamespace OR p.pronamespace IN (SELECT oid FROM scope))
 AND NOT EXISTS (
   SELECT FROM pg_catalog.pg_type t
   WHERE t.oid IN (c.castsource,c.casttarget)
    AND t.typnamespace<>'pg_catalog'::regnamespace AND t.typnamespace NOT IN (SELECT oid FROM scope))
 -- A range owns the cast to its multirange. Older catalogs lack rngmultitypid.
 AND NOT EXISTS (
   SELECT FROM pg_catalog.pg_range r
   WHERE r.rngtypid=c.castsource AND (to_jsonb(r)->>'rngmultitypid')::oid=c.casttarget)
)
SELECT value::text FROM objects o WHERE NOT EXISTS(
 SELECT FROM pg_catalog.pg_depend x WHERE x.classid=o.classid AND x.objid=o.oid AND x.deptype IN ('e','i'))
ORDER BY value->>'class',value->>'schema',value->>'name',value->>'server'`

func (r *Reader) readDatabaseObjects(ctx context.Context, db *catalog.Database) error {
	names, err := json.Marshal(r.schemasToRead())
	if err != nil {
		return err
	}
	rows, err := r.db.QueryContext(ctx, databaseObjectsSQL, string(names))
	if err != nil {
		return fmt.Errorf("read PostgreSQL database objects: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			return err
		}
		var d pgobjects.Definition
		if err := json.Unmarshal([]byte(text), &d); err != nil {
			return fmt.Errorf("decode PostgreSQL database object: %w", err)
		}
		if d.Secret {
			db.UnmodeledObjects = append(db.UnmodeledObjects, catalog.UnmodeledObject{Kind: d.Class + " private options", Name: d.Name, Reason: "the database read excludes private option values"})
		}
		o, err := d.Object()
		if err != nil {
			db.UnmodeledObjects = append(db.UnmodeledObjects, catalog.UnmodeledObject{Kind: d.Class, Name: d.Name, Schema: d.Schema, Reason: err.Error()})
			continue
		}
		db.FeatureObjects, err = db.FeatureObjects.With(o)
		if err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	covered, err := pgobjects.Coverage(schemaext.Observed)
	if err != nil {
		return err
	}
	db.FeatureCoverage, err = db.FeatureCoverage.Combine(covered)
	return err
}
