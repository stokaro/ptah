package mysqlroutine

import "strings"

// NativeFunction reports whether name, in any letter case, is the name of a
// function MySQL or MariaDB builds in.
//
// A call by a bare name reaches the built-in function of that name before a
// stored function of the same name: measured on MySQL 26.10 and MariaDB 12.3,
// with a stored function app.abs that returns 100, `SELECT abs(-3)` in
// database app answers 3 and `SELECT app.abs(-3)` answers 100, and creating
// app.abs raises Note 1585 (This function 'abs' has the same name as a native
// function). So a caller that writes a bare call with the database in front
// of it, to reach a stored function from a session that selected no
// database, must leave such a name bare, or the call reaches another
// function.
//
// The names are the union of both engines' function and operator help topics
// on MySQL 26.10 and MariaDB 12.3, and the functions whose topic carries the
// word FUNCTION after the name, such as IF and REPLACE. A name native on one
// engine only is native here, which leaves the call as written: that is the
// statement the server resolves as before.
func NativeFunction(name string) bool {
	_, native := nativeFunctions[strings.ToLower(strings.TrimSpace(name))]
	return native
}

// nativeFunctions are the names [NativeFunction] answers, in lower case.
var nativeFunctions = func() map[string]struct{} {
	names := []string{
		"abs", "acos", "add_months", "adddate", "addtime", "aes_decrypt", "aes_encrypt", "any_value",
		"area", "asbinary", "ascii", "asin", "astext", "aswkb", "aswkt", "asymmetric_decrypt",
		"asymmetric_encrypt", "asymmetric_sign", "asymmetric_verify", "atan", "atan2", "avg",
		"benchmark", "bin", "bin_to_uuid", "binlog_gtid_pos", "bit_and", "bit_count", "bit_length",
		"bit_or", "bit_xor", "boundary", "buffer", "can_access_column", "can_access_database",
		"can_access_table", "can_access_user", "can_access_view", "cast", "ceil", "ceiling",
		"centroid", "char", "char_length", "character_length", "charset", "chr", "coalesce",
		"coercibility", "collation", "compress", "concat", "concat_ws", "connection_id", "contains",
		"conv", "convert", "convert_tz", "convexhull", "cos", "cot", "count", "crc32", "crc32c",
		"create_asymmetric_priv_key", "create_asymmetric_pub_key", "create_digest", "crosses",
		"cume_dist", "curdate", "current_date", "current_role", "current_time", "current_timestamp",
		"current_user", "curtime", "database", "date", "date_add", "date_format", "date_sub",
		"datediff", "day", "dayname", "dayofmonth", "dayofweek", "dayofyear", "decode_histogram",
		"decode_oracle", "default", "degrees", "dense_rank", "dimension", "disjoint", "distance",
		"elt", "encrypt", "endpoint", "envelope", "equals", "exp", "export_set", "exteriorring",
		"extract", "extractvalue", "field", "find_in_set", "first_value", "floor", "format",
		"format_bytes", "format_pico_time", "found_rows", "from_base64", "from_days", "from_unixtime",
		"geomcollfromtext", "geomcollfromwkb", "geometry", "geometrycollection",
		"geometrycollectionfromtext", "geometrycollectionfromwkb", "geometryfromtext",
		"geometryfromwkb", "geometryn", "geometrytype", "geomfromtext", "geomfromwkb",
		"get_dd_column_privileges", "get_dd_create_options", "get_dd_index_sub_part_length",
		"get_format", "get_lock", "glength", "greatest", "group_concat", "grouping", "gtid_subset",
		"gtid_subtract", "hex", "hour", "icu_version", "if", "ifnull", "inet_aton", "inet_ntoa",
		"inet6_aton", "inet6_ntoa", "insert", "instr", "interiorringn", "internal_auto_increment",
		"internal_avg_row_length", "internal_check_time", "internal_checksum", "internal_data_free",
		"internal_data_length", "internal_dd_char_length", "internal_get_comment_or_error",
		"internal_get_enabled_role_json", "internal_get_hostname", "internal_get_username",
		"internal_get_view_warning_or_error", "internal_index_column_cardinality",
		"internal_index_length", "internal_is_enabled_role", "internal_is_mandatory_role",
		"internal_keys_disabled", "internal_max_data_length", "internal_table_rows",
		"internal_update_time", "intersects", "interval", "is_free_lock", "is_ipv4", "is_ipv4_compat",
		"is_ipv4_mapped", "is_ipv6", "is_used_lock", "is_uuid", "is_visible_dd_object", "isclosed",
		"isempty", "isnull", "isring", "issimple", "json_array", "json_array_append",
		"json_array_insert", "json_arrayagg", "json_contains", "json_contains_path", "json_depth",
		"json_extract", "json_insert", "json_keys", "json_length", "json_merge", "json_merge_patch",
		"json_merge_preserve", "json_object", "json_objectagg", "json_overlaps", "json_pretty",
		"json_quote", "json_remove", "json_replace", "json_schema_valid",
		"json_schema_validation_report", "json_search", "json_set", "json_storage_free",
		"json_storage_size", "json_table", "json_type", "json_unquote", "json_valid", "json_value",
		"kdf", "lag", "last_day", "last_insert_id", "last_value", "lastval", "lcase", "lead", "least", "left",
		"length", "lengthb", "linefromtext", "linefromwkb", "linestring", "linestringfromtext",
		"linestringfromwkb", "ln", "load_file", "localtime", "localtimestamp", "locate", "log",
		"log10", "log2", "lower", "lpad", "ltrim", "make_set", "makedate", "maketime",
		"master_gtid_wait", "master_pos_wait", "match", "max", "mbrcontains", "mbrcoveredby",
		"mbrcovers", "mbrdisjoint", "mbrequal", "mbrequals", "mbrintersects", "mbroverlaps",
		"mbrtouches", "mbrwithin", "md5", "microsecond", "mid", "min", "minute", "mlinefromtext",
		"mlinefromwkb", "mod", "month", "monthname", "months_between", "mpointfromtext",
		"mpointfromwkb", "mpolyfromtext", "mpolyfromwkb", "multilinestring", "multilinestringfromtext",
		"multilinestringfromwkb", "multipoint", "multipointfromtext", "multipointfromwkb",
		"multipolygon", "multipolygonfromtext", "multipolygonfromwkb", "name_const",
		"natural_sort_key", "nextval", "now", "nth_value", "ntile", "nullif", "numgeometries",
		"numinteriorrings", "numpoints", "nvl", "nvl2", "oct", "octet_length", "old_password",
		"old_value", "operators", "ord", "overlaps", "parentheses", "password", "percent_rank",
		"period_add", "period_diff", "pi", "point", "pointfromtext", "pointfromwkb", "pointn",
		"pointonsurface", "polyfromtext", "polyfromwkb", "polygon", "polygonfromtext",
		"polygonfromwkb", "position", "pow", "power", "ps_current_thread_id", "ps_thread_id",
		"quarter", "quote", "radians", "rand", "random_bytes", "rank", "regexp_instr", "regexp_like",
		"regexp_replace", "regexp_substr", "release_all_locks", "release_lock", "repeat", "replace",
		"reverse", "right", "roles_graphml", "round", "row_count", "row_number", "rownum", "rpad",
		"rtrim", "schema", "sec_to_time", "second", "session_user", "setval", "sformat", "sha1",
		"sha2", "sign", "sin", "sleep", "soundex", "source_pos_wait", "space", "sqrt", "srid",
		"st_area", "st_asbinary", "st_asgeojson", "st_astext", "st_aswkb", "st_aswkt", "st_boundary",
		"st_buffer", "st_buffer_strategy", "st_centroid", "st_collect", "st_contains", "st_convexhull",
		"st_crosses", "st_difference", "st_dimension", "st_disjoint", "st_distance",
		"st_distance_sphere", "st_endpoint", "st_envelope", "st_equals", "st_exteriorring",
		"st_frechetdistance", "st_geohash", "st_geomcollfromtext", "st_geomcollfromwkb",
		"st_geometrycollectionfromtext", "st_geometrycollectionfromwkb", "st_geometryfromtext",
		"st_geometryfromwkb", "st_geometryn", "st_geometrytype", "st_geomfromgeojson",
		"st_geomfromtext", "st_geomfromwkb", "st_hausdorffdistance", "st_interiorringn",
		"st_intersection", "st_intersects", "st_isclosed", "st_isempty", "st_isring", "st_issimple",
		"st_isvalid", "st_latfromgeohash", "st_latitude", "st_length", "st_linefromtext",
		"st_linefromwkb", "st_lineinterpolatepoint", "st_lineinterpolatepoints",
		"st_linestringfromtext", "st_linestringfromwkb", "st_longfromgeohash", "st_longitude",
		"st_makeenvelope", "st_mlinefromtext", "st_mlinefromwkb", "st_mpointfromtext",
		"st_mpointfromwkb", "st_mpolyfromtext", "st_mpolyfromwkb", "st_multilinestringfromtext",
		"st_multipointfromtext", "st_multipointfromwkb", "st_multipolygonfromtext",
		"st_multipolygonfromwkb", "st_numgeometries", "st_numinteriorrings", "st_numpoints",
		"st_overlaps", "st_pointatdistance", "st_pointfromgeohash", "st_pointfromtext",
		"st_pointfromwkb", "st_pointn", "st_pointonsurface", "st_polyfromtext", "st_polyfromwkb",
		"st_polygonfromtext", "st_polygonfromwkb", "st_relate", "st_simplify", "st_srid",
		"st_startpoint", "st_swapxy", "st_symdifference", "st_touches", "st_transform", "st_union",
		"st_validate", "st_within", "st_x", "st_y", "startpoint", "statement_digest",
		"statement_digest_text", "std", "stddev", "stddev_pop", "stddev_samp", "str_to_date", "strcmp",
		"string_to_vector", "subdate", "substr", "substring", "substring_index", "subtime", "sum",
		"sys_guid", "sysdate", "system_user", "tan", "time", "time_format", "time_to_sec", "timediff",
		"timestamp", "timestampadd", "timestampdiff", "to_base64", "to_char", "to_date", "to_days",
		"to_number", "to_seconds", "touches", "trim", "trim_oracle", "trunc", "truncate", "ucase",
		"uncompress", "uncompressed_length", "unhex", "unix_timestamp", "updatexml", "upper", "user",
		"utc_date", "utc_time", "utc_timestamp", "uuid", "uuid_short", "uuid_to_bin", "uuid_v4",
		"uuid_v7", "validate_password_strength", "value", "values", "var_pop", "var_samp", "variance",
		"vec_distance", "vec_distance_cosine", "vec_distance_euclidean", "vec_fromtext", "vec_totext",
		"vector_dim", "vector_to_string", "version", "wait_for_executed_gtid_set", "week", "weekday",
		"weekofyear", "weight_string", "within", "wkb", "wkt", "x", "xxh3", "xxh32", "y", "year",
		"yearweek",
	}
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}()
