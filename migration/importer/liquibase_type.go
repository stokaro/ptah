package importer

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
)

// liquibaseType is a column type written for the target.
type liquibaseType struct {
	sql string
	// standard is the name the type has in Liquibase's vocabulary, as
	// [liquibaseStandardTypes] spells it, and empty for a type outside it.
	standard string
	// autoIncrement reports that the type itself declares a counter, as
	// `bigserial` does.
	autoIncrement bool
}

// liquibaseStandardTypes maps each type name Liquibase knows, in lower case, to
// its name in [descriptor.PortableTypeNames]. The set is the one Liquibase 5.0.4
// answers with a type of the target database; it writes any other name as the
// changelog has it, because the name may be a type of the author's own.
//
// `java.lang.Float` and the JDBC REAL are the double-precision `float`: that is
// the type Liquibase writes for them on every database except SQL Server.
var liquibaseStandardTypes = map[string]string{
	"bigint": "bigint", "int8": "bigint", "java.sql.types.bigint": "bigint",
	"java.lang.long": "bigint", "java.math.biginteger": "bigint",
	"int": "int", "integer": "int", "int4": "int", "java.sql.types.integer": "int", "java.lang.integer": "int",
	"mediumint": "mediumint",
	"smallint":  "smallint", "int2": "smallint", "java.sql.types.smallint": "smallint",
	"tinyint": "tinyint", "java.sql.types.tinyint": "tinyint",

	"decimal": "decimal", "java.sql.types.decimal": "decimal", "java.math.bigdecimal": "decimal",
	"numeric": "numeric", "number": "numeric", "java.sql.types.numeric": "numeric",
	"currency": "currency", "money": "currency", "smallmoney": "smallmoney",
	"double": "double", "double precision": "double",
	"java.sql.types.double": "double", "java.sql.types.double precision": "double", "java.lang.double": "double",
	"float": "float", "java.sql.types.float": "float", "java.lang.float": "float", "java.sql.types.real": "float",
	"real": "real",

	"boolean": "boolean", "bool": "boolean", "java.sql.types.boolean": "boolean", "java.lang.boolean": "boolean",
	"bit": "bit", "java.sql.types.bit": "bit",

	"char": "char", "character": "char", "java.sql.types.char": "char",
	"nchar": "nchar", "java.sql.types.nchar": "nchar",
	"varchar": "varchar", "varchar2": "varchar", "character varying": "varchar", "char varying": "varchar",
	"java.sql.types.varchar": "varchar", "java.lang.string": "varchar",
	"nvarchar": "nvarchar", "nvarchar2": "nvarchar", "national character varying": "nvarchar",
	"java.sql.types.nvarchar": "nvarchar",

	"text": "text", "tinytext": "tinytext", "mediumtext": "mediumtext",
	"clob": "clob", "longtext": "clob", "ntext": "clob", "longvarchar": "clob", "longnvarchar": "clob",
	"java.sql.types.clob": "clob", "java.sql.types.nclob": "clob",
	"java.sql.types.longvarchar": "clob", "java.sql.types.longnvarchar": "clob",
	"nclob": "nclob",

	"blob": "blob", "java.sql.types.blob": "blob", "tinyblob": "tinyblob", "mediumblob": "mediumblob",
	"longblob": "longblob", "longvarbinary": "longblob", "image": "longblob",
	"java.sql.types.longvarbinary": "longblob", "java.sql.types.varbinary": "longblob", "java.sql.types.binary": "longblob",
	"binary": "binary", "varbinary": "varbinary",

	"date": "date", "java.sql.types.date": "date", "java.sql.date": "date",
	"time": "time", "time without time zone": "time", "java.sql.types.time": "time", "java.sql.time": "time",
	"timetz": "timetz", "time with time zone": "timetz",
	"datetime": "datetime", "java.sql.types.datetime": "datetime", "java.util.date": "datetime",
	"datetime2": "datetime2", "smalldatetime": "smalldatetime",
	"timestamp": "timestamp", "timestamp without time zone": "timestamp",
	"java.sql.types.timestamp": "timestamp", "java.sql.timestamp": "timestamp",
	"timestamptz": "timestamptz", "timestamp with time zone": "timestamptz",
	"java.sql.types.timestamp_with_timezone": "timestamptz",
	"timestamp with local time zone":         "timestampltz",

	"uuid": "uuid", "uniqueidentifier": "uuid", "java.util.uuid": "uuid",
	"xml": "xml", "xmltype": "xml", "java.sql.types.sqlxml": "xml",
	"geometry": "geometry", "geography": "geography",
}

// liquibaseSerialTypes maps the type names that declare a counter to the
// integer type the counter has.
var liquibaseSerialTypes = map[string]string{
	"smallserial": "smallint", "serial": "int", "serial4": "int", "bigserial": "bigint", "serial8": "bigint",
}

// liquibaseSizedType is the standard type of a name whose arguments make it another:
// a length of `max` is the large type, and a JDBC BLOB with a length is a
// binary string rather than a large object.
func liquibaseSizedType(standard, name, args string) string {
	size := strings.ToLower(strings.TrimSpace(strings.Trim(args, "()")))
	switch {
	case standard == "bit" && size != "" && size != "1":
		return "bit string"
	case name == "java.sql.types.blob" && size != "":
		return "longblob"
	case size != "max":
		return standard
	case standard == "varchar":
		return "clob"
	case standard == "nvarchar":
		return "nclob"
	case standard == "varbinary":
		return "longblob"
	default:
		return standard
	}
}

// liquibaseColumnType writes a Liquibase column type for dialect.
//
// A type is a name from Liquibase's vocabulary or the author's own. Liquibase
// writes the first as the type the database has, so `clob` is TEXT on
// PostgreSQL and LONGTEXT on MySQL; the dialect's PortableTypes hold that
// answer, and a name they do not state is refused, because the database has no
// type for it. A name outside the vocabulary is written as it stands: it may be
// a type the author created. The dialect renderer then canonicalizes the
// result, as it does every declared type. A dialect that states no portable
// types gets each name as the changelog has it.
//
// A property reference never reaches this function: the changeset holding one
// is refused before any change converts.
func liquibaseColumnType(dialect, declared string) (liquibaseType, error) {
	declared = strings.TrimSpace(declared)
	if declared == "" {
		return liquibaseType{}, fmt.Errorf("type %q is empty", declared)
	}
	described, _ := platform.Lookup(dialect)
	portable := described.Conversion.PortableTypes
	written := parseLiquibaseType(declared)
	if written.standard == "" {
		if strings.HasPrefix(strings.ToLower(declared), "java.") {
			return liquibaseType{}, fmt.Errorf("type %q is a Java name that stands for no column type; write a type %s has", declared, dialect)
		}
		return liquibaseType{sql: declared}, nil
	}
	if len(portable) == 0 {
		return written.verbatim(declared), nil
	}
	template, ok := portable[written.standard]
	if !ok {
		return liquibaseType{}, fmt.Errorf("%s has no type for %q; write a type it has", dialect, declared)
	}
	if written.unsigned() && portable["unsigned"] == "" {
		if template = portable["unsigned integer"]; template == "" || !written.unsignedInteger() {
			return liquibaseType{}, fmt.Errorf("type %q: %s has no unsigned types; write a type it has", declared, dialect)
		}
		written.args, written.rest = "", ""
	}
	sql, err := written.fill(template)
	if err != nil {
		return liquibaseType{}, fmt.Errorf("type %q: %s takes %w", declared, dialect, err)
	}
	if strings.EqualFold(sql, written.text) {
		// The database reads the changelog's own spelling, so its case stays.
		sql = written.text
	}
	return liquibaseType{sql: sql + written.rest, standard: written.standard, autoIncrement: written.autoIncrement}, nil
}

// liquibaseTypeText is a declared type split into its parts.
type liquibaseTypeText struct {
	// text is the declared type without rest.
	text string
	// name is the declared name in lower case, and standard what it is called
	// in Liquibase's vocabulary.
	name, standard string
	// args are the arguments with their parentheses, empty where none is
	// written.
	args string
	// rest is what follows the name and the arguments, with the space before
	// it: `unsigned`, a collation, or the brackets of an array.
	rest string
	// autoIncrement reports that the type declares a counter.
	autoIncrement bool
}

// unsigned reports a type with the modifier. MySQL gives a type with ZEROFILL the
// modifier as well.
func (t liquibaseTypeText) unsigned() bool {
	return slices.ContainsFunc(strings.Fields(t.rest), isUnsignedWord)
}

// unsignedInteger reports an integer type with nothing after it but the modifier.
func (t liquibaseTypeText) unsignedInteger() bool {
	return slices.Contains([]string{"bigint", "int", "mediumint", "smallint", "tinyint"}, t.standard) &&
		!slices.ContainsFunc(strings.Fields(t.rest), func(word string) bool { return !isUnsignedWord(word) })
}

func isUnsignedWord(word string) bool {
	return strings.EqualFold(word, "unsigned") || strings.EqualFold(word, "zerofill")
}

// fill writes the declared arguments into template. The error names what the
// target takes instead of them.
func (t liquibaseTypeText) fill(template string) (string, error) {
	template, otherwise, split := strings.Cut(template, descriptor.PortableTypeOtherwise)
	if t.args == "" && strings.Contains(template, "!}") {
		if !split {
			return "", errors.New("a length after the name")
		}
		return otherwise, nil
	}
	length, numeric := liquibaseTypeLength(t.args)
	if strings.Contains(template, "{length") && !numeric {
		return "", errors.New("a number as the length")
	}
	return strings.NewReplacer(
		descriptor.PortableTypeArguments, t.args,
		descriptor.PortableTypeRequiredArguments, t.args,
		descriptor.PortableTypeLength, length,
		descriptor.PortableTypeRequiredLength, length,
		descriptor.PortableTypeFraction, liquibaseTypeFraction(t.args),
	).Replace(template), nil
}

// verbatim is the type for a dialect that states no portable types. A JDBC name
// is a type name of no database, so it is written as the standard name.
func (t liquibaseTypeText) verbatim(declared string) liquibaseType {
	converted := liquibaseType{sql: declared, standard: t.standard}
	if strings.HasPrefix(t.name, "java.") {
		converted.sql = t.standard + t.args + t.rest
	}
	return converted
}

// liquibaseTypeParts splits a declared type at its first parenthesis or
// bracket. The arguments of a type hold no nested parentheses.
var liquibaseTypeParts = regexp.MustCompile(`(?s)^([^(\[]*)(\([^()]*\))?(.*)$`)

// parseLiquibaseType splits a declared type and looks its name up. The zone of
// `timestamp(3) with time zone` stands after the arguments and is part of the
// name. A name may be several words, so the longest run of words the vocabulary
// has is the name, and what follows it is the rest.
func parseLiquibaseType(declared string) liquibaseTypeText {
	parts := liquibaseTypeParts.FindStringSubmatch(declared)
	head, args, rest := parts[1], parts[2], parts[3]
	if zone := liquibaseTypeZone.FindString(rest); zone != "" {
		head = strings.TrimSpace(head) + zone
		rest = rest[len(zone):]
	}
	words := strings.Fields(strings.ToLower(head))
	for count := len(words); count > 0; count-- {
		name := strings.Join(words[:count], " ")
		written := liquibaseTypeText{name: name, args: strings.TrimSpace(args), text: declared, rest: rest}
		standard, known := liquibaseStandardTypes[name]
		if !known {
			standard, written.autoIncrement = liquibaseSerialTypes[name], liquibaseSerialTypes[name] != ""
		}
		if standard == "" {
			continue
		}
		written.standard = liquibaseSizedType(standard, name, args)
		if standard == "double" && !strings.Contains(args, ",") {
			// A precision alone chooses no other type, and MySQL refuses one
			// without a scale.
			written.args = ""
		}
		following := words[count:]
		switch {
		case len(following) == 0:
			written.text = strings.TrimSpace(strings.TrimSuffix(declared, rest))
		case args != "":
			// The arguments belong to what follows the name, as in
			// `int identity(1,1)`, which is SQL Server's own spelling.
			return liquibaseTypeText{}
		default:
			spelled := strings.Fields(head)
			written.text = strings.Join(spelled[:count], " ")
			written.autoIncrement = slices.Equal(following, []string{"identity"})
			if !written.autoIncrement {
				written.rest = " " + strings.Join(spelled[count:], " ") + rest
			}
		}
		return written
	}
	return liquibaseTypeText{}
}

// liquibaseTypeZone matches the zone of a time or timestamp type after its
// precision.
var liquibaseTypeZone = regexp.MustCompile(`(?i)^\s*with(?:out|\s+local)?\s+time\s+zone\b`)

// liquibaseTypeFraction returns args with a precision above six digits lowered to
// six.
func liquibaseTypeFraction(args string) string {
	precision, err := strconv.Atoi(strings.TrimSpace(strings.Trim(args, "()")))
	if err != nil || precision <= 6 {
		return args
	}
	return "(6)"
}

// liquibaseLength matches the length of a character type, with the unit Oracle
// lets it carry.
var liquibaseLength = regexp.MustCompile(`(?i)^\(\s*(\d+)(?:\s+(?:char|byte))?\s*\)$`)

// liquibaseTypeLength returns args with the number alone. It reports false when
// args is something other than a length.
func liquibaseTypeLength(args string) (length string, ok bool) {
	if args == "" {
		return "", true
	}
	match := liquibaseLength.FindStringSubmatch(args)
	if match == nil {
		return "", false
	}
	return "(" + match[1] + ")", true
}
