package mysqlcharset

import "strings"

// binaryTypes maps a character type to the binary type the server stores it
// as under the binary character set.
var binaryTypes = map[string]string{
	"char": "binary", "character": "binary", "varchar": "varbinary",
	"tinytext": "tinyblob", "text": "blob", "mediumtext": "mediumblob", "longtext": "longblob",
}

// BinaryType returns the catalog type of a character column declared with
// CHARACTER SET binary. An ENUM or SET keeps its type. Both a separate
// column setting and a character set in the type text use this conversion.
func BinaryType(declared string) (string, bool) {
	name, args, hasArgs := strings.Cut(strings.TrimSpace(declared), "(")
	binary, ok := binaryTypes[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return "", false
	}
	if hasArgs {
		if !strings.HasSuffix(args, ")") {
			return "", false
		}
		binary += "(" + args
	}
	return binary, true
}
