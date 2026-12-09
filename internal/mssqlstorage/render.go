package mssqlstorage

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/internal/sqlident"
)

// Handlers returns the render descriptor of an [Operation].
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{renderer.TypedHandler(&Operation{}, ast.StatementExtension, validateRender, render)}
}

func validateRender(ctx renderer.ExtensionContext, value *Operation) error {
	if platform.NormalizeDialect(ctx.Target) != platform.SQLServer {
		return renderer.UnsupportedExtension(ctx.Target, OperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

func render(_ renderer.ExtensionContext, value *Operation) ([]string, error) {
	return Statements(value), nil
}

// Statements writes the statements of a valid operation, one per element.
//
// ALTER DATABASE names the database as CURRENT, so a statement planned
// against one database applies to whichever database the connection uses.
func Statements(value *Operation) []string {
	switch value.Action {
	case CreateFilegroup:
		statements := []string{"ALTER DATABASE CURRENT ADD FILEGROUP " + quote(value.Filegroup.Name) + ";"}
		for _, file := range value.Filegroup.Files {
			statements = append(statements, addFile(value.Filegroup.Name, file))
		}
		return statements
	case DropFilegroup:
		statements := make([]string, 0, len(value.Filegroup.Files)+1)
		for _, file := range value.Filegroup.Files {
			statements = append(statements, removeFile(file))
		}
		return append(statements, "ALTER DATABASE CURRENT REMOVE FILEGROUP "+quote(value.Filegroup.Name)+";")
	case AddFile:
		return []string{addFile(value.Filegroup.Name, value.Filegroup.Files[0])}
	case RemoveFile:
		return []string{removeFile(value.Filegroup.Files[0])}
	case CreateFunction:
		function := value.Function.Canonical()
		return []string{"CREATE PARTITION FUNCTION " + quote(function.Name) + " (" + function.Input + ") AS RANGE " + function.Range +
			" FOR VALUES (" + strings.Join(trimmed(function.Values), ", ") + ");"}
	case DropFunction:
		return []string{"DROP PARTITION FUNCTION " + quote(value.Function.Name) + ";"}
	case CreateScheme:
		scheme := value.Scheme.Canonical()
		filegroups := make([]string, 0, len(scheme.Filegroups))
		for _, filegroup := range scheme.Filegroups {
			filegroups = append(filegroups, quote(filegroup))
		}
		to := "TO"
		if len(filegroups) == 1 {
			to = "ALL TO"
		}
		return []string{"CREATE PARTITION SCHEME " + quote(scheme.Name) + " AS PARTITION " + quote(scheme.Function) + " " + to +
			" (" + strings.Join(filegroups, ", ") + ");"}
	case DropScheme:
		return []string{"DROP PARTITION SCHEME " + quote(value.Scheme.Name) + ";"}
	default:
		return nil
	}
}

// addFile adds one file to a filegroup.
//
// A file with a path is added at that path, written as the declaration wrote
// it. A file without one is placed in the directory that holds the database's
// primary data file, under <database>_<file>.ndf. FILENAME takes only a
// literal, so that statement reads the directory and runs the ALTER DATABASE
// through sp_executesql, as one statement a runner sends whole. The directory
// is the database's own, read on the server that runs the statement, so a
// plan applied to another server never writes into a directory the
// declaration did not name and that server does not use for this database.
func addFile(filegroup string, file File) string {
	name := "NAME = N" + stringLiteral(file.Name)
	to := " TO FILEGROUP " + quote(filegroup) + ";"
	if file.Path != "" {
		return "ALTER DATABASE CURRENT ADD FILE (" + name + ", FILENAME = N" + stringLiteral(file.Path) + ")" + to
	}
	batch := "DECLARE @ptah_path nvarchar(4000) = (SELECT LEFT(physical_name, LEN(physical_name) - PATINDEX(N'%[\\/]%', REVERSE(physical_name)) + 1)" +
		" FROM sys.database_files WHERE file_id = 1) + DB_NAME() + N" + stringLiteral("_"+file.Name+".ndf") + "; " +
		"DECLARE @ptah_add nvarchar(max) = N" + stringLiteral("ALTER DATABASE CURRENT ADD FILE ("+name+", FILENAME = N'") +
		" + REPLACE(@ptah_path, N'''', N'''''') + N" + stringLiteral("')"+strings.TrimSuffix(to, ";")) + "; EXEC (@ptah_add);"
	return "EXEC sp_executesql N" + stringLiteral(batch) + ";"
}

// removeFile removes one file. SQL Server refuses a file that holds data.
func removeFile(file File) string {
	return "ALTER DATABASE CURRENT REMOVE FILE " + quote(file.Name) + ";"
}

func trimmed(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, strings.TrimSpace(value))
	}
	return result
}

func quote(name string) string { return sqlident.Quote(platform.SQLServer, name) }

func stringLiteral(value string) string { return "'" + strings.ReplaceAll(value, "'", "''") + "'" }
