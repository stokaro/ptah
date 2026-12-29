package mssql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlstorage"
)

// The storage objects are the database's, not a schema's: a filegroup, a
// partition function and a partition scheme live in no schema, so the schema
// predicate narrows none of these reads, as it does not narrow a
// database-scoped extended property.

// filegroupQuery reads every rows filegroup but PRIMARY, which every database
// holds, with its data files in file order. FILESTREAM and memory-optimized
// filegroups are not rows filegroups and are not read; neither is the log,
// which belongs to no filegroup.
const filegroupQuery = `
	SELECT fg.data_space_id, fg.name, COALESCE(df.name, N''), COALESCE(df.physical_name, N'')
	FROM sys.filegroups AS fg
	LEFT JOIN sys.database_files AS df ON df.data_space_id = fg.data_space_id AND df.type = 0
	WHERE fg.type = 'FG' AND fg.data_space_id <> 1
	ORDER BY fg.data_space_id, df.file_id`

// partitionFunctionQuery reads each partition function with its one
// parameter and its boundary values in order. A boundary is a sql_variant
// that SQL Server holds in the parameter's type, so the parameter's type
// decides how the value is written back as a literal. A date or time is
// written in ISO 8601 (style 126), so the text does not depend on the
// session's language.
const partitionFunctionQuery = `
	SELECT pf.function_id, pf.name, pf.boundary_value_on_right,
		TYPE_NAME(pp.system_type_id), pp.max_length, pp.precision, pp.scale, rv.boundary_id,
		CASE WHEN TYPE_NAME(pp.system_type_id) IN (N'date', N'datetime', N'datetime2', N'smalldatetime', N'datetimeoffset', N'time')
			THEN CONVERT(NVARCHAR(4000), rv.value, 126)
			WHEN TYPE_NAME(pp.system_type_id) IN (N'money', N'smallmoney')
			THEN CONVERT(NVARCHAR(4000), CONVERT(money, rv.value), 2)
			WHEN TYPE_NAME(pp.system_type_id) IN (N'float', N'real')
			THEN CONVERT(NVARCHAR(4000), CONVERT(float, rv.value), 3)
			ELSE CONVERT(NVARCHAR(4000), rv.value) END
	FROM sys.partition_functions AS pf
	JOIN sys.partition_parameters AS pp ON pp.function_id = pf.function_id AND pp.parameter_id = 1
	LEFT JOIN sys.partition_range_values AS rv ON rv.function_id = pf.function_id AND rv.parameter_id = 1
	ORDER BY pf.function_id, rv.boundary_id`

// partitionSchemeQuery reads each partition scheme with its function and the
// filegroup of each partition. A scheme also records the filegroup it uses
// next after a split, which ALL TO marks, as one destination past the
// function's partitions; the fanout bound leaves it out, since no
// declaration states it.
const partitionSchemeQuery = `
	SELECT ps.data_space_id, ps.name, pf.name, COALESCE(fg.name, N'')
	FROM sys.partition_schemes AS ps
	JOIN sys.partition_functions AS pf ON pf.function_id = ps.function_id
	LEFT JOIN sys.destination_data_spaces AS dds
		ON dds.partition_scheme_id = ps.data_space_id AND dds.destination_id <= pf.fanout
	LEFT JOIN sys.filegroups AS fg ON fg.data_space_id = dds.data_space_id
	ORDER BY ps.data_space_id, dds.destination_id`

// storageObjects is what one read found: the objects it describes, and the
// ones it found and cannot describe, as coverage.
type storageObjects struct {
	found           []schemaext.Value
	unrepresentable []schemaext.SubjectCoverage
}

// readStorage reads the filegroups, partition functions and partition schemes
// of the database.
func (r *Reader) readStorage(ctx context.Context) (storageObjects, error) {
	var objects storageObjects
	for _, read := range []func(context.Context, *storageObjects) error{r.readFilegroups, r.readPartitionFunctions, r.readPartitionSchemes} {
		if err := read(ctx, &objects); err != nil {
			return storageObjects{}, err
		}
	}
	return objects, nil
}

func (r *Reader) readFilegroups(ctx context.Context, objects *storageObjects) error {
	rows, err := r.db.QueryContext(ctx, filegroupQuery)
	if err != nil {
		return err
	}
	defer rows.Close()

	var groups []*mssqlstorage.ObservedFilegroup
	last := -1
	for rows.Next() {
		var id int
		var name, file, path string
		if err := rows.Scan(&id, &name, &file, &path); err != nil {
			return err
		}
		if id != last || len(groups) == 0 {
			groups = append(groups, &mssqlstorage.ObservedFilegroup{Name: name})
			last = id
		}
		if file != "" {
			group := groups[len(groups)-1]
			group.Files = append(group.Files, mssqlstorage.File{Name: file, Path: path})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, group := range groups {
		objects.add(group, mssqlstorage.FilegroupKind, group.Name, mssqlstorage.ValidateObservedFilegroup(group))
	}
	return nil
}

func (r *Reader) readPartitionFunctions(ctx context.Context, objects *storageObjects) error {
	rows, err := r.db.QueryContext(ctx, partitionFunctionQuery)
	if err != nil {
		return err
	}
	defer rows.Close()

	type read struct {
		function *mssqlstorage.ObservedFunction
		problem  error
	}
	var functions []*read
	last := -1
	for rows.Next() {
		var id, maxLength, precision, scale int
		var name, typeName string
		var right bool
		var boundary sql.NullInt64
		var text sql.NullString
		if err := rows.Scan(&id, &name, &right, &typeName, &maxLength, &precision, &scale, &boundary, &text); err != nil {
			return err
		}
		if id != last || len(functions) == 0 {
			function := &mssqlstorage.ObservedFunction{Name: name, Input: mssqlstorage.CanonicalType(partitionInputType(typeName, maxLength, precision, scale)), Range: "LEFT"}
			if right {
				function.Range = "RIGHT"
			}
			functions = append(functions, &read{function: function})
			last = id
		}
		current := functions[len(functions)-1]
		if !boundary.Valid {
			continue
		}
		literal, err := boundaryLiteral(typeName, text)
		if err != nil {
			current.problem = err
			continue
		}
		current.function.Values = append(current.function.Values, literal)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, function := range functions {
		problem := function.problem
		if problem == nil {
			problem = mssqlstorage.ValidateObservedFunction(function.function)
		}
		objects.add(function.function, mssqlstorage.FunctionKind, function.function.Name, problem)
	}
	return nil
}

func (r *Reader) readPartitionSchemes(ctx context.Context, objects *storageObjects) error {
	rows, err := r.db.QueryContext(ctx, partitionSchemeQuery)
	if err != nil {
		return err
	}
	defer rows.Close()

	var schemes []*mssqlstorage.PartitionScheme
	last := -1
	for rows.Next() {
		var id int
		var name, function, filegroup string
		if err := rows.Scan(&id, &name, &function, &filegroup); err != nil {
			return err
		}
		if id != last || len(schemes) == 0 {
			schemes = append(schemes, &mssqlstorage.PartitionScheme{Name: name, Function: function})
			last = id
		}
		if filegroup != "" {
			scheme := schemes[len(schemes)-1]
			scheme.Filegroups = append(scheme.Filegroups, filegroup)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, scheme := range schemes {
		observed := mssqlstorage.ObservedScheme(scheme.Canonical())
		objects.add(&observed, mssqlstorage.SchemeKind, observed.Name, mssqlstorage.ValidateObservedScheme(&observed))
	}
	return nil
}

// add records value, or, when the read found it and cannot describe it, the
// knowledge that it is there: a comparison then leaves it as it is rather
// than dropping it or failing the whole read.
func (o *storageObjects) add(value schemaext.Value, kind schemaext.Kind, name string, problem error) {
	if problem != nil {
		o.unrepresentable = append(o.unrepresentable, schemaext.SubjectCoverage{Kind: kind, Subject: mssqlstorage.Ref(kind, name),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: problem.Error()}})
		return
	}
	o.found = append(o.found, value)
}

// partitionInputType spells a partition function's parameter type with the
// length, precision or scale SQL Server keeps for it. A length is in bytes,
// so a Unicode type's is halved, and -1 is max.
func partitionInputType(name string, maxLength, precision, scale int) string {
	name = strings.ToLower(name)
	switch name {
	case "char", "varchar", "binary", "varbinary", "nchar", "nvarchar":
		if maxLength == -1 {
			return name + "(max)"
		}
		if name == "nchar" || name == "nvarchar" {
			maxLength /= 2
		}
		return fmt.Sprintf("%s(%d)", name, maxLength)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", name, precision, scale)
	case "datetime2", "time", "datetimeoffset":
		return fmt.Sprintf("%s(%d)", name, scale)
	default:
		return name
	}
}

// boundaryLiteral writes a boundary value of the parameter type baseType as
// the literal a CREATE PARTITION FUNCTION carries: a number bare, a
// character value as N'...', and a date, a time or a uniqueidentifier as
// '...', every inner quote doubled. A NULL boundary and a value of any other
// type, binary among them, are refused: no literal of this form writes them
// back as they are.
func boundaryLiteral(baseType string, text sql.NullString) (string, error) {
	if !text.Valid {
		return "", errors.New("a NULL boundary value, which Ptah cannot write back")
	}
	quoted := "'" + strings.ReplaceAll(text.String, "'", "''") + "'"
	switch strings.ToLower(baseType) {
	case "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "float", "real", "money", "smallmoney", "bit":
		return strings.TrimSpace(text.String), nil
	case "char", "varchar", "nchar", "nvarchar":
		return "N" + quoted, nil
	case "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "time", "uniqueidentifier":
		return quoted, nil
	default:
		return "", fmt.Errorf("a boundary value of type %s, which Ptah cannot write back", baseType)
	}
}

// recordStorage adds the storage objects the read found to db as the owner's
// objects, and the knowledge that the read looked: a filegroup, a function or
// a scheme this read did not return is one the database does not have.
func recordStorage(db *catalog.Database, found storageObjects) error {
	objects := db.FeatureObjects
	for _, value := range found.found {
		object, err := mssqlstorage.ObservedObject(value)
		if err != nil {
			return err
		}
		if objects, err = objects.With(object); err != nil {
			return err
		}
	}
	known, err := mssqlstorage.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, found.unrepresentable)
	if err != nil {
		return err
	}
	if db.FeatureCoverage, err = db.FeatureCoverage.Combine(known); err != nil {
		return err
	}
	db.FeatureObjects = objects
	return nil
}
