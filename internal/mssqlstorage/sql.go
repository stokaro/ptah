package mssqlstorage

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/tsqlddl"
)

// SQL reads SQL Server storage statements. A file amends an earlier
// declaration, including one in a preceding file of the same script.
func SQL() sqlext.Extension {
	return sqlext.Extension{Owner: Owner, Targets: []string{platform.SQLServer}, Kinds: Kinds(), Parser: sqlParser{}, Coverage: sqlCoverage, Patterns: []sqlext.Pattern{
		{Name: "filegroup", Site: sqlext.Statement, Words: []string{"ALTER", "DATABASE", "CURRENT", "ADD", "FILEGROUP"}, Targeted: true},
		{Name: "file", Site: sqlext.Statement, Words: []string{"ALTER", "DATABASE", "CURRENT", "ADD", "FILE"}, Targeted: true},
		{Name: "function", Site: sqlext.Statement, Words: []string{"CREATE", "PARTITION", "FUNCTION"}, Targeted: true},
		{Name: "scheme", Site: sqlext.Statement, Words: []string{"CREATE", "PARTITION", "SCHEME"}, Targeted: true},
	}}
}

func sqlCoverage(request sqlext.CoverageRequest) (schemaext.Coverage, error) {
	return storageCoverage(func(kind schemaext.Kind) bool {
		return !request.Declared.Select(func(ref objectidentity.ID) bool { return ref.Kind == objectidentity.Kind(kind) }).IsZero()
	})
}

type sqlParser struct{}
type sqlGroups map[string]Filegroup

func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	groups := sqlGroups{}
	for _, object := range request.Declared {
		if value, ok := object.Value.(*DesiredFilegroup); ok {
			groups[strings.ToLower(value.Name)] = Filegroup(*value).clone()
		}
	}
	result := sqlext.Result{}
	for _, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		value, err := groups.parse(claim)
		if err != nil {
			return sqlext.Result{}, err
		}
		result.Values = append(result.Values, value)
	}
	return result, nil
}

func (groups sqlGroups) parse(claim sqlext.Claim) (sqlext.Value, error) {
	r := tsqlddl.New(claim.Text)
	switch claim.Pattern {
	case "function":
		return partitionFunction(r)
	case "scheme":
		return partitionScheme(r)
	case "filegroup":
		r.Require("ALTER", "DATABASE", "CURRENT", "ADD", "FILEGROUP")
		group := Filegroup{Name: r.Name()}
		if err := r.Finish(); err != nil {
			return sqlext.Value{}, err
		}
		if err := ValidateFilegroup(group); err != nil {
			return sqlext.Value{}, err
		}
		groups[strings.ToLower(group.Name)] = group
		return sqlext.Value{Statement: &Operation{Action: CreateFilegroup, Filegroup: &group}, Objects: []schemaext.Object{DeclaredFilegroup(DesiredFilegroup(group))}}, nil
	case "file":
		return groups.file(r)
	default:
		return sqlext.Value{}, fmt.Errorf("unexpected SQL Server storage statement %q", claim.Pattern)
	}
}

func (groups sqlGroups) file(r *tsqlddl.Reader) (sqlext.Value, error) {
	r.Require("ALTER", "DATABASE", "CURRENT", "ADD", "FILE", "(", "NAME", "=")
	file := File{Name: r.Literal()}
	r.Require(",", "FILENAME", "=")
	file.Path = r.Literal()
	r.Require(")", "TO", "FILEGROUP")
	name := r.Name()
	if err := r.Finish(); err != nil {
		return sqlext.Value{}, err
	}
	key := strings.ToLower(name)
	group, ok := groups[key]
	if !ok {
		return sqlext.Value{}, fmt.Errorf("%w: ADD FILE names undeclared filegroup %q", sqlext.ErrUndeclared, name)
	}
	if file.Path == "" {
		return sqlext.Value{}, fmt.Errorf("ADD FILE %q needs a file path", file.Name)
	}
	group.Files = append(group.Files, file)
	if err := ValidateFilegroup(group); err != nil {
		return sqlext.Value{}, err
	}
	groups[key] = group
	action := &Operation{Action: AddFile, Filegroup: &Filegroup{Name: group.Name, Files: []File{file}}}
	return sqlext.Value{Statement: action, Replaces: []schemaext.Object{DeclaredFilegroup(DesiredFilegroup(group))}}, nil
}

func partitionFunction(r *tsqlddl.Reader) (sqlext.Value, error) {
	r.Require("CREATE", "PARTITION", "FUNCTION")
	f := PartitionFunction{Name: r.Name(), Input: r.Group(), Range: "LEFT"}
	r.Require("AS", "RANGE")
	if r.Take("RIGHT") {
		f.Range = "RIGHT"
	} else {
		r.Take("LEFT")
	}
	r.Require("FOR", "VALUES")
	text := r.Group()
	if err := r.Finish(); err != nil {
		return sqlext.Value{}, err
	}
	values, err := SplitList(text)
	if err != nil {
		return sqlext.Value{}, err
	}
	f.Values = values
	if err := ValidateFunction(f); err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Statement: &Operation{Action: CreateFunction, Function: &f}, Objects: []schemaext.Object{DeclaredFunction(DesiredFunction(f))}}, nil
}

func partitionScheme(r *tsqlddl.Reader) (sqlext.Value, error) {
	r.Require("CREATE", "PARTITION", "SCHEME")
	s := PartitionScheme{Name: r.Name()}
	r.Require("AS", "PARTITION")
	s.Function = r.Name()
	all := r.Take("ALL")
	r.Require("TO", "(")
	s.Filegroups = []string{r.Name()}
	for r.Take(",") {
		s.Filegroups = append(s.Filegroups, r.Name())
	}
	r.Require(")")
	if err := r.Finish(); err != nil {
		return sqlext.Value{}, err
	}
	if all && len(s.Filegroups) != 1 {
		return sqlext.Value{}, fmt.Errorf("partition scheme %q ALL TO requires one filegroup", s.Name)
	}
	s = s.Canonical()
	if err := ValidateScheme(s); err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Statement: &Operation{Action: CreateScheme, Scheme: &s}, Objects: []schemaext.Object{DeclaredScheme(DesiredScheme(s))}}, nil
}
