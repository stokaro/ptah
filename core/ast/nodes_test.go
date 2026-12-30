package ast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

func TestNewCreateTable(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users")

	c.Assert(table.Name, qt.Equals, "users")
	c.Assert(table.Columns, qt.IsNotNil)
	c.Assert(table.Columns, qt.HasLen, 0)
	c.Assert(table.Constraints, qt.IsNotNil)
	c.Assert(table.Constraints, qt.HasLen, 0)
	c.Assert(table.Options, qt.IsNotNil)
	c.Assert(table.Options, qt.HasLen, 0)
}

func TestCreateTableNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER")
	constraint := ast.NewPrimaryKeyConstraint("id")

	table := ast.NewCreateTable("users").
		SetIfNotExists().
		AddColumn(column).
		AddConstraint(constraint).
		SetOption("ENGINE", "InnoDB").
		SetSelectBody("SELECT * FROM seed_users")

	c.Assert(table.Name, qt.Equals, "users")
	c.Assert(table.IfNotExists, qt.IsTrue)
	c.Assert(table.Columns, qt.HasLen, 1)
	c.Assert(table.Columns[0], qt.Equals, column)
	c.Assert(table.Constraints, qt.HasLen, 1)
	c.Assert(table.Constraints[0], qt.Equals, constraint)
	c.Assert(table.Options["ENGINE"], qt.Equals, "InnoDB")
	c.Assert(table.SelectBody, qt.Equals, "SELECT * FROM seed_users")
}

func TestCreateTableNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.CreateTableNode{Name: "users"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"CreateTable:users"})
}

func TestCreateSchemaNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := ast.NewCreateSchema("public")
	node.IfNotExists = true

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"CreateSchema:public"})
}

func TestCreateDatabaseNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := ast.NewCreateDatabase("app")

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"CreateDatabase:app"})
}

func TestAlterTableNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.AlterTableNode{Name: "users"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"AlterTable:users"})
}

func TestNewColumn(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("name", "VARCHAR(255)")

	c.Assert(column.Name, qt.Equals, "name")
	c.Assert(column.Type, qt.Equals, "VARCHAR(255)")
	c.Assert(column.Nullable, qt.IsTrue) // Default to nullable
	c.Assert(column.Primary, qt.IsFalse)
	c.Assert(column.Unique, qt.IsFalse)
	c.Assert(column.AutoInc, qt.IsFalse)
}

func TestColumnNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.ColumnNode{Name: "id"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"Column:id"})
}

func TestColumnNode_SetPrimary(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").SetPrimary()

	c.Assert(column.Primary, qt.IsTrue)
	// Nullability is a separate statement about the column. SQLite does not
	// derive NOT NULL from PRIMARY KEY on a rowid table, so SetPrimary leaves
	// the flag where the caller put it. See stokaro/ptah#1235.
	c.Assert(column.Nullable, qt.IsTrue)
}

func TestColumnNode_SetPrimaryKeepsNotNull(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").SetNotNull().SetPrimary()

	c.Assert(column.Primary, qt.IsTrue)
	c.Assert(column.Nullable, qt.IsFalse)
}

func TestColumnNode_SetNotNull(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("name", "VARCHAR(255)").SetNotNull()

	c.Assert(column.Nullable, qt.IsFalse)
}

func TestColumnNode_SetUnique(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("email", "VARCHAR(255)").SetUnique()

	c.Assert(column.Unique, qt.IsTrue)
}

func TestColumnNode_SetAutoIncrement(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").SetAutoIncrement()

	c.Assert(column.AutoInc, qt.IsTrue)
}

func TestColumnNode_SetIdentity(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").
		SetIdentity("BY_DEFAULT", "10", "5").
		SetIdentityOptions(" START WITH 10 INCREMENT BY 5 CACHE 3 ")

	c.Assert(column.AutoInc, qt.IsTrue)
	c.Assert(column.IdentityGeneration, qt.Equals, "BY_DEFAULT")
	c.Assert(column.IdentityStart, qt.Equals, "10")
	c.Assert(column.IdentityIncrement, qt.Equals, "5")
	c.Assert(column.IdentityOptions, qt.Equals, "START WITH 10 INCREMENT BY 5 CACHE 3")
}

func TestColumnNode_SetDefault(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("status", "VARCHAR(50)").SetDefault("'active'")

	c.Assert(column.Default, qt.IsNotNil)
	c.Assert(column.Default.Value, qt.Equals, "'active'")
	c.Assert(column.Default.ValueSet, qt.IsTrue)
	c.Assert(column.Default.HasLiteral(), qt.IsTrue)
	c.Assert(column.Default.Expression, qt.Equals, "")
}

func TestColumnNode_SetDefaultEmptyLiteral(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("name", "VARCHAR(50)").SetDefault("")

	c.Assert(column.Default, qt.IsNotNil)
	c.Assert(column.Default.Value, qt.Equals, "")
	c.Assert(column.Default.ValueSet, qt.IsTrue)
	c.Assert(column.Default.HasLiteral(), qt.IsTrue)
	c.Assert(column.Default.Expression, qt.Equals, "")
}

func TestColumnNode_SetDefaultFunction(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("created_at", "TIMESTAMP").SetDefaultExpression("NOW()")

	c.Assert(column.Default, qt.IsNotNil)
	c.Assert(column.Default.Expression, qt.Equals, "NOW()")
	c.Assert(column.Default.Value, qt.Equals, "")
}

func TestColumnNode_SetCheck(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("age", "INTEGER").SetCheck("age >= 0")

	c.Assert(column.Check, qt.Equals, "age >= 0")
}

func TestColumnNode_SetComment(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").SetComment("Primary key")

	c.Assert(column.Comment, qt.Equals, "Primary key")
}

func TestColumnNode_SetForeignKey(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("user_id", "INTEGER").SetForeignKey("users", "id", "fk_user")

	c.Assert(column.ForeignKey, qt.IsNotNil)
	c.Assert(column.ForeignKey.Table, qt.Equals, "users")
	c.Assert(column.ForeignKey.Column, qt.Equals, "id")
	c.Assert(column.ForeignKey.Name, qt.Equals, "fk_user")
}

func TestColumnNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("id", "INTEGER").
		SetPrimary().
		SetAutoIncrement().
		SetComment("Auto-incrementing primary key")

	c.Assert(column.Name, qt.Equals, "id")
	c.Assert(column.Type, qt.Equals, "INTEGER")
	c.Assert(column.Primary, qt.IsTrue)
	c.Assert(column.AutoInc, qt.IsTrue)
	c.Assert(column.Nullable, qt.IsTrue) // SetPrimary() leaves nullability alone
	c.Assert(column.Comment, qt.Equals, "Auto-incrementing primary key")
}

func TestConstraintNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.ConstraintNode{Name: "pk_users"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"Constraint:pk_users"})
}

func TestNewIndex(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_users_email", "users", "email")

	c.Assert(index.Name, qt.Equals, "idx_users_email")
	c.Assert(index.Table, qt.Equals, "users")
	c.Assert(index.Columns, qt.DeepEquals, []string{"email"})
	c.Assert(index.Unique, qt.IsFalse)
}

func TestIndexNode_EffectiveParts(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_users_email", "users", "email")
	c.Assert(index.EffectiveParts(), qt.DeepEquals, []ast.IndexPart{{Name: "email"}})

	index.SetParts([]ast.IndexPart{
		{Name: "email", Desc: true},
		{Expr: "lower(name)"},
	})
	c.Assert(index.EffectiveParts(), qt.DeepEquals, []ast.IndexPart{
		{Name: "email", Desc: true},
		{Expr: "lower(name)"},
	})
}

func TestIndexNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.IndexNode{Name: "idx_users_email"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"Index:idx_users_email"})
}

func TestIndexNode_SetUnique(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_users_email", "users", "email").SetUnique()

	c.Assert(index.Unique, qt.IsTrue)
}

func TestNewDropIndex(t *testing.T) {
	c := qt.New(t)

	dropIndex := ast.NewDropIndex("idx_users_email")

	c.Assert(dropIndex.Name, qt.Equals, "idx_users_email")
	c.Assert(dropIndex.Table, qt.Equals, "")
	c.Assert(dropIndex.IfExists, qt.IsFalse)
	c.Assert(dropIndex.Comment, qt.Equals, "")
}

func TestDropIndexNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	dropIndex := ast.NewDropIndex("idx_users_email").
		SetTable("users").
		SetIfExists().
		SetComment("Remove unused index")

	c.Assert(dropIndex.Name, qt.Equals, "idx_users_email")
	c.Assert(dropIndex.Table, qt.Equals, "users")
	c.Assert(dropIndex.IfExists, qt.IsTrue)
	c.Assert(dropIndex.Comment, qt.Equals, "Remove unused index")
}

func TestDropIndexNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	dropIndex := ast.NewDropIndex("idx_users_email")

	err := dropIndex.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "DropIndex:idx_users_email")
}

func TestNewEnum(t *testing.T) {
	c := qt.New(t)

	enum := ast.NewEnum("status", "active", "inactive", "pending")

	c.Assert(enum.Name, qt.Equals, "status")
	c.Assert(enum.Values, qt.DeepEquals, []string{"active", "inactive", "pending"})
}

func TestEnumNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.EnumNode{Name: "status"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"Enum:status"})
}

func TestNewComment(t *testing.T) {
	c := qt.New(t)

	comment := ast.NewComment("This is a test comment")

	c.Assert(comment.Text, qt.Equals, "This is a test comment")
}

func TestCommentNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	node := &ast.CommentNode{Text: "This is a comment"}

	err := node.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"Comment:This is a comment"})
}

// Test complex table creation with multiple elements
func TestComplexTableCreation(t *testing.T) {
	c := qt.New(t)

	// Create a complex table with multiple columns, constraints, and options
	table := ast.NewCreateTable("users").
		AddColumn(
			ast.NewColumn("id", "INTEGER").
				SetPrimary().
				SetAutoIncrement().
				SetComment("Primary key"),
		).
		AddColumn(
			ast.NewColumn("email", "VARCHAR(255)").
				SetNotNull().
				SetUnique().
				SetComment("User email address"),
		).
		AddColumn(
			ast.NewColumn("created_at", "TIMESTAMP").
				SetNotNull().
				SetDefaultExpression("CURRENT_TIMESTAMP"),
		).
		AddColumn(
			ast.NewColumn("status", "VARCHAR(20)").
				SetNotNull().
				SetDefault("'active'").
				SetCheck("status IN ('active', 'inactive', 'pending')"),
		).
		AddConstraint(ast.NewUniqueConstraint("uk_users_email", "email")).
		SetOption("ENGINE", "InnoDB").
		SetOption("CHARSET", "utf8mb4")

	c.Assert(table.Name, qt.Equals, "users")
	c.Assert(table.Columns, qt.HasLen, 4)
	c.Assert(table.Constraints, qt.HasLen, 1)
	c.Assert(table.Options, qt.HasLen, 2)

	// Verify first column (id)
	idCol := table.Columns[0]
	c.Assert(idCol.Name, qt.Equals, "id")
	c.Assert(idCol.Primary, qt.IsTrue)
	c.Assert(idCol.AutoInc, qt.IsTrue)
	c.Assert(idCol.Nullable, qt.IsTrue) // no SetNotNull() on this column
	c.Assert(idCol.Comment, qt.Equals, "Primary key")

	// Verify second column (email)
	emailCol := table.Columns[1]
	c.Assert(emailCol.Name, qt.Equals, "email")
	c.Assert(emailCol.Unique, qt.IsTrue)
	c.Assert(emailCol.Nullable, qt.IsFalse)

	// Verify third column (created_at)
	createdCol := table.Columns[2]
	c.Assert(createdCol.Default, qt.IsNotNil)
	c.Assert(createdCol.Default.Expression, qt.Equals, "CURRENT_TIMESTAMP")

	// Verify fourth column (status)
	statusCol := table.Columns[3]
	c.Assert(statusCol.Default, qt.IsNotNil)
	c.Assert(statusCol.Default.Value, qt.Equals, "'active'")
	c.Assert(statusCol.Check, qt.Equals, "status IN ('active', 'inactive', 'pending')")

	// Verify constraint
	constraint := table.Constraints[0]
	c.Assert(constraint.Type, qt.Equals, ast.UniqueConstraint)
	c.Assert(constraint.Name, qt.Equals, "uk_users_email")

	// Verify options
	c.Assert(table.Options["ENGINE"], qt.Equals, "InnoDB")
	c.Assert(table.Options["CHARSET"], qt.Equals, "utf8mb4")
}

// Test multi-column index
func TestNewIndex_MultipleColumns(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_users_name_email", "users", "last_name", "first_name", "email")

	c.Assert(index.Name, qt.Equals, "idx_users_name_email")
	c.Assert(index.Table, qt.Equals, "users")
	c.Assert(index.Columns, qt.DeepEquals, []string{"last_name", "first_name", "email"})
}

// Test enum with single value
func TestNewEnum_SingleValue(t *testing.T) {
	c := qt.New(t)

	enum := ast.NewEnum("boolean_status", "true")

	c.Assert(enum.Name, qt.Equals, "boolean_status")
	c.Assert(enum.Values, qt.DeepEquals, []string{"true"})
}

// Test enum with no values (edge case)
func TestNewEnum_NoValues(t *testing.T) {
	c := qt.New(t)

	enum := ast.NewEnum("empty_enum")

	c.Assert(enum.Name, qt.Equals, "empty_enum")
	c.Assert(enum.Values, qt.HasLen, 0)
}

// Test index with no columns (edge case)
func TestNewIndex_NoColumns(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_empty", "users")

	c.Assert(index.Name, qt.Equals, "idx_empty")
	c.Assert(index.Table, qt.Equals, "users")
	c.Assert(index.Columns, qt.HasLen, 0)
}

// Test column with all properties set
func TestColumnNode_AllProperties(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("user_id", "INTEGER").
		SetNotNull().
		SetUnique().
		SetAutoIncrement().
		SetDefault("0").
		SetCheck("user_id > 0").
		SetComment("User identifier").
		SetForeignKey("users", "id", "fk_user_ref")

	c.Assert(column.Name, qt.Equals, "user_id")
	c.Assert(column.Type, qt.Equals, "INTEGER")
	c.Assert(column.Nullable, qt.IsFalse)
	c.Assert(column.Unique, qt.IsTrue)
	c.Assert(column.AutoInc, qt.IsTrue)
	c.Assert(column.Default, qt.IsNotNil)
	c.Assert(column.Default.Value, qt.Equals, "0")
	c.Assert(column.Check, qt.Equals, "user_id > 0")
	c.Assert(column.Comment, qt.Equals, "User identifier")
	c.Assert(column.ForeignKey, qt.IsNotNil)
	c.Assert(column.ForeignKey.Table, qt.Equals, "users")
	c.Assert(column.ForeignKey.Column, qt.Equals, "id")
	c.Assert(column.ForeignKey.Name, qt.Equals, "fk_user_ref")
}

func TestDropTableNode_Constructor(t *testing.T) {
	c := qt.New(t)

	dropTable := ast.NewDropTable("users")

	c.Assert(dropTable.Name, qt.Equals, "users")
	c.Assert(dropTable.TableNames(), qt.DeepEquals, []string{"users"})
	c.Assert(dropTable.IfExists, qt.IsFalse)
	c.Assert(dropTable.Cascade, qt.IsFalse)
	c.Assert(dropTable.Comment, qt.Equals, "")
}

func TestDropTableNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	dropTable := ast.NewDropTable("users").
		SetIfExists().
		SetCascade().
		SetComment("Dangerous operation")

	c.Assert(dropTable.Name, qt.Equals, "users")
	c.Assert(dropTable.TableNames(), qt.DeepEquals, []string{"users"})
	c.Assert(dropTable.IfExists, qt.IsTrue)
	c.Assert(dropTable.Cascade, qt.IsTrue)
	c.Assert(dropTable.Comment, qt.Equals, "Dangerous operation")
}

func TestDropTableNode_SetNames(t *testing.T) {
	c := qt.New(t)

	dropTable := ast.NewDropTable("users").SetNames([]string{"users", "archived_users"})

	c.Assert(dropTable.Name, qt.Equals, "users")
	c.Assert(dropTable.TableNames(), qt.DeepEquals, []string{"users", "archived_users"})
}

func TestDropTableNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	dropTable := ast.NewDropTable("users")

	err := dropTable.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "DropTable:users")
}

func TestDropTypeNode_Constructor(t *testing.T) {
	c := qt.New(t)

	dropType := ast.NewDropType("status_enum")

	c.Assert(dropType.Name, qt.Equals, "status_enum")
	c.Assert(dropType.IfExists, qt.IsFalse)
	c.Assert(dropType.Cascade, qt.IsFalse)
	c.Assert(dropType.Comment, qt.Equals, "")
}

func TestDropTypeNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	dropType := ast.NewDropType("status_enum").
		SetIfExists().
		SetCascade().
		SetComment("Remove unused enum")

	c.Assert(dropType.Name, qt.Equals, "status_enum")
	c.Assert(dropType.IfExists, qt.IsTrue)
	c.Assert(dropType.Cascade, qt.IsTrue)
	c.Assert(dropType.Comment, qt.Equals, "Remove unused enum")
}

func TestDropTypeNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	dropType := ast.NewDropType("status_enum")

	err := dropType.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "DropType:status_enum")
}

func TestNewCreateFunction(t *testing.T) {
	c := qt.New(t)

	function := ast.NewCreateFunction("set_tenant_context")

	c.Assert(function.Name, qt.Equals, "set_tenant_context")
	c.Assert(function.Parameters, qt.Equals, "")
	c.Assert(function.Returns, qt.Equals, "")
	c.Assert(function.Language, qt.Equals, "")
	c.Assert(function.Body, qt.Equals, "")
	c.Assert(function.Security, qt.Equals, "")
	c.Assert(function.Volatility, qt.Equals, "")
	c.Assert(function.Comment, qt.Equals, "")
}

func TestCreateFunctionNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	function := ast.NewCreateFunction("set_tenant_context").
		SetParameters("tenant_id_param TEXT").
		SetReturns("VOID").
		SetLanguage("plpgsql").
		SetSecurity("DEFINER").
		SetVolatility("STABLE").
		SetBody("BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, false); END;").
		SetComment("Sets the current tenant context for RLS")

	c.Assert(function.Name, qt.Equals, "set_tenant_context")
	c.Assert(function.Parameters, qt.Equals, "tenant_id_param TEXT")
	c.Assert(function.Returns, qt.Equals, "VOID")
	c.Assert(function.Language, qt.Equals, "plpgsql")
	c.Assert(function.Security, qt.Equals, "DEFINER")
	c.Assert(function.Volatility, qt.Equals, "STABLE")
	c.Assert(function.Body, qt.Equals, "BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, false); END;")
	c.Assert(function.Comment, qt.Equals, "Sets the current tenant context for RLS")
}

func TestCreateFunctionNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	function := ast.NewCreateFunction("test_function")

	err := function.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "CreateFunction:test_function")
}

// TestOpaqueRoutineNode_AcceptHandsTheVisitorTheRoutine pins that the routine
// reaches the visitor with the dialect and the kind that selected the opaque
// path still on it, and that the constructor trimmed the statement.
func TestOpaqueRoutineNode_AcceptHandsTheVisitorTheRoutine(t *testing.T) {
	c := qt.New(t)

	routine := ast.NewOpaqueRoutine(" CREATE PROCEDURE p() SELECT 1; ", "mysql", ast.RoutineKindProcedure)
	visitor := &MockVisitor{}

	err := routine.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(routine.SQL, qt.Equals, "CREATE PROCEDURE p() SELECT 1;")
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"OpaqueRoutine:CREATE PROCEDURE p() SELECT 1;"})
	c.Assert(routine.Dialect, qt.Equals, "mysql")
	c.Assert(routine.Kind, qt.Equals, ast.RoutineKindProcedure)
}

func TestOpaqueRoutineNode_AcceptPropagatesTheVisitorError(t *testing.T) {
	c := qt.New(t)

	routine := ast.NewOpaqueRoutine("CREATE PROCEDURE p() SELECT 1;", "mysql", ast.RoutineKindProcedure)
	visitor := &MockVisitor{ReturnError: true}

	err := routine.Accept(visitor)

	c.Assert(err, qt.ErrorMatches, "mock error")
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"OpaqueRoutine:CREATE PROCEDURE p() SELECT 1;"})
}

func TestNewCreatePolicy(t *testing.T) {
	c := qt.New(t)

	policy := ast.NewCreatePolicy("user_tenant_isolation", "users")

	c.Assert(policy.Name, qt.Equals, "user_tenant_isolation")
	c.Assert(policy.Table, qt.Equals, "users")
	c.Assert(policy.PolicyFor, qt.Equals, "")
	c.Assert(policy.ToRoles, qt.Equals, "")
	c.Assert(policy.UsingExpression, qt.Equals, "")
	c.Assert(policy.WithCheckExpression, qt.Equals, "")
	c.Assert(policy.Comment, qt.Equals, "")
}

func TestCreatePolicyNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	policy := ast.NewCreatePolicy("user_tenant_isolation", "users").
		SetPolicyFor("ALL").
		SetToRoles("inventario_app").
		SetUsingExpression("tenant_id = get_current_tenant_id()").
		SetWithCheckExpression("tenant_id = get_current_tenant_id()").
		SetComment("Ensures users can only access their tenant's data")

	c.Assert(policy.Name, qt.Equals, "user_tenant_isolation")
	c.Assert(policy.Table, qt.Equals, "users")
	c.Assert(policy.PolicyFor, qt.Equals, "ALL")
	c.Assert(policy.ToRoles, qt.Equals, "inventario_app")
	c.Assert(policy.UsingExpression, qt.Equals, "tenant_id = get_current_tenant_id()")
	c.Assert(policy.WithCheckExpression, qt.Equals, "tenant_id = get_current_tenant_id()")
	c.Assert(policy.Comment, qt.Equals, "Ensures users can only access their tenant's data")
}

func TestCreatePolicyNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	policy := ast.NewCreatePolicy("test_policy", "test_table")

	err := policy.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "CreatePolicy:test_policy")
}

func TestNewAlterTableEnableRLS(t *testing.T) {
	c := qt.New(t)

	enableRLS := ast.NewAlterTableEnableRLS("users")

	c.Assert(enableRLS.Table, qt.Equals, "users")
	c.Assert(enableRLS.Comment, qt.Equals, "")
}

func TestAlterTableEnableRLSNode_FluentAPI(t *testing.T) {
	c := qt.New(t)

	enableRLS := ast.NewAlterTableEnableRLS("users").
		SetComment("Enable RLS for tenant isolation")

	c.Assert(enableRLS.Table, qt.Equals, "users")
	c.Assert(enableRLS.Comment, qt.Equals, "Enable RLS for tenant isolation")
}

func TestAlterTableEnableRLSNode_Accept(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	enableRLS := ast.NewAlterTableEnableRLS("test_table")

	err := enableRLS.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 1)
	c.Assert(visitor.VisitedNodes[0], qt.Equals, "AlterTableEnableRLS:test_table")
}

func TestNewSchemaAndDatabaseNames(t *testing.T) {
	c := qt.New(t)
	c.Assert(ast.NewCreateSchema("reporting").Name, qt.Equals, "reporting")
	c.Assert(ast.NewCreateDatabase("warehouse").Name, qt.Equals, "warehouse")
}
func TestCreateFunctionSettingsAreIndependent(t *testing.T) {
	c := qt.New(t)
	base := append(make([]string, 0, 4), "work_mem='8MB'")
	first := ast.NewCreateFunction("first").SetSettings(base).AddSetting("search_path=pg_catalog")
	second := ast.NewCreateFunction("second").SetSettings(base).AddSetting("lock_timeout='1s'")
	base[0] = "changed"
	c.Assert(first.Settings, qt.DeepEquals, []string{"work_mem='8MB'", "search_path=pg_catalog"})
	c.Assert(second.Settings, qt.DeepEquals, []string{"work_mem='8MB'", "lock_timeout='1s'"})
}

func TestNodeBuildersCopyInputSlices(t *testing.T) {
	input := []string{"one"}
	grant := ast.NewGrantPrivilege("r", "TABLE", "t", input).SetColumns(input)
	deny := ast.NewDenyPrivilege("r", "TABLE", "t", input).SetColumns(input)
	revoke := ast.NewRevokePrivilege("r", "TABLE", "t", input).SetColumns(input)
	view := ast.NewAlterViewOptions("v", false).SetOptions(input).ResetOptions(input)
	rows := []struct {
		name string
		got  []string
	}{
		{"GRANT", grant.Privileges}, {"REVOKE", revoke.Privileges}, {"DENY", deny.Privileges},
		{"GRANT columns", grant.Columns}, {"REVOKE columns", revoke.Columns}, {"DENY columns", deny.Columns},
		{"view options", view.Set}, {"reset options", view.Reset},
		{"enum", ast.NewEnum("letters", input...).Values}, {"enum definition", ast.NewEnumTypeDef(input...).Values},
		{"index", ast.NewIndex("i", "t", input...).Columns},
		{"primary key", ast.NewPrimaryKeyConstraint(input...).Columns}, {"unique", ast.NewUniqueConstraint("u", input...).Columns}, {"foreign key", ast.NewForeignKeyConstraint("f", input, nil).Columns},
	}
	input[0] = "changed"
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(row.got, qt.DeepEquals, []string{"one"})
		})
	}
}
