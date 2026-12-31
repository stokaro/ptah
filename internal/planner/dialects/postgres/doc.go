// Package postgres plans migrations for PostgreSQL and the engines that share
// its planning algorithm, such as CockroachDB and YugabyteDB.
//
// A [Planner] turns the difference between two schemas into core/ast nodes. The
// renderer writes the SQL. The planner does not ask whether the target can host
// an object kind, because the renderer answers that for a plan and for an
// offline render alike.
//
// The order of a plan is the order of the numbered steps in generateMigrationAST.
// Each step says which dependency puts it there. Feature owners add their
// operations to windows between the steps.
//
// A plan holds the destructive statements too: DROP TABLE, DROP TYPE and the
// others are ordinary statements. PostgreSQL cannot remove a value from an enum
// in place, so the plan creates the type again and converts the columns that use
// it. Rating the risk of a statement and refusing it is the work of the packages
// that run the plan.
//
// The capability set decides what the target accepts, and the statement style
// decides whether a plan carries existence guards and comments.
package postgres
