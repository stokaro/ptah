package migrator

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/internal/txcontrol"
)

// WithTransactionSQL runs SQL on the transaction connection at its boundaries.
// Files that execute without a transaction have no hooks.
func (m *Migrator) WithTransactionSQL(afterBegin, beforeCommit []string) *Migrator {
	tmp := *m
	tmp.afterBegin = slices.Clone(afterBegin)
	tmp.beforeCommit = slices.Clone(beforeCommit)
	return &tmp
}

// WithPlannedSQLCheck evaluates the selected files and statements under the
// migration lock, before any file runs. A preview uses the same plan.
func (m *Migrator) WithPlannedSQLCheck(check func(files, statements []string) error) *Migrator {
	tmp := *m
	tmp.checkSQL = check
	return &tmp
}

func (m *Migrator) checkPlannedSQL(migrations []*Migration, state *repeatableState, work []RepeatableWork) error {
	if m.checkSQL == nil {
		return nil
	}
	files := make([]string, 0, len(migrations)+len(work))
	statements := make([]string, 0)
	add := func(path, sql string) {
		files = append(files, path)
		for _, statement := range splitSQLStatementsForConnection(m.conn, sql) {
			if strings.TrimSpace(statement) != "" {
				statements = append(statements, statement)
			}
		}
	}
	for _, file := range migrations {
		if file.nativeUp != "" {
			return m.checkSQL(nil, nil)
		}
		add(file.upSourcePath, file.UpSQL)
	}
	for _, pending := range work {
		file := state.repeatable(pending.Identity)
		if file == nil {
			return fmt.Errorf("cannot evaluate plan for repeatable %q", pending.Path)
		}
		add(file.path, file.migration.UpSQL)
	}
	return m.checkSQL(files, statements)
}

func (m *Migrator) runTransactionSQL(ctx context.Context, conn *dbschema.DatabaseConnection, phase string, commands []string) error {
	for i, command := range commands {
		statements := splitSQLStatementsForConnection(conn, command)
		if len(statements) != 1 || strings.TrimSpace(statements[0]) == "" {
			return fmt.Errorf("transaction %s hook %d requires one SQL statement", phase, i+1)
		}
		sql := statements[0]
		if txcontrol.Controls(sql, m.connectionDialect()) || txcontrol.UnreadDynamicSQL(sql, m.connectionDialect()) != "" {
			return fmt.Errorf("transaction %s hook %d may control transaction state", phase, i+1)
		}
		if _, err := conn.ExecContext(ctx, sql); err != nil {
			return fmt.Errorf("transaction %s hook %d: %w", phase, i+1, err)
		}
	}
	return nil
}
