// Package sqlrunner defines the SQL operations shared by pooled and pinned
// database sessions.
package sqlrunner

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
)

// Runner is the database/sql surface used by schema readers and writers.
// *sql.DB, Conn and Tx satisfy it.
type Runner interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
	Exec(string, ...any) (sql.Result, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	Query(string, ...any) (*sql.Rows, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Connector acquires a dedicated physical database session.
type Connector interface {
	Conn(context.Context) (*sql.Conn, error)
}

// Conn adapts *sql.Conn to Runner. Context-free calls use the context that was
// active when the session was pinned.
//
// While a transaction that BeginTx started is open, every statement goes through
// it. The physical session is the same either way, and only the transaction can
// lose it safely: a statement sent through the *sql.Conn that finds its session
// lost closes the *sql.Conn, the close waits for the transaction to end, and the
// caller that would end it is the one that waits.
type Conn struct {
	ctx  context.Context
	conn *sql.Conn
	// tx is the transaction BeginTx started last, open or not.
	tx atomic.Pointer[sql.Tx]
}

// NewConn binds conn to ctx without taking ownership of conn.
func NewConn(ctx context.Context, conn *sql.Conn) *Conn {
	return &Conn{ctx: ctx, conn: conn}
}

// BeginTx starts a transaction on the pinned session.
func (c *Conn) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	tx, err := c.conn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.tx.Store(tx)
	return tx, nil
}

// Raw gives use the driver's connection of the pinned session, as
// [sql.Conn.Raw] does.
func (c *Conn) Raw(use func(driverConn any) error) error {
	return c.conn.Raw(use)
}

// Exec executes a statement on the pinned session.
func (c *Conn) Exec(query string, args ...any) (sql.Result, error) {
	return c.ExecContext(c.ctx, query, args...)
}

// ExecContext executes a statement on the pinned session.
func (c *Conn) ExecContext(
	ctx context.Context,
	query string,
	args ...any,
) (sql.Result, error) {
	if tx := c.tx.Load(); tx != nil {
		result, err := tx.ExecContext(ctx, query, args...)
		if !errors.Is(err, sql.ErrTxDone) {
			return result, err
		}
	}
	return c.conn.ExecContext(ctx, query, args...)
}

// Query executes a query on the pinned session.
func (c *Conn) Query(query string, args ...any) (*sql.Rows, error) {
	return c.QueryContext(c.ctx, query, args...)
}

// QueryContext executes a query on the pinned session.
func (c *Conn) QueryContext(
	ctx context.Context,
	query string,
	args ...any,
) (*sql.Rows, error) {
	if tx := c.tx.Load(); tx != nil {
		rows, err := tx.QueryContext(ctx, query, args...)
		if !errors.Is(err, sql.ErrTxDone) {
			return rows, err
		}
	}
	return c.conn.QueryContext(ctx, query, args...)
}

// QueryRow executes a single-row query on the pinned session.
func (c *Conn) QueryRow(query string, args ...any) *sql.Row {
	return c.QueryRowContext(c.ctx, query, args...)
}

// QueryRowContext executes a single-row query on the pinned session.
func (c *Conn) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if tx := c.tx.Load(); tx != nil {
		row := tx.QueryRowContext(ctx, query, args...)
		if !errors.Is(row.Err(), sql.ErrTxDone) {
			return row
		}
	}
	return c.conn.QueryRowContext(ctx, query, args...)
}

// Tx adapts *sql.Tx to Runner, for a reader that runs inside a transaction its
// caller owns.
type Tx struct {
	*sql.Tx
}

// NewTx is the runner over tx, which its caller commits or rolls back.
func NewTx(tx *sql.Tx) Tx {
	return Tx{Tx: tx}
}

// BeginTx refuses: the transaction holds the session, and database/sql nests
// none.
func (Tx) BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error) {
	return nil, errors.New("nested transaction is unavailable for a transaction-scoped schema reader")
}
