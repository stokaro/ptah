package oracle

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"

	"ptah.run/internal/builtindialects"
	"ptah.run/internal/dbreset"
)

type leaseKey struct{}
type accountLease struct{ identity, marker string }

// AcquireDevAccount reserves the otherwise empty account by creating the
// lock table exclusively. A normal migration lock can use the name column.
// An extra random column distinguishes this run from every other owner,
// even when a session ends between DDL statements.
func (w *Writer) AcquireDevAccount(ctx context.Context, identity string) (func(context.Context) context.Context, func(context.Context) error, error) {
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, nil, fmt.Errorf("dev account marker: %w", err)
	}
	lease := accountLease{identity: identity, marker: "DEV_" + strings.ToUpper(hex.EncodeToString(nonce[:]))}
	if _, err := w.db.ExecContext(ctx, "CREATE TABLE ptah_locks (name VARCHAR2(1000) PRIMARY KEY, "+lease.marker+" NUMBER)"); err != nil {
		return nil, nil, fmt.Errorf("reserve an empty Oracle dev account using PTAH_LOCKS: %w", err)
	}
	scope := func(ctx context.Context) context.Context { return context.WithValue(ctx, leaseKey{}, lease) }
	var once sync.Once
	var releaseErr error
	release := func(ctx context.Context) error {
		once.Do(func() {
			releaseErr = lease.check(ctx, w)
			if releaseErr == nil {
				_, releaseErr = w.db.ExecContext(ctx, "DROP TABLE ptah_locks PURGE")
			}
		})
		return releaseErr
	}
	return scope, release, nil
}

// check must run before reading the reset list and before removing the
// marker. A changed schema or a replaced lock must leave the account intact.
func (l accountLease) check(ctx context.Context, w *Writer) error {
	var identity string
	if err := w.db.QueryRowContext(ctx, builtindialects.OracleAccountIdentity).Scan(&identity); err != nil {
		return fmt.Errorf("check Oracle dev account: %w", err)
	}
	var columns int
	if err := w.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_tab_columns WHERE table_name = 'PTAH_LOCKS' AND column_name = :1`, l.marker).Scan(&columns); err != nil {
		return fmt.Errorf("check Oracle dev lock: %w", err)
	}
	if identity != l.identity || columns != 1 {
		return fmt.Errorf("Oracle dev account or its lock changed, leaving objects in place")
	}
	return nil
}

// DevObjects lists every user-owned object, including objects a general
// schema reset preserves. A claimed account keeps its own lock table.
func (w *Writer) DevObjects(ctx context.Context) ([]dbreset.Object, error) {
	lease, claimed := ctx.Value(leaseKey{}).(accountLease)
	if claimed {
		if err := lease.check(ctx, w); err != nil {
			return nil, err
		}
	}
	rows, err := w.db.QueryContext(ctx, `SELECT USER, LOWER(object_type), object_name FROM user_objects
 WHERE object_name NOT LIKE 'BIN$%' AND generated = 'N'
 ORDER BY CASE object_type WHEN 'MATERIALIZED VIEW' THEN 0 WHEN 'TABLE' THEN 1 WHEN 'PACKAGE' THEN 2 ELSE 3 END, object_name`)
	if err != nil {
		return nil, fmt.Errorf("list Oracle dev objects: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var object dbreset.Object
		if err := rows.Scan(&object.Schema, &object.Kind, &object.Name); err != nil {
			return nil, err
		}
		if claimed && object.Kind == "table" && object.Name == "PTAH_LOCKS" {
			continue
		}
		return []dbreset.Object{object}, nil
	}
	return nil, rows.Err()
}
