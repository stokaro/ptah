package profiling

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
)

// FingerprintTable reads a table named by a dialect-quoted identifier. Length-prefixed values distinguish
// NULL, empty strings, and different column boundaries. A sum of row digests
// lets the same multiset of rows compare equal in any physical order.
func FingerprintTable(ctx context.Context, session *ObserverSession, table string) (TableData, error) {
	rows, err := session.QueryContext(ctx, "SELECT * FROM "+table)
	if err != nil {
		return TableData{}, fmt.Errorf("fingerprint %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return TableData{}, err
	}
	values := make([]sql.Null[[]byte], len(columns))
	targets := make([]any, len(columns))
	for i := range values {
		targets[i] = &values[i]
	}
	var encoded bytes.Buffer
	var count int64
	var sum [sha256.Size]byte
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return TableData{}, fmt.Errorf("fingerprint %s: %w", table, err)
		}
		encoded.Reset()
		for _, value := range values {
			length := uint64(len(value.V))
			if !value.Valid {
				length = math.MaxUint64
			}
			_ = binary.Write(&encoded, binary.LittleEndian, length)
			encoded.Write(value.V)
		}
		digest := sha256.Sum256(encoded.Bytes())
		var carry uint16
		for i := range sum {
			carry += uint16(sum[i]) + uint16(digest[i])
			sum[i] = byte(carry & 0xff)
			carry >>= 8
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return TableData{}, fmt.Errorf("fingerprint %s: %w", table, err)
	}
	return TableData{Table: table, Rows: count, Fingerprint: hex.EncodeToString(sum[:])}, nil
}
