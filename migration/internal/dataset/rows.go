package dataset

import (
	"database/sql"
	"encoding/binary"
	"strings"
)

// row is one row's values packed into a single string: for each value, a
// uvarint that is zero for NULL and the length plus one otherwise, followed by
// the value's bytes. Held as a slice of values, a row of narrow fields costs a
// 24-byte header per field, many times the bytes the file spent on it; packed,
// it costs its bytes, about one byte per short field and one string header.
// A value unpacked from a row shares the row's memory.
type row string

// packRow packs values into a row.
func packRow(values []sql.NullString) row {
	size := 0
	for _, value := range values {
		size += packedSize(value)
	}
	var b strings.Builder
	b.Grow(size)
	for _, value := range values {
		appendValue(&b, value)
	}
	return row(b.String())
}

// packFields packs the fields of a CSV record, reading a field equal to null
// as NULL.
func packFields(fields []string, null string) row {
	size := 0
	for _, field := range fields {
		size += packedSize(sql.NullString{String: field, Valid: field != null})
	}
	var b strings.Builder
	b.Grow(size)
	for _, field := range fields {
		appendValue(&b, sql.NullString{String: field, Valid: field != null})
	}
	return row(b.String())
}

// packedSize is the exact size of a packed value. The builder keeps the
// capacity it grew to, so a row sized for the longest prefix would hold
// several times the bytes it needs.
func packedSize(value sql.NullString) int {
	if !value.Valid {
		return 1
	}
	size := 1
	for n := uint64(len(value.String)) + 1; n >= 0x80; n >>= 7 {
		size++
	}
	return size + len(value.String)
}

func appendValue(b *strings.Builder, value sql.NullString) {
	if !value.Valid {
		b.WriteByte(0)
		return
	}
	var prefix [binary.MaxVarintLen64]byte
	b.Write(prefix[:binary.PutUvarint(prefix[:], uint64(len(value.String))+1)])
	b.WriteString(value.String)
}

// values unpacks every value of the row.
func (r row) values() []sql.NullString {
	var values []sql.NullString
	for rest := string(r); rest != ""; {
		var value sql.NullString
		value, rest = nextValue(rest)
		values = append(values, value)
	}
	return values
}

// value unpacks the value at index.
func (r row) value(index int) sql.NullString {
	rest := string(r)
	for range index {
		_, rest = nextValue(rest)
	}
	value, _ := nextValue(rest)
	return value
}

// nextValue reads the first value of a packed row and returns the rest.
func nextValue(packed string) (sql.NullString, string) {
	if packed == "" {
		return sql.NullString{}, ""
	}
	size, width := binary.Uvarint([]byte(packed[:min(len(packed), binary.MaxVarintLen64)]))
	packed = packed[width:]
	if size == 0 {
		return sql.NullString{}, packed
	}
	length := size - 1
	return sql.NullString{String: packed[:length], Valid: true}, packed[length:]
}
