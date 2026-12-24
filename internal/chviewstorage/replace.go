package chviewstorage

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

// ReplaceTablePrefix begins the name of every table [ReplacePrefix] describes.
const ReplaceTablePrefix = "_tmp_replace_"

// ReplacePrefix returns the start of the name of the table the server writes
// while CREATE OR REPLACE replaces table in database, up to the random part.
//
// A refresh of a materialized view replaces ".tmp.inner_id.<the view's UUID>"
// this way, so for as long as the refresh creates that table, system.tables
// lists another one beside it. Measured on 24.10, 26.3 and 26.12, its name is
// `_tmp_replace_<hash>_<random>`: the hash is 16 hex digits of sipHash64 over
// the database's name followed by the table's, and the random part is 4 hex
// digits on 24.10 and 16 on the others.
func ReplacePrefix(database, table string) string {
	return fmt.Sprintf(ReplaceTablePrefix+"%016x_", sipHash64([]byte(database+table)))
}

// sipHash64 is ClickHouse's function of the same name over one string:
// SipHash-2-4 with a key of zeros.
func sipHash64(data []byte) uint64 {
	v0, v1, v2, v3 := uint64(0x736f6d6570736575), uint64(0x646f72616e646f6d), uint64(0x6c7967656e657261), uint64(0x7465646279746573)
	round := func() {
		v0 += v1
		v1 = bits.RotateLeft64(v1, 13) ^ v0
		v0 = bits.RotateLeft64(v0, 32)
		v2 += v3
		v3 = bits.RotateLeft64(v3, 16) ^ v2
		v0 += v3
		v3 = bits.RotateLeft64(v3, 21) ^ v0
		v2 += v1
		v1 = bits.RotateLeft64(v1, 17) ^ v2
		v2 = bits.RotateLeft64(v2, 32)
	}
	compress := func(block uint64) {
		v3 ^= block
		round()
		round()
		v0 ^= block
	}
	// The last block holds the bytes that fill no block of eight, and the
	// length of the data in its highest byte.
	var last [8]byte
	whole := len(data) - len(data)%8
	for start := 0; start < whole; start += 8 {
		compress(binary.LittleEndian.Uint64(data[start:]))
	}
	copy(last[:], data[whole:])
	last[7] = byte(len(data) % 256)
	compress(binary.LittleEndian.Uint64(last[:]))
	v2 ^= 0xff
	for range 4 {
		round()
	}
	return v0 ^ v1 ^ v2 ^ v3
}
