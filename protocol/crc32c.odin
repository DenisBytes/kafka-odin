package protocol

import "core:sync"

// CRC32C computes the CRC-32C (Castagnoli) checksum of a byte slice. The
// Castagnoli polynomial is mandated by Kafka's v2 RecordBatch wire format,
// where the broker verifies the CRC of every batch it receives.
//
// The polynomial in reflected form is 0x82f63b78. Odin's core:hash/crc32
// package implements the IEEE polynomial (0xedb88320) used in zlib, gzip
// and the legacy v0/v1 Kafka message-set format, so it is not suitable for
// v2 record batches.
//
// crc32c is computed in the same direction as the upstream Go
// hash/crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)): the seed
// (initial state) is the bitwise inverse of zero, every byte advances the
// state through the precomputed table, and the final result is the
// bitwise inverse of the running state.
crc32c :: proc(data: []u8, seed: u32 = 0) -> u32 {
	ensure_crc32c_table()
	crc := ~seed
	for b in data {
		crc = (crc >> 8) ~ crc32c_table[u8(crc) ~ b]
	}
	return ~crc
}

@(private)
crc32c_table: [256]u32

@(private)
crc32c_table_once: sync.Once

@(private)
ensure_crc32c_table :: proc() {
	sync.once_do(&crc32c_table_once, init_crc32c_table)
}

@(private)
init_crc32c_table :: proc() {
	CASTAGNOLI :: u32(0x82f63b78)
	for i in 0 ..< 256 {
		c := u32(i)
		for _ in 0 ..< 8 {
			if c & 1 != 0 {
				c = (c >> 1) ~ CASTAGNOLI
			} else {
				c = c >> 1
			}
		}
		crc32c_table[i] = c
	}
}
