package protocol

import "core:strings"
import "core:time"

// Compression identifies the codec used to compress a record set. The numeric
// values mirror the Kafka wire-level attribute bits: 0 = no compression,
// 1 = gzip, 2 = snappy, 3 = lz4, 4 = zstd.
Compression :: enum i16 {
	None   = 0,
	Gzip   = 1,
	Snappy = 2,
	Lz4    = 3,
	Zstd   = 4,
}

// compression_name returns the lowercase Kafka name of a compression codec.
compression_name :: proc(c: Compression) -> string {
	switch c {
	case .None:   return "uncompressed"
	case .Gzip:   return "gzip"
	case .Snappy: return "snappy"
	case .Lz4:    return "lz4"
	case .Zstd:   return "zstd"
	}
	return "unknown"
}

// Attributes is a bitset representing special attributes set on a Kafka
// record batch. The low three bits encode the Compression codec; the upper
// bits encode flags such as Transactional and Control.
Attributes :: distinct i16

// ATTRIBUTES_COMPRESSION_MASK isolates the three compression bits in a
// batch's Attributes field.
ATTRIBUTES_COMPRESSION_MASK :: Attributes(0b0000_0111)

// ATTRIBUTES_TRANSACTIONAL is the bit set on a batch published as part of
// a transaction.
ATTRIBUTES_TRANSACTIONAL :: Attributes(1 << 4)

// ATTRIBUTES_CONTROL is the bit set on a transaction commit-or-abort
// marker batch. Control batches should be filtered out of normal
// consumer output.
ATTRIBUTES_CONTROL :: Attributes(1 << 5)

// attributes_compression returns the Compression codec encoded in a.
attributes_compression :: proc(a: Attributes) -> Compression {
	return Compression(a & ATTRIBUTES_COMPRESSION_MASK)
}

// attributes_transactional reports whether the Transactional flag is set.
attributes_transactional :: proc(a: Attributes) -> bool {
	return (a & ATTRIBUTES_TRANSACTIONAL) != 0
}

// attributes_control reports whether the Control flag is set. Control batches
// are used by the broker for transaction commit/abort markers and should be
// filtered out of normal consumer output.
attributes_control :: proc(a: Attributes) -> bool {
	return (a & ATTRIBUTES_CONTROL) != 0
}

// attributes_string returns a human readable description of a, joining the
// codec name with "+transactional" and "+control" suffixes when those flags
// are set. The returned string is allocated using the provided allocator.
attributes_string :: proc(a: Attributes, allocator := context.allocator) -> string {
	sb := strings.builder_make(allocator)
	strings.write_string(&sb, compression_name(attributes_compression(a)))
	if attributes_transactional(a) {
		strings.write_string(&sb, "+transactional")
	}
	if attributes_control(a) {
		strings.write_string(&sb, "+control")
	}
	return strings.to_string(sb)
}

// Header represents a single entry in a list of record headers. Headers are
// arbitrary user-defined key/value metadata attached to a Kafka record.
Header :: struct {
	key:   string,
	value: []u8,
}

// Record is a single Kafka record (key/value/headers/timestamp), as carried
// inside a v2 RecordBatch. The Offset field is populated on read and ignored
// on write; the broker assigns offsets as records are appended to the log.
//
// The Key and Value byte slices are borrowed from whatever buffer the record
// was decoded from, unless the decoder cloned them explicitly. Callers that
// need to retain a Record beyond the lifetime of its source buffer should
// clone Key, Value, and each Header value.
Record :: struct {
	offset:  i64,
	time:    time.Time,
	key:     []u8,
	value:   []u8,
	headers: []Header,
}
