package protocol

import "core:strings"
import "core:time"

// V2_MAGIC is the magic byte that identifies the v2 RecordBatch wire format.
V2_MAGIC :: i8(2)

// V2_HEADER_SIZE is the number of bytes preceding the records array in the
// v2 RecordBatch wire format.
V2_HEADER_SIZE :: 61

// V2_CRC_OFFSET is the offset within a v2 RecordBatch of the CRC field.
V2_CRC_OFFSET :: 17

// V2_CRC_BODY_OFFSET is the offset within a v2 RecordBatch of the first byte
// covered by the CRC. Everything from this offset to the end of the batch
// is included in the checksum.
V2_CRC_BODY_OFFSET :: 21

// Record_Batch represents a single v2 record batch as it appears on the
// Kafka wire. last_offset_delta, first_timestamp and max_timestamp are
// derived from the records on encode; callers normally leave them at
// zero.
//
// partition_leader_epoch, producer_id, producer_epoch and base_sequence
// are encoded straight from the struct. Kafka's "unset" sentinel for all
// four is -1; callers that are not running a transactional producer
// should set them explicitly (the Odin zero value 0 would otherwise be
// emitted on the wire, which is a legal but unusual choice that disables
// idempotence).
//
// Each Record's offset is informational on encode: the broker assigns
// the final offset on append. encode_record_batch_v2 derives the wire
// offsetDelta from each record's index in the slice, mirroring upstream.
Record_Batch :: struct {
	base_offset:            i64,
	partition_leader_epoch: i32,
	attributes:             Attributes,
	last_offset_delta:      i32,
	first_timestamp:        i64,
	max_timestamp:          i64,
	producer_id:            i64,
	producer_epoch:         i16,
	base_sequence:          i32,
	records:                []Record,
}

// record_batch_destroy releases every string and slice owned by a
// Record_Batch previously populated by decode_record_batch_v2. It is safe
// to call on a partially-populated batch: empty strings and nil slices
// are skipped, so an undelivered batch from a mid-decode error is cleaned
// correctly.
record_batch_destroy :: proc(b: ^Record_Batch, allocator := context.allocator) {
	for &rec in b.records {
		delete(rec.key, allocator)
		delete(rec.value, allocator)
		for &h in rec.headers {
			if len(h.key) > 0 do delete(h.key, allocator)
			delete(h.value, allocator)
		}
		delete(rec.headers, allocator)
	}
	delete(b.records, allocator)
	b.records = nil
}

// encode_record_batch_v2 writes a v2 record batch to w. Per-record offset
// and timestamp deltas are derived from each Record's offset and time
// fields; the first record's time (or the current time when zero) supplies
// the batch first_timestamp.
encode_record_batch_v2 :: proc(w: ^Wire_Writer, batch: ^Record_Batch) -> Wire_Error {
	if len(batch.records) == 0 {
		return .Invalid_Length
	}

	start := wire_writer_len(w)

	first_ts := batch.first_timestamp
	if first_ts == 0 {
		first_ts = time_to_kafka(batch.records[0].time)
	}
	if first_ts == 0 {
		first_ts = time_to_kafka(time.now())
	}

	last_offset_delta := i32(len(batch.records) - 1)
	max_ts := first_ts

	write_i64(w, batch.base_offset)
	write_i32(w, 0)                                // batch_length placeholder
	write_i32(w, batch.partition_leader_epoch)
	write_i8(w, V2_MAGIC)
	write_i32(w, 0)                                // crc placeholder
	write_i16(w, i16(batch.attributes))
	write_i32(w, last_offset_delta)
	write_i64(w, first_ts)
	write_i64(w, 0)                                // max_timestamp placeholder
	write_i64(w, batch.producer_id)
	write_i16(w, batch.producer_epoch)
	write_i32(w, batch.base_sequence)
	write_i32(w, i32(len(batch.records)))

	for &rec, i in batch.records {
		ts := time_to_kafka(rec.time)
		if ts == 0 {
			ts = first_ts
		}
		if ts > max_ts {
			max_ts = ts
		}

		timestamp_delta := ts - first_ts
		offset_delta := i64(i)

		body_size := 1
		body_size += varint_size(timestamp_delta)
		body_size += varint_size(offset_delta)
		body_size += var_null_bytes_size(rec.key)
		body_size += var_null_bytes_size(rec.value)
		body_size += varint_size(i64(len(rec.headers)))
		for &h in rec.headers {
			body_size += varint_size(i64(len(h.key))) + len(h.key)
			body_size += var_null_bytes_size(h.value)
		}

		write_varint(w, i64(body_size))
		write_i8(w, 0)
		write_varint(w, timestamp_delta)
		write_varint(w, offset_delta)
		write_var_null_bytes(w, rec.key)
		write_var_null_bytes(w, rec.value)
		write_varint(w, i64(len(rec.headers)))
		for &h in rec.headers {
			write_varint(w, i64(len(h.key)))
			append(&w.buf, ..transmute([]u8)h.key)
			write_var_null_bytes(w, h.value)
		}
	}

	total_size := wire_writer_len(w) - start
	batch_length := total_size - 12
	write_i32_at(w, start + 8,  i32(batch_length))
	write_i64_at(w, start + 35, max_ts)

	crc := crc32c(w.buf[start + V2_CRC_BODY_OFFSET:start + total_size])
	write_i32_at(w, start + V2_CRC_OFFSET, i32(crc))

	return .None
}

// decode_record_batch_v2 reads a v2 record batch from r. The returned batch
// owns its records slice and the strings and slices each record references;
// call record_batch_destroy to release them. The CRC field is verified
// before any records are returned; a mismatch is reported as .Crc_Mismatch.
// On any non-.None error the partial allocations are released and the
// returned batch is reset to its zero value so the caller never inherits
// an undelivered batch.
decode_record_batch_v2 :: proc(r: ^Wire_Reader, allocator := context.allocator) -> (batch: Record_Batch, err: Wire_Error) {
	batch, err = decode_record_batch_v2_internal(r, allocator)
	if err != .None {
		record_batch_destroy(&batch, allocator)
		batch = {}
	}
	return
}

@(private)
decode_record_batch_v2_internal :: proc(r: ^Wire_Reader, allocator := context.allocator) -> (batch: Record_Batch, err: Wire_Error) {
	start := r.offset

	batch.base_offset = read_i64(r) or_return
	batch_length := read_i32(r) or_return
	batch.partition_leader_epoch = read_i32(r) or_return

	magic := read_i8(r) or_return
	if magic != V2_MAGIC {
		err = .Unsupported_Version
		return
	}
	expected_crc := u32(read_i32(r) or_return)

	body_start := start + V2_CRC_BODY_OFFSET
	body_end := start + 12 + int(batch_length)
	// batch_length covers everything from partition_leader_epoch onward
	// (V2_CRC_BODY_OFFSET - 12 = 9 bytes of pre-CRC header plus the CRC's
	// own 4 bytes), so any batch_length below 9 is malformed and would
	// produce a backwards CRC slice. Reject malformed input with
	// .Invalid_Length rather than panicking on the slice.
	if batch_length < 9 || body_end > len(r.buf) {
		err = batch_length < 9 ? .Invalid_Length : .Buffer_Too_Small
		return
	}
	if crc32c(r.buf[body_start:body_end]) != expected_crc {
		err = .Crc_Mismatch
		return
	}

	batch.attributes        = Attributes(read_i16(r) or_return)
	batch.last_offset_delta = read_i32(r) or_return
	batch.first_timestamp   = read_i64(r) or_return
	batch.max_timestamp     = read_i64(r) or_return
	batch.producer_id       = read_i64(r) or_return
	batch.producer_epoch    = read_i16(r) or_return
	batch.base_sequence     = read_i32(r) or_return
	num_records            := read_i32(r) or_return

	if num_records <= 0 {
		return
	}

	batch.records = make([]Record, int(num_records), allocator)
	for i in 0 ..< int(num_records) {
		_ = read_varint(r) or_return                  // record length (unused)
		_ = read_i8(r) or_return                      // attributes (reserved)
		timestamp_delta := read_varint(r) or_return
		offset_delta := read_varint(r) or_return

		batch.records[i].offset = batch.base_offset + offset_delta
		batch.records[i].time   = kafka_to_time(batch.first_timestamp + timestamp_delta)

		key_len := read_varint(r) or_return
		if key_len >= 0 {
			borrowed := read_n(r, int(key_len)) or_return
			batch.records[i].key = make([]u8, len(borrowed), allocator)
			copy(batch.records[i].key, borrowed)
		}

		value_len := read_varint(r) or_return
		if value_len >= 0 {
			borrowed := read_n(r, int(value_len)) or_return
			batch.records[i].value = make([]u8, len(borrowed), allocator)
			copy(batch.records[i].value, borrowed)
		}

		num_headers := read_varint(r) or_return
		if num_headers > 0 {
			batch.records[i].headers = make([]Header, int(num_headers), allocator)
			for j in 0 ..< int(num_headers) {
				hkey_len := read_varint(r) or_return
				if hkey_len > 0 {
					kb := read_n(r, int(hkey_len)) or_return
					batch.records[i].headers[j].key = strings.clone(string(kb), allocator)
				}
				hvalue_len := read_varint(r) or_return
				if hvalue_len >= 0 {
					vb := read_n(r, int(hvalue_len)) or_return
					batch.records[i].headers[j].value = make([]u8, len(vb), allocator)
					copy(batch.records[i].headers[j].value, vb)
				}
			}
		}
	}
	return
}

// var_null_bytes_size returns the byte length of the varint-prefixed
// representation of a nullable byte slice. nil is encoded as the single
// varint -1, occupying 1 byte.
var_null_bytes_size :: proc(b: []u8) -> int {
	if b == nil {
		return varint_size(-1)
	}
	return varint_size(i64(len(b))) + len(b)
}

// write_var_null_bytes writes a nullable byte slice as a varint length
// followed by the payload. A nil slice is encoded as a single varint -1.
write_var_null_bytes :: proc(w: ^Wire_Writer, b: []u8) {
	if b == nil {
		write_varint(w, -1)
		return
	}
	write_varint(w, i64(len(b)))
	append(&w.buf, ..b)
}

// time_to_kafka returns the milliseconds-since-Unix-epoch encoding of t.
// A zero time.Time maps to 0, Kafka's sentinel for "unset".
time_to_kafka :: proc(t: time.Time) -> i64 {
	nanos := time.time_to_unix_nano(t)
	if nanos == 0 {
		return 0
	}
	return nanos / 1_000_000
}

// kafka_to_time converts a milliseconds-since-Unix-epoch value to a
// time.Time. A zero millis value maps to the zero time.Time.
kafka_to_time :: proc(millis: i64) -> time.Time {
	if millis == 0 {
		return time.Time{}
	}
	return time.from_nanoseconds(millis * 1_000_000)
}
