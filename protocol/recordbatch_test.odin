package protocol

import "core:bytes"
import "core:testing"
import "core:time"

@(test)
test_record_batch_v2_roundtrip_simple :: proc(t: ^testing.T) {
	now_kafka := time_to_kafka(time.now())

	original := Record_Batch {
		base_offset            = 100,
		partition_leader_epoch = -1,
		attributes             = 0,
		first_timestamp        = now_kafka,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		records = []Record {
			{
				offset = 100,
				time   = kafka_to_time(now_kafka),
				key    = transmute([]u8)string("k0"),
				value  = transmute([]u8)string("v0"),
			},
			{
				offset = 101,
				time   = kafka_to_time(now_kafka + 5),
				key    = transmute([]u8)string("k1"),
				value  = transmute([]u8)string("v1"),
			},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	eerr := encode_record_batch_v2(&w, &original)
	testing.expectf(t, eerr == .None, "encode_record_batch_v2 returned %v", eerr)

	r := wire_reader_make(wire_writer_bytes(&w))
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_record_batch_v2 returned %v", derr)
	testing.expect(t, wire_reader_done(&r), "decode should consume all bytes")

	testing.expectf(t, decoded.base_offset == original.base_offset, "base_offset: got %d, want %d", decoded.base_offset, original.base_offset)
	testing.expectf(t, decoded.first_timestamp == now_kafka, "first_timestamp: got %d, want %d", decoded.first_timestamp, now_kafka)
	testing.expectf(t, decoded.last_offset_delta == 1, "last_offset_delta: got %d, want 1", decoded.last_offset_delta)
	testing.expectf(t, len(decoded.records) == 2, "got %d records, want 2", len(decoded.records))

	if len(decoded.records) == 2 {
		testing.expectf(t, decoded.records[0].offset == 100, "records[0].offset: got %d", decoded.records[0].offset)
		testing.expectf(t, decoded.records[1].offset == 101, "records[1].offset: got %d", decoded.records[1].offset)
		testing.expect(t, bytes.equal(decoded.records[0].key,   transmute([]u8)string("k0")), "records[0].key")
		testing.expect(t, bytes.equal(decoded.records[0].value, transmute([]u8)string("v0")), "records[0].value")
		testing.expect(t, bytes.equal(decoded.records[1].key,   transmute([]u8)string("k1")), "records[1].key")
		testing.expect(t, bytes.equal(decoded.records[1].value, transmute([]u8)string("v1")), "records[1].value")
	}
}

@(test)
test_record_batch_v2_with_headers :: proc(t: ^testing.T) {
	now_kafka := time_to_kafka(time.now())

	original := Record_Batch {
		base_offset      = 0,
		first_timestamp  = now_kafka,
		producer_id      = -1,
		producer_epoch   = -1,
		base_sequence    = -1,
		partition_leader_epoch = -1,
		records = []Record {
			{
				offset = 0,
				time   = kafka_to_time(now_kafka),
				key    = transmute([]u8)string("hk"),
				value  = transmute([]u8)string("hv"),
				headers = []Header {
					{key = "trace-id", value = transmute([]u8)string("abc123")},
					{key = "user",     value = transmute([]u8)string("alice")},
				},
			},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	eerr := encode_record_batch_v2(&w, &original)
	testing.expectf(t, eerr == .None, "encode_record_batch_v2 returned %v", eerr)

	r := wire_reader_make(wire_writer_bytes(&w))
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_record_batch_v2 returned %v", derr)

	if len(decoded.records) == 1 {
		rec := decoded.records[0]
		testing.expectf(t, len(rec.headers) == 2, "got %d headers, want 2", len(rec.headers))
		if len(rec.headers) == 2 {
			testing.expectf(t, rec.headers[0].key == "trace-id", "headers[0].key: got %q", rec.headers[0].key)
			testing.expect(t, bytes.equal(rec.headers[0].value, transmute([]u8)string("abc123")), "headers[0].value")
			testing.expectf(t, rec.headers[1].key == "user", "headers[1].key: got %q", rec.headers[1].key)
		}
	}
}

@(test)
test_record_batch_v2_null_key_value :: proc(t: ^testing.T) {
	now_kafka := time_to_kafka(time.now())
	original := Record_Batch {
		first_timestamp        = now_kafka,
		partition_leader_epoch = -1,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		records = []Record {
			{offset = 0, time = kafka_to_time(now_kafka), key = nil, value = transmute([]u8)string("just-value")},
			{offset = 1, time = kafka_to_time(now_kafka), key = transmute([]u8)string("just-key"), value = nil},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	testing.expect(t, encode_record_batch_v2(&w, &original) == .None, "encode")

	r := wire_reader_make(wire_writer_bytes(&w))
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)

	if len(decoded.records) == 2 {
		testing.expect(t, decoded.records[0].key == nil,   "records[0].key should be nil")
		testing.expect(t, decoded.records[0].value != nil, "records[0].value should be non-nil")
		testing.expect(t, decoded.records[1].key != nil,   "records[1].key should be non-nil")
		testing.expect(t, decoded.records[1].value == nil, "records[1].value should be nil")
	}
}

@(test)
test_record_batch_v2_crc_mismatch :: proc(t: ^testing.T) {
	now_kafka := time_to_kafka(time.now())
	original := Record_Batch {
		first_timestamp        = now_kafka,
		partition_leader_epoch = -1,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		records = []Record {
			{offset = 0, time = kafka_to_time(now_kafka), value = transmute([]u8)string("payload")},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	testing.expect(t, encode_record_batch_v2(&w, &original) == .None, "encode")

	// Corrupt a body byte (after the CRC field at offset 21).
	encoded := wire_writer_bytes(&w)
	encoded[V2_CRC_BODY_OFFSET + 5] ~= 0xFF

	r := wire_reader_make(encoded)
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .Crc_Mismatch, "expected .Crc_Mismatch, got %v", derr)
}

@(test)
test_record_batch_v2_rejects_negative_length :: proc(t: ^testing.T) {
	// A batch_length below 9 produces a backwards CRC slice. The decoder
	// must surface .Invalid_Length rather than panicking.
	now_kafka := time_to_kafka(time.now())
	original := Record_Batch {
		first_timestamp        = now_kafka,
		partition_leader_epoch = -1,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		records = []Record {
			{offset = 0, time = kafka_to_time(now_kafka), value = transmute([]u8)string("payload")},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	testing.expect(t, encode_record_batch_v2(&w, &original) == .None, "encode")

	// Stomp the batch_length field at offset 8 with 0 (below the 9-byte
	// minimum).
	write_i32_at(&w, 8, 0)

	r := wire_reader_make(wire_writer_bytes(&w))
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .Invalid_Length, "expected .Invalid_Length, got %v", derr)
}

@(test)
test_record_batch_v2_unsupported_magic :: proc(t: ^testing.T) {
	now_kafka := time_to_kafka(time.now())
	original := Record_Batch {
		first_timestamp        = now_kafka,
		partition_leader_epoch = -1,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		records = []Record {
			{offset = 0, time = kafka_to_time(now_kafka), value = transmute([]u8)string("payload")},
		},
	}

	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	testing.expect(t, encode_record_batch_v2(&w, &original) == .None, "encode")

	// Overwrite the magic byte at offset 16 with an unsupported value.
	wire_writer_bytes(&w)[16] = 0

	r := wire_reader_make(wire_writer_bytes(&w))
	decoded, derr := decode_record_batch_v2(&r)
	defer record_batch_destroy(&decoded)
	testing.expectf(t, derr == .Unsupported_Version, "expected .Unsupported_Version, got %v", derr)
}
