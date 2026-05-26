package produce

import "core:bytes"
import "core:testing"
import proto ".."

V0 :: i16(0)
V1 :: i16(1)
V3 :: i16(3)
V5 :: i16(5)
V8 :: i16(8)

@(test)
test_produce_request_v0 :: proc(t: ^testing.T) {
	// v0: no transactional_id on the wire.
	original := Request {
		transactional_id_is_null = true,
		acks                     = 1,
		timeout                  = 500,
		topics = []Request_Topic {
			{
				topic = "topic-1",
				partitions = []Request_Partition {
					{partition = 0, record_set = []u8{0xDE, 0xAD, 0xBE, 0xEF}},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V0)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expect(t, decoded.transactional_id_is_null, "v0 transactional_id should be is_null=true")
	testing.expectf(t, decoded.acks == 1, "acks: got %d", decoded.acks)
	testing.expectf(t, decoded.timeout == 500, "timeout: got %d", decoded.timeout)
	testing.expectf(t, len(decoded.topics) == 1, "got %d topics", len(decoded.topics))
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expect(t, bytes.equal(decoded.topics[0].partitions[0].record_set, []u8{0xDE, 0xAD, 0xBE, 0xEF}), "record_set bytes")
	}
}

@(test)
test_produce_request_v3 :: proc(t: ^testing.T) {
	// v3 carries the transactional_id.
	original := Request {
		transactional_id = "tx-1",
		acks             = -1,
		timeout          = 1000,
		topics = []Request_Topic {
			{
				topic = "topic-tx",
				partitions = []Request_Partition {
					{partition = 0, record_set = []u8{0x01, 0x02, 0x03}},
					{partition = 1, record_set = []u8{}},  // empty but not null
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V3) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V3)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, !decoded.transactional_id_is_null, "v3 transactional_id should be present")
	testing.expectf(t, decoded.transactional_id == "tx-1", "transactional_id: got %q", decoded.transactional_id)
	testing.expectf(t, decoded.acks == -1, "acks: got %d", decoded.acks)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 2 {
		testing.expectf(t, decoded.topics[0].partitions[0].partition == 0, "partitions[0].partition")
		testing.expectf(t, decoded.topics[0].partitions[1].partition == 1, "partitions[1].partition")
	}
}

@(test)
test_produce_response_v0 :: proc(t: ^testing.T) {
	original := Response {
		topics = []Response_Topic {
			{
				topic = "topic-1",
				partitions = []Response_Partition {
					{partition = 0, error_code = 0, base_offset = 42},
					{partition = 1, error_code = 0, base_offset = 100},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V0)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, len(decoded.topics) == 1, "got %d topics", len(decoded.topics))
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 2 {
		testing.expectf(t, decoded.topics[0].partitions[0].base_offset == 42,  "p[0].base_offset: %d",  decoded.topics[0].partitions[0].base_offset)
		testing.expectf(t, decoded.topics[0].partitions[1].base_offset == 100, "p[1].base_offset: %d", decoded.topics[0].partitions[1].base_offset)
	}
	testing.expectf(t, decoded.throttle_time_ms == 0, "v0 throttle_time_ms should be zero, got %d", decoded.throttle_time_ms)
}

@(test)
test_produce_response_v5_includes_log_start :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms = 100,
		topics = []Response_Topic {
			{
				topic = "topic-1",
				partitions = []Response_Partition {
					{partition = 0, base_offset = 5, log_append_time = 12345, log_start_offset = 1},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V5) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V5)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.throttle_time_ms == 100, "throttle: %d", decoded.throttle_time_ms)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		p := decoded.topics[0].partitions[0]
		testing.expectf(t, p.log_append_time == 12345, "log_append_time: %d", p.log_append_time)
		testing.expectf(t, p.log_start_offset == 1, "log_start_offset: %d", p.log_start_offset)
	}
}

@(test)
test_produce_response_v8 :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms = 50,
		topics = []Response_Topic {
			{
				topic = "topic-1",
				partitions = []Response_Partition {
					{
						partition       = 0,
						error_code      = 87, // Invalid_Record
						base_offset     = 0,
						log_append_time = -1,
						log_start_offset = 0,
						record_errors = []Response_Error {
							{batch_index = 2, batch_index_error_message = "bad message", batch_index_msg_is_null = false},
						},
						error_message = "one record rejected",
					},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V8) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V8)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		p := decoded.topics[0].partitions[0]
		testing.expectf(t, p.error_code == 87, "error_code: %d", p.error_code)
		testing.expectf(t, len(p.record_errors) == 1, "record_errors len: %d", len(p.record_errors))
		if len(p.record_errors) == 1 {
			testing.expectf(t, p.record_errors[0].batch_index == 2, "batch_index: %d", p.record_errors[0].batch_index)
			testing.expectf(t, p.record_errors[0].batch_index_error_message == "bad message", "batch_index_error_message: %q", p.record_errors[0].batch_index_error_message)
		}
		testing.expectf(t, p.error_message == "one record rejected", "error_message: %q", p.error_message)
	}
}
