package listoffsets

import "core:testing"
import proto ".."

V1 :: i16(1)
V2 :: i16(2)
V4 :: i16(4)
V5 :: i16(5)

// TIMESTAMP_EARLIEST is the Kafka sentinel for "earliest available offset"
// in a ListOffsets request.
TIMESTAMP_EARLIEST :: i64(-2)

// TIMESTAMP_LATEST is the Kafka sentinel for "latest offset" in a
// ListOffsets request.
TIMESTAMP_LATEST :: i64(-1)

@(test)
test_listoffsets_request_v1 :: proc(t: ^testing.T) {
	original := Request {
		replica_id = -1,
		topics = []Request_Topic {
			{
				topic = "topic-1",
				partitions = []Request_Partition {
					{partition = 0, timestamp = TIMESTAMP_EARLIEST},
					{partition = 1, timestamp = TIMESTAMP_LATEST},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V1)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.replica_id == -1, "replica_id: %d", decoded.replica_id)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 2 {
		testing.expectf(t, decoded.topics[0].partitions[0].timestamp == TIMESTAMP_EARLIEST, "p[0].timestamp")
		testing.expectf(t, decoded.topics[0].partitions[1].timestamp == TIMESTAMP_LATEST,   "p[1].timestamp")
	}
}

@(test)
test_listoffsets_request_v2_isolation :: proc(t: ^testing.T) {
	original := Request {
		replica_id      = -1,
		isolation_level = 1, // READ_COMMITTED
		topics = []Request_Topic {
			{topic = "t1", partitions = []Request_Partition{{partition = 0, timestamp = TIMESTAMP_LATEST}}},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V2) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V2)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.isolation_level == 1, "isolation_level: %d", decoded.isolation_level)
}

@(test)
test_listoffsets_request_v4_leader_epoch :: proc(t: ^testing.T) {
	original := Request {
		replica_id      = -1,
		isolation_level = 0,
		topics = []Request_Topic {
			{
				topic = "t1",
				partitions = []Request_Partition {
					{partition = 0, current_leader_epoch = 5, timestamp = TIMESTAMP_LATEST},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V4) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V4)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expectf(t, decoded.topics[0].partitions[0].current_leader_epoch == 5, "current_leader_epoch")
	}
}

@(test)
test_listoffsets_response_v1 :: proc(t: ^testing.T) {
	original := Response {
		topics = []Response_Topic {
			{
				topic = "t1",
				partitions = []Response_Partition {
					{partition = 0, error_code = 0, timestamp = -1, offset = 42},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V1)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.throttle_time_ms == 0, "v1 throttle_time_ms should default to 0, got %d", decoded.throttle_time_ms)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expectf(t, decoded.topics[0].partitions[0].offset == 42, "offset: %d", decoded.topics[0].partitions[0].offset)
	}
}

@(test)
test_listoffsets_response_v4_leader_epoch :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms = 5,
		topics = []Response_Topic {
			{
				topic = "t1",
				partitions = []Response_Partition {
					{partition = 0, timestamp = 9999, offset = 100, leader_epoch = 7},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V4) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V4)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expectf(t, decoded.topics[0].partitions[0].leader_epoch == 7, "leader_epoch")
		testing.expectf(t, decoded.topics[0].partitions[0].offset == 100, "offset")
		testing.expectf(t, decoded.topics[0].partitions[0].timestamp == 9999, "timestamp")
	}
}
