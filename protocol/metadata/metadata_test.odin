package metadata

import "core:testing"
import proto ".."

V0 :: i16(0)
V1 :: i16(1)
V4 :: i16(4)
V8 :: i16(8)

@(test)
test_metadata_request_v0 :: proc(t: ^testing.T) {
	// v0 with no topic_names (all-topics request).
	original := Request {
		topic_names_is_null = true,
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_request(&w, &original, V0)
	testing.expectf(t, err == .None, "encode_request returned %v", err)
	// Wire body: just a -1 i32 array length.
	testing.expectf(
		t,
		proto.wire_writer_len(&w) == 4,
		"v0 nil-topics request should be 4 bytes, got %d",
		proto.wire_writer_len(&w),
	)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V0)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_request returned %v", derr)
	testing.expect(t, decoded.topic_names_is_null, "decoded topic_names_is_null should be true")
	testing.expectf(t, len(decoded.topic_names) == 0, "decoded topic_names should be empty, got %d", len(decoded.topic_names))
}

@(test)
test_metadata_request_v4 :: proc(t: ^testing.T) {
	original := Request {
		topic_names               = []string{"hello", "world"},
		allow_auto_topic_creation = true,
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_request(&w, &original, V4)
	testing.expectf(t, err == .None, "encode_request returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V4)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_request returned %v", derr)
	testing.expect(t, !decoded.topic_names_is_null, "topic_names_is_null should be false")
	testing.expectf(t, len(decoded.topic_names) == 2, "got %d topic_names, want 2", len(decoded.topic_names))
	if len(decoded.topic_names) == 2 {
		testing.expectf(t, decoded.topic_names[0] == "hello", "topic_names[0]: got %q, want %q", decoded.topic_names[0], "hello")
		testing.expectf(t, decoded.topic_names[1] == "world", "topic_names[1]: got %q, want %q", decoded.topic_names[1], "world")
	}
	testing.expect(t, decoded.allow_auto_topic_creation, "allow_auto_topic_creation should be true")
}

@(test)
test_metadata_request_v8 :: proc(t: ^testing.T) {
	original := Request {
		topic_names                           = []string{"hello", "world"},
		allow_auto_topic_creation             = true,
		include_cluster_authorized_operations = true,
		include_topic_authorized_operations   = true,
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_request(&w, &original, V8)
	testing.expectf(t, err == .None, "encode_request returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V8)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_request returned %v", derr)
	testing.expectf(t, len(decoded.topic_names) == 2, "got %d topic_names, want 2", len(decoded.topic_names))
	testing.expect(t, decoded.allow_auto_topic_creation, "allow_auto_topic_creation")
	testing.expect(t, decoded.include_cluster_authorized_operations, "include_cluster_authorized_operations")
	testing.expect(t, decoded.include_topic_authorized_operations, "include_topic_authorized_operations")
}

@(test)
test_metadata_response_v0 :: proc(t: ^testing.T) {
	original := Response {
		brokers = []Response_Broker {
			{node_id = 0, host = "127.0.0.1", port = 9092, rack_is_null = true},
			{node_id = 1, host = "127.0.0.1", port = 9093, rack_is_null = true},
		},
		cluster_id_is_null = true,
		topics = []Response_Topic {
			{
				name = "topic-1",
				partitions = []Response_Partition {
					{
						partition_index = 0,
						leader_id       = 1,
						replica_nodes   = []i32{0},
						isr_nodes       = []i32{1, 0},
					},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_response(&w, &original, V0)
	testing.expectf(t, err == .None, "encode_response returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V0)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_response returned %v", derr)
	testing.expect(t, proto.wire_reader_done(&r), "decode_response should consume all input")

	testing.expectf(t, len(decoded.brokers) == 2, "got %d brokers, want 2", len(decoded.brokers))
	if len(decoded.brokers) == 2 {
		testing.expectf(t, decoded.brokers[0].host == "127.0.0.1", "broker[0].host: got %q", decoded.brokers[0].host)
		testing.expectf(t, decoded.brokers[0].port == 9092, "broker[0].port: got %d", decoded.brokers[0].port)
		testing.expect(t, decoded.brokers[0].rack_is_null, "broker[0].rack_is_null should be true on v0")
	}
	testing.expect(t, decoded.cluster_id_is_null, "cluster_id_is_null should be true on v0")
	testing.expectf(t, len(decoded.topics) == 1, "got %d topics, want 1", len(decoded.topics))
	if len(decoded.topics) == 1 {
		testing.expectf(t, decoded.topics[0].name == "topic-1", "topic.name: got %q", decoded.topics[0].name)
		testing.expectf(t, len(decoded.topics[0].partitions) == 1, "got %d partitions", len(decoded.topics[0].partitions))
	}
}

@(test)
test_metadata_response_v1 :: proc(t: ^testing.T) {
	original := Response {
		controller_id = 1,
		brokers = []Response_Broker {
			{node_id = 0, host = "127.0.0.1", port = 9092, rack = "rack-1"},
			{node_id = 1, host = "127.0.0.1", port = 9093, rack = "rack-2"},
		},
		cluster_id_is_null = true,
		topics = []Response_Topic {
			{
				name        = "topic-1",
				is_internal = true,
				partitions  = []Response_Partition {
					{partition_index = 0, leader_id = 1, replica_nodes = []i32{0}, isr_nodes = []i32{1, 0}},
					{partition_index = 1, leader_id = 0, replica_nodes = []i32{1}, isr_nodes = []i32{0, 1}},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_response(&w, &original, V1)
	testing.expectf(t, err == .None, "encode_response returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V1)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_response returned %v", derr)
	testing.expect(t, proto.wire_reader_done(&r), "decode_response should consume all input")

	testing.expectf(t, decoded.controller_id == 1, "controller_id: got %d", decoded.controller_id)
	if len(decoded.brokers) == 2 {
		testing.expectf(t, !decoded.brokers[0].rack_is_null, "v1 brokers must carry rack")
		testing.expectf(t, decoded.brokers[0].rack == "rack-1", "broker[0].rack: got %q", decoded.brokers[0].rack)
	}
	if len(decoded.topics) == 1 {
		testing.expect(t, decoded.topics[0].is_internal, "topic.is_internal should be true")
		testing.expectf(t, len(decoded.topics[0].partitions) == 2, "got %d partitions, want 2", len(decoded.topics[0].partitions))
	}
}

@(test)
test_metadata_response_truncated_does_not_leak :: proc(t: ^testing.T) {
	// Encode a non-trivial v8 response, then feed a truncated copy to the
	// decoder. The decoder must surface .Buffer_Too_Small and release every
	// partial allocation; the test runner's memory tracker enforces the
	// no-leak invariant.
	original := Response {
		throttle_time_ms = 0,
		brokers = []Response_Broker {
			{node_id = 0, host = "broker-0", port = 9092, rack = "rack-a"},
			{node_id = 1, host = "broker-1", port = 9093, rack = "rack-b"},
		},
		cluster_id = "cluster",
		topics = []Response_Topic {
			{
				name       = "topic-leaky",
				partitions = []Response_Partition {
					{partition_index = 0, leader_id = 1, leader_epoch = 7, replica_nodes = []i32{0, 1}, isr_nodes = []i32{0, 1}, offline_replicas = []i32{}},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V8) == .None, "encode")
	full := proto.wire_writer_bytes(&w)

	// Drop the last quarter of the buffer to force decode to abort
	// somewhere inside the topic/partition nesting.
	truncated := full[:len(full) - len(full) / 4]
	r := proto.wire_reader_make(truncated)
	decoded, derr := decode_response(&r, V8)
	defer response_destroy(&decoded)

	testing.expectf(t, derr != .None, "truncated decode should fail, got %v", derr)
	testing.expectf(
		t,
		len(decoded.brokers) == 0 && len(decoded.topics) == 0 && decoded.cluster_id == "",
		"truncated decode must return an empty response, got brokers=%d topics=%d cluster_id=%q",
		len(decoded.brokers), len(decoded.topics), decoded.cluster_id,
	)
}

@(test)
test_metadata_response_v8 :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms              = 123,
		cluster_id                    = "test",
		controller_id                 = 1,
		cluster_authorized_operations = 0x01,
		brokers = []Response_Broker {
			{node_id = 0, host = "127.0.0.1", port = 9092, rack = "rack-1"},
			{node_id = 1, host = "127.0.0.1", port = 9093, rack = "rack-2"},
		},
		topics = []Response_Topic {
			{
				name = "topic-1",
				partitions = []Response_Partition {
					{
						partition_index  = 0,
						leader_id        = 1,
						leader_epoch     = 1234567890,
						replica_nodes    = []i32{0},
						isr_nodes        = []i32{0},
						offline_replicas = []i32{1},
					},
					{
						error_code       = 1,
						replica_nodes    = []i32{},
						isr_nodes        = []i32{},
						offline_replicas = []i32{},
					},
				},
				topic_authorized_operations = 0x01,
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_response(&w, &original, V8)
	testing.expectf(t, err == .None, "encode_response returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V8)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_response returned %v", derr)
	testing.expect(t, proto.wire_reader_done(&r), "decode_response should consume all input")

	testing.expectf(t, decoded.throttle_time_ms == 123, "throttle_time_ms: got %d", decoded.throttle_time_ms)
	testing.expectf(t, decoded.cluster_id == "test", "cluster_id: got %q", decoded.cluster_id)
	testing.expectf(t, decoded.cluster_authorized_operations == 0x01, "cluster_authorized_operations: got %d", decoded.cluster_authorized_operations)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) >= 1 {
		p0 := decoded.topics[0].partitions[0]
		testing.expectf(t, p0.leader_epoch == 1234567890, "partition[0].leader_epoch: got %d", p0.leader_epoch)
		testing.expectf(t, len(p0.offline_replicas) == 1 && p0.offline_replicas[0] == 1, "partition[0].offline_replicas mismatch")
		testing.expectf(t, decoded.topics[0].topic_authorized_operations == 0x01, "topic_authorized_operations: got %d", decoded.topics[0].topic_authorized_operations)
	}
}
