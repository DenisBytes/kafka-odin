package findcoordinator

import "core:testing"
import proto ".."

@(test)
test_findcoordinator_v0_roundtrip :: proc(t: ^testing.T) {
	req := Request{key = "my-group"}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode v0")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expectf(t, err == .None, "decode v0: %v", err)
	testing.expectf(t, got.key == "my-group", "key: %q", got.key)
	testing.expectf(t, got.key_type == 0, "v0 must not carry key_type")
}

@(test)
test_findcoordinator_v1_carries_key_type :: proc(t: ^testing.T) {
	req := Request{key = "txn-id", key_type = COORDINATOR_TYPE_TRANSACTION}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode v1")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expectf(t, err == .None, "decode v1: %v", err)
	testing.expectf(t, got.key_type == COORDINATOR_TYPE_TRANSACTION, "key_type: %v", got.key_type)
}

@(test)
test_findcoordinator_response_v1_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		throttle_time_ms      = 0,
		error_code            = 0,
		error_message_is_null = true,
		node_id               = 5,
		host                  = "broker-5.cluster.local",
		port                  = 9092,
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode response v1")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expectf(t, err == .None, "decode response v1: %v", err)
	testing.expectf(t, got.node_id == 5, "node_id: %d", got.node_id)
	testing.expectf(t, got.host == "broker-5.cluster.local", "host: %q", got.host)
	testing.expectf(t, got.port == 9092, "port: %d", got.port)
	testing.expect(t, got.error_message_is_null, "error_message should be null")
}
