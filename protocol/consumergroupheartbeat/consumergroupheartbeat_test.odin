package consumergroupheartbeat

import "core:testing"
import proto ".."

@(test)
test_consumergroupheartbeat_first_call :: proc(t: ^testing.T) {
	// A KIP-848 join: member_id="", member_epoch=0, just the
	// subscription. The broker is expected to fill member_id +
	// member_epoch + an assignment in its response.
	req := Request {
		group_id                       = "g",
		member_id                      = "",
		member_epoch                   = 0,
		instance_id_is_null            = true,
		rack_id_is_null                = true,
		rebalance_timeout_ms           = 60_000,
		subscribed_topic_names         = []string{"events"},
		subscribed_topic_regex_is_null = true,
		server_assignor                = "uniform",
		topic_partitions_is_null       = true,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.group_id == "g", "group_id roundtrip")
	testing.expect(t, len(got.subscribed_topic_names) == 1 && got.subscribed_topic_names[0] == "events", "subscription")
	testing.expect(t, got.topic_partitions_is_null, "topic_partitions null roundtrip")
	testing.expect(t, got.server_assignor == "uniform", "assignor")
}

@(test)
test_consumergroupheartbeat_response_with_assignment :: proc(t: ^testing.T) {
	resp := Response {
		throttle_time_ms       = 0,
		error_code             = 0,
		error_message_is_null  = true,
		member_id              = "consumer-1",
		member_epoch           = 1,
		heartbeat_interval_ms  = 3000,
		assignment = Response_Assignment {
			topic_partitions = []Response_Topic_Partitions {
				{
					topic_id   = [16]u8{0xab, 0xcd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xCA, 0xFE},
					partitions = []i32{0, 1, 2},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.member_id == "consumer-1", "member_id")
	testing.expect(t, got.member_epoch == 1, "member_epoch")
	testing.expect(t, got.heartbeat_interval_ms == 3000, "interval")
	testing.expect(t, !got.assignment_is_null, "assignment present")
	if len(got.assignment.topic_partitions) == 1 {
		tp := got.assignment.topic_partitions[0]
		testing.expect(t, len(tp.partitions) == 3, "partitions")
		testing.expect(t, tp.topic_id[0] == 0xab && tp.topic_id[1] == 0xcd, "topic_id leading bytes")
	} else {
		testing.expectf(t, false, "wrong assignment shape: %v", got.assignment)
	}
}

@(test)
test_consumergroupheartbeat_null_assignment :: proc(t: ^testing.T) {
	// A steady-state heartbeat the broker has nothing new to assign
	// for arrives as assignment_is_null = true.
	resp := Response {
		error_message_is_null  = true,
		member_id              = "consumer-1",
		member_epoch           = 1,
		heartbeat_interval_ms  = 3000,
		assignment_is_null     = true,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.assignment_is_null, "assignment should be null")
}
