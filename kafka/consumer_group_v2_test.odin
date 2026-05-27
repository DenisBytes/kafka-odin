package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/consumergroupheartbeat"

@(test)
test_consumer_group_next_first_heartbeat :: proc(t: ^testing.T) {
	// The synthesized response promotes us to member_id "c1" with
	// epoch 1 and assigns a single topic+partition. The orchestrator
	// must store all three.
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := consumergroupheartbeat.Response {
		error_message_is_null  = true,
		member_id              = "c1",
		member_epoch           = 1,
		heartbeat_interval_ms  = 2500,
		assignment = consumergroupheartbeat.Response_Assignment {
			topic_partitions = []consumergroupheartbeat.Response_Topic_Partitions {
				{
					topic_id   = [16]u8{1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
					partitions = []i32{0, 1, 2},
				},
			},
		},
	}
	_ = consumergroupheartbeat.encode_response(&bw, &expected, 0)
	body_with_trailer := wrap_flex_response_body(proto.wire_writer_bytes(&bw))
	defer delete(body_with_trailer)

	l := loopback_listener_make(body_with_trailer)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	g := consumer_group_next_make(c, "g", []string{"events"})
	defer consumer_group_next_destroy(g)

	err := consumer_group_next_heartbeat(g)
	testing.expectf(t, err == nil, "heartbeat: %v", err)
	testing.expectf(t, g.member_id == "c1", "member_id=%q", g.member_id)
	testing.expectf(t, g.member_epoch == 1, "member_epoch=%d", g.member_epoch)
	testing.expectf(t, g.heartbeat_interval_ms == 2500, "interval=%d", g.heartbeat_interval_ms)

	assn := consumer_group_next_assignment(g)
	testing.expectf(t, len(assn) == 1 && len(assn[0].partitions) == 3, "assignment: %v", assn)
}

@(private)
wrap_flex_response_body :: proc(body: []u8) -> []u8 {
	// Response header v1 prepends a single empty tagged-fields trailer
	// (a 0x00 byte) between the correlation id (which the loopback
	// listener already emits) and the body. Flexible-encoded APIs
	// other than ApiVersions all use response header v1, so tests for
	// those need to insert this byte ahead of their body.
	wrapped := make([]u8, len(body) + 1)
	wrapped[0] = 0
	copy(wrapped[1:], body)
	return wrapped
}

@(test)
test_consumer_group_next_heartbeat_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := consumergroupheartbeat.Response {
		error_message_is_null  = true,
		error_code             = i16(Error.Fenced_Member_Epoch),
		member_epoch           = 0,
		heartbeat_interval_ms  = 3000,
		assignment_is_null     = true,
	}
	_ = consumergroupheartbeat.encode_response(&bw, &expected, 0)
	body_with_trailer := wrap_flex_response_body(proto.wire_writer_bytes(&bw))
	defer delete(body_with_trailer)

	l := loopback_listener_make(body_with_trailer)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	g := consumer_group_next_make(c, "g", []string{"events"})
	defer consumer_group_next_destroy(g)

	err := consumer_group_next_heartbeat(g)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Fenced_Member_Epoch, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}
