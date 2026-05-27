package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/heartbeat"
import "../protocol/joingroup"

@(test)
test_consumer_group_join_stores_member_id :: proc(t: ^testing.T) {
	// Synthesize a JoinGroup v2 response naming this caller as the
	// leader of a one-member group.
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	subscription_bytes, _ := encode_subscription(&Subscription{topics = []string{"events"}})
	defer delete(subscription_bytes)
	expected := joingroup.Response {
		generation_id = 7,
		protocol_name = "range",
		leader_id     = "consumer-1",
		member_id     = "consumer-1",
		members = []joingroup.Response_Member {
			{member_id = "consumer-1", metadata = subscription_bytes},
		},
	}
	_ = joingroup.encode_response(&bw, &expected, 2)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	cg := consumer_group_make(c, "g", []string{"events"})
	defer consumer_group_destroy(cg)

	err := consumer_group_join(cg)
	testing.expectf(t, err == nil, "consumer_group_join: %v", err)
	testing.expectf(t, cg.member_id == "consumer-1", "member_id=%q", cg.member_id)
	testing.expectf(t, cg.generation_id == 7, "generation_id=%d", cg.generation_id)
	testing.expectf(t, cg.leader_id == "consumer-1", "leader_id=%q", cg.leader_id)
	testing.expect(t, len(cg.pending_members) == 1, "leader should hold the roster on cg.pending_members")
}

@(test)
test_consumer_group_heartbeat_surfaces_rebalance :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := heartbeat.Response{error_code = i16(Error.Rebalance_In_Progress)}
	_ = heartbeat.encode_response(&bw, &expected, 1)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	cg := consumer_group_make(c, "g", nil)
	defer consumer_group_destroy(cg)
	// Seed member_id via the same allocator destroy will free against
	// so consumer_group_destroy can release it cleanly.
	cg.member_id = clone_string("consumer-1", cg.allocator)
	cg.generation_id = 1

	err := consumer_group_heartbeat(cg)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Rebalance_In_Progress, "got %v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}
