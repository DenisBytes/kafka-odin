package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/findcoordinator"
import "../protocol/heartbeat"

@(test)
test_conn_find_coordinator :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := findcoordinator.Response {
		node_id = 7,
		host    = "broker-7.example.com",
		port    = 9092,
		error_message_is_null = true,
	}
	_ = findcoordinator.encode_response(&bw, &expected, 1)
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

	coord, err := conn_find_coordinator(c, "my-group")
	defer coordinator_destroy(&coord)
	testing.expectf(t, err == nil, "conn_find_coordinator: %v", err)
	testing.expectf(t, coord.node_id == 7,                       "node_id=%d",  coord.node_id)
	testing.expectf(t, coord.host == "broker-7.example.com",     "host=%q",     coord.host)
	testing.expectf(t, coord.port == 9092,                       "port=%d",     coord.port)
}

@(test)
test_conn_heartbeat_returns_broker_error :: proc(t: ^testing.T) {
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

	req := heartbeat.Request{group_id = "g", generation_id = 1, member_id = "m"}
	err := conn_heartbeat(c, &req)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Rebalance_In_Progress, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}
