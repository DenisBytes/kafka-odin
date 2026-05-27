package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/createtopics"
import "../protocol/deletetopics"
import "../protocol/listgroups"

@(test)
test_conn_create_topics :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := createtopics.Response {
		topics = []createtopics.Response_Topic {
			{name = "events", error_code = 0, error_message_is_null = true},
		},
	}
	_ = createtopics.encode_response(&bw, &expected, 2)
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

	topics := []createtopics.Request_Topic {
		{name = "events", num_partitions = 3, replication_factor = 1},
	}
	resp, err := conn_create_topics(c, topics)
	defer createtopics.response_destroy(&resp)
	testing.expectf(t, err == nil, "conn_create_topics: %v", err)
	testing.expect(t, len(resp.topics) == 1 && resp.topics[0].name == "events", "topic echoed")
}

@(test)
test_conn_delete_topics :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := deletetopics.Response {
		responses = []deletetopics.Response_Topic {
			{name = "events", error_code = 0},
		},
	}
	_ = deletetopics.encode_response(&bw, &expected, 1)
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

	resp, err := conn_delete_topics(c, []string{"events"})
	defer deletetopics.response_destroy(&resp)
	testing.expectf(t, err == nil, "conn_delete_topics: %v", err)
	testing.expect(t, len(resp.responses) == 1 && resp.responses[0].name == "events", "topic echoed")
}

@(test)
test_conn_list_groups :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := listgroups.Response {
		groups = []listgroups.Response_Group {
			{group_id = "g1", protocol_type = "consumer"},
			{group_id = "g2", protocol_type = "consumer"},
		},
	}
	_ = listgroups.encode_response(&bw, &expected, 1)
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

	resp, err := conn_list_groups(c)
	defer listgroups.response_destroy(&resp)
	testing.expectf(t, err == nil, "conn_list_groups: %v", err)
	testing.expect(t, len(resp.groups) == 2, "groups")
}
