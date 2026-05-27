package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/metadata"

@(test)
test_conn_metadata :: proc(t: ^testing.T) {
	// Build a synthetic Metadata v1 response.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	expected := metadata.Response {
		brokers = []metadata.Response_Broker {
			{node_id = 1, host = "kafka-1.local", port = 9092, rack = "us-east-1a"},
			{node_id = 2, host = "kafka-2.local", port = 9092, rack = "us-east-1b"},
		},
		controller_id = 1,
		topics = []metadata.Response_Topic {
			{
				name = "events",
				partitions = []metadata.Response_Partition {
					{partition_index = 0, leader_id = 1, replica_nodes = []i32{1, 2}, isr_nodes = []i32{1, 2}},
					{partition_index = 1, leader_id = 2, replica_nodes = []i32{2, 1}, isr_nodes = []i32{2, 1}},
				},
			},
		},
	}
	eerr := metadata.encode_response(&body_writer, &expected, 1)
	testing.expectf(t, eerr == .None, "encode_response: %v", eerr)

	body_bytes := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	resp, err := conn_metadata(c, []string{"events"})
	defer metadata_response_destroy(&resp)
	testing.expectf(t, err == nil, "conn_metadata returned %v", err)
	testing.expectf(t, len(resp.brokers) == 2, "brokers: got %d, want 2", len(resp.brokers))
	testing.expectf(t, len(resp.topics) == 1, "topics: got %d, want 1", len(resp.topics))
	if len(resp.brokers) >= 1 {
		testing.expectf(t, resp.brokers[0].host == "kafka-1.local", "broker[0].host=%q", resp.brokers[0].host)
	}
	if len(resp.topics) == 1 && len(resp.topics[0].partitions) == 2 {
		testing.expectf(t, resp.topics[0].name == "events", "topic name=%q", resp.topics[0].name)
		testing.expectf(t, resp.topics[0].partitions[1].leader_id == 2, "partition[1].leader_id=%d", resp.topics[0].partitions[1].leader_id)
	}
}
