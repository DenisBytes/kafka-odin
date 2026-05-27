package kafka

import "core:net"
import "core:testing"
import "core:thread"

import proto "../protocol"
import "../protocol/metadata"
import "../protocol/produce"

@(test)
test_writer_writes_single_message :: proc(t: ^testing.T) {
	// Build a synthetic Produce v3 response with no errors.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	expected := produce.Response {
		topics = []produce.Response_Topic {
			{
				topic = "events",
				partitions = []produce.Response_Partition {
					{partition = 0, error_code = 0, base_offset = 100, log_append_time = -1},
				},
			},
		},
	}
	_ = produce.encode_response(&body_writer, &expected, 3)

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

	w := writer_make(c, "events", 1)
	defer writer_destroy(w)

	msgs := []Message {
		{value = transmute([]u8)string("hello")},
	}
	err := writer_write_messages(w, msgs)
	testing.expectf(t, err == nil, "writer_write_messages: %v", err)
}

@(test)
test_writer_surfaces_broker_error :: proc(t: ^testing.T) {
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	expected := produce.Response {
		topics = []produce.Response_Topic {
			{
				topic = "events",
				partitions = []produce.Response_Partition {
					{partition = 0, error_code = i16(Error.Not_Leader_For_Partition), base_offset = -1, log_append_time = -1},
				},
			},
		},
	}
	_ = produce.encode_response(&body_writer, &expected, 3)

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

	w := writer_make(c, "events", 1)
	defer writer_destroy(w)

	msgs := []Message{{value = transmute([]u8)string("p")}}
	err := writer_write_messages(w, msgs)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Not_Leader_For_Partition, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_writer_discovers_partition_count :: proc(t: ^testing.T) {
	// Synthesize a Metadata v1 response that advertises three partitions
	// of "events". writer_make_auto should pick that up on first use.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)
	expected := metadata.Response {
		brokers = []metadata.Response_Broker{{node_id = 1, host = "localhost", port = 9092}},
		controller_id = 1,
		topics = []metadata.Response_Topic {
			{
				name = "events",
				partitions = []metadata.Response_Partition {
					{partition_index = 0, leader_id = 1},
					{partition_index = 1, leader_id = 1},
					{partition_index = 2, leader_id = 1},
				},
			},
		},
	}
	_ = metadata.encode_response(&body_writer, &expected, 1)
	body := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	w := writer_make_auto(c, "events")
	defer writer_destroy(w)
	testing.expectf(t, w.partition_count == 0, "initial partition_count: got %d, want 0", w.partition_count)

	err := writer_discover_partitions(w)
	testing.expectf(t, err == nil, "writer_discover_partitions: %v", err)
	testing.expectf(t, w.partition_count == 3, "discovered partition_count: got %d, want 3", w.partition_count)
}

@(test)
test_writer_discover_unknown_topic :: proc(t: ^testing.T) {
	// Synthesize a Metadata v1 response that reports the topic with an
	// Unknown_Topic_Or_Partition error code.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)
	expected := metadata.Response {
		topics = []metadata.Response_Topic {
			{name = "ghost", error_code = i16(Error.Unknown_Topic_Or_Partition)},
		},
	}
	_ = metadata.encode_response(&body_writer, &expected, 1)
	body := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	w := writer_make_auto(c, "ghost")
	defer writer_destroy(w)

	err := writer_discover_partitions(w)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Unknown_Topic_Or_Partition, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_writer_empty_messages_is_noop :: proc(t: ^testing.T) {
	// No listener is set up: if writer_write_messages tries to talk to
	// the network with an empty list, the dial would fail. The test
	// verifies the empty-input fast path returns immediately.
	w := writer_make(nil, "events", 1)
	defer writer_destroy(w)
	err := writer_write_messages(w, nil)
	testing.expectf(t, err == nil, "expected nil err, got %v", err)
}

@(test)
test_writer_distributes_across_partitions :: proc(t: ^testing.T) {
	// Encode a successful Produce v3 response that reports 3 partitions.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	expected := produce.Response {
		topics = []produce.Response_Topic {
			{
				topic = "events",
				partitions = []produce.Response_Partition {
					{partition = 0, error_code = 0, base_offset = 0},
					{partition = 1, error_code = 0, base_offset = 0},
					{partition = 2, error_code = 0, base_offset = 0},
				},
			},
		},
	}
	_ = produce.encode_response(&body_writer, &expected, 3)
	body_bytes := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)

	w := writer_make(c, "events", 3)

	// With 3 messages and a round-robin balancer over 3 partitions, the
	// request body should encode 3 distinct partitions.
	msgs := []Message {
		{value = transmute([]u8)string("a")},
		{value = transmute([]u8)string("b")},
		{value = transmute([]u8)string("c")},
	}
	err := writer_write_messages(w, msgs)
	testing.expectf(t, err == nil, "writer_write_messages: %v", err)

	writer_destroy(w)
	conn_close(c)

	// Join the listener thread before reading captured request bytes so
	// the writes are happens-before our reads.
	thread.join(l.thread)
	thread.destroy(l.thread)
	l.thread = nil

	// Strip the 4-byte size + 8-byte request header (api_key+api_version+
	// correlation_id+client_id), then decode the Produce request body.
	testing.expectf(t, len(l.received) > 12, "expected captured request bytes, got %d", len(l.received))
	if len(l.received) <= 12 do return

	// Skip the size prefix (4) + api_key (2) + api_version (2) +
	// correlation_id (4) = 12 bytes; then read the NULLABLE_STRING
	// client_id and continue into the Produce body.
	r := proto.wire_reader_make(l.received[12:])
	_, _, sr_err := proto.read_string(&r)
	testing.expectf(t, sr_err == .None, "client_id read: %v", sr_err)

	req, derr2 := produce.decode_request(&r, 3, context.temp_allocator)
	defer produce.request_destroy(&req, context.temp_allocator)
	testing.expectf(t, derr2 == .None, "decode_request: %v", derr2)

	testing.expectf(t, len(req.topics) == 1, "got %d topics, want 1", len(req.topics))
	if len(req.topics) != 1 do return
	got_partitions := req.topics[0].partitions
	testing.expectf(t, len(got_partitions) == 3, "got %d partition groups, want 3", len(got_partitions))

	seen := [3]bool{}
	for &p in got_partitions {
		if p.partition >= 0 && p.partition < 3 {
			seen[p.partition] = true
		}
	}
	testing.expect(t, seen[0] && seen[1] && seen[2], "round-robin did not cover partitions 0, 1, 2")
}
