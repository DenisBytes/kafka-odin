package kafka

import "core:bytes"
import "core:net"
import "core:testing"
import "core:time"

import proto "../protocol"
import "../protocol/fetch"

@(test)
test_reader_reads_two_messages :: proc(t: ^testing.T) {
	// Build a v2 RecordBatch with two records.
	now_kafka := proto.time_to_kafka(time.now())
	batch := proto.Record_Batch {
		base_offset            = 42,
		partition_leader_epoch = -1,
		producer_id            = -1,
		producer_epoch         = -1,
		base_sequence          = -1,
		first_timestamp        = now_kafka,
		records = []proto.Record {
			{offset = 42, time = proto.kafka_to_time(now_kafka), key = transmute([]u8)string("k1"), value = transmute([]u8)string("v1")},
			{offset = 43, time = proto.kafka_to_time(now_kafka), key = transmute([]u8)string("k2"), value = transmute([]u8)string("v2")},
		},
	}
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	testing.expect(t, proto.encode_record_batch_v2(&bw, &batch) == .None, "encode batch")

	// Build a Fetch v5 response wrapping that batch.
	fw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&fw)
	rs := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(rs)
	copy(rs, proto.wire_writer_bytes(&bw))
	expected := fetch.Response {
		topics = []fetch.Response_Topic {
			{
				topic = "events",
				partitions = []fetch.Response_Partition {
					{partition = 0, error_code = 0, high_watermark = 100, last_stable_offset = 100, log_start_offset = 0, record_set = rs},
				},
			},
		},
	}
	_ = fetch.encode_response(&fw, &expected, 5)
	body_bytes := make([]u8, len(proto.wire_writer_bytes(&fw)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&fw))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	r := reader_make(c, "events", 0, 42)
	defer reader_destroy(r)

	m1, e1 := reader_read_message(r)
	testing.expectf(t, e1 == nil, "read 1: %v", e1)
	testing.expect(t, bytes.equal(m1.key, transmute([]u8)string("k1")), "m1.key")
	testing.expect(t, bytes.equal(m1.value, transmute([]u8)string("v1")), "m1.value")
	testing.expectf(t, m1.offset == 42, "m1.offset=%d", m1.offset)
	testing.expectf(t, m1.high_water_mark == 100, "m1.high_water_mark=%d", m1.high_water_mark)

	m2, e2 := reader_read_message(r)
	testing.expectf(t, e2 == nil, "read 2: %v", e2)
	testing.expectf(t, m2.offset == 43, "m2.offset=%d", m2.offset)
	testing.expect(t, bytes.equal(m2.value, transmute([]u8)string("v2")), "m2.value")

	testing.expectf(t, reader_offset(r) == 44, "reader_offset=%d, want 44", reader_offset(r))
}

@(test)
test_reader_no_messages_returns_sentinel :: proc(t: ^testing.T) {
	// Empty Fetch v5 response: one partition with no record_set.
	fw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&fw)
	expected := fetch.Response {
		topics = []fetch.Response_Topic {
			{
				topic = "events",
				partitions = []fetch.Response_Partition {
					{partition = 0, error_code = 0, high_watermark = 7, record_set_is_null = true},
				},
			},
		},
	}
	_ = fetch.encode_response(&fw, &expected, 5)
	body_bytes := make([]u8, len(proto.wire_writer_bytes(&fw)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&fw))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	r := reader_make(c, "events", 0, 0)
	defer reader_destroy(r)

	_, err := reader_read_message(r)
	switch e in err {
	case Reader_Error:
		testing.expectf(t, e == .No_Messages, "got Reader_Error.%v", e)
	case Error, Net_Error, proto.Wire_Error:
		testing.expectf(t, false, "expected Reader_Error, got %v", err)
	}
	testing.expectf(t, reader_high_watermark(r) == 7, "high_watermark=%d", reader_high_watermark(r))
}

@(test)
test_reader_offset_out_of_range :: proc(t: ^testing.T) {
	fw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&fw)
	expected := fetch.Response {
		topics = []fetch.Response_Topic {
			{
				topic = "events",
				partitions = []fetch.Response_Partition {
					{
						partition          = 0,
						error_code         = i16(Error.Offset_Out_Of_Range),
						high_watermark     = -1,
						record_set_is_null = true,
					},
				},
			},
		},
	}
	_ = fetch.encode_response(&fw, &expected, 5)
	body_bytes := make([]u8, len(proto.wire_writer_bytes(&fw)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&fw))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	r := reader_make(c, "events", 0, 999999)
	defer reader_destroy(r)

	_, err := reader_read_message(r)
	switch e in err {
	case Reader_Error:
		testing.expectf(t, e == .Offset_Out_Of_Range, "got Reader_Error.%v", e)
	case Error, Net_Error, proto.Wire_Error:
		testing.expectf(t, false, "expected Reader_Error.Offset_Out_Of_Range, got %v", err)
	}
}
