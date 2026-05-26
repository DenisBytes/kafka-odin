package fetch

import "core:bytes"
import "core:testing"
import proto ".."

V0  :: i16(0)
V1  :: i16(1)
V4  :: i16(4)
V5  :: i16(5)
V7  :: i16(7)
V11 :: i16(11)

@(test)
test_fetch_request_v0 :: proc(t: ^testing.T) {
	original := Request {
		replica_id    = -1,
		max_wait_time = 100,
		min_bytes     = 1,
		topics = []Request_Topic {
			{
				topic = "topic-1",
				partitions = []Request_Partition {
					{partition = 0, fetch_offset = 5, partition_max_bytes = 1024},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V0)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.replica_id == -1, "replica_id: %d", decoded.replica_id)
	testing.expectf(t, decoded.max_wait_time == 100, "max_wait_time: %d", decoded.max_wait_time)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		p := decoded.topics[0].partitions[0]
		testing.expectf(t, p.fetch_offset == 5, "fetch_offset: %d", p.fetch_offset)
		testing.expectf(t, p.partition_max_bytes == 1024, "partition_max_bytes: %d", p.partition_max_bytes)
	}
}

@(test)
test_fetch_request_v7 :: proc(t: ^testing.T) {
	// v7 adds session_id, session_epoch, and forgotten_topics.
	original := Request {
		replica_id      = -1,
		max_wait_time   = 500,
		min_bytes       = 1,
		max_bytes       = 1_000_000,
		isolation_level = 1,
		session_id      = 7,
		session_epoch   = 1,
		topics = []Request_Topic {
			{
				topic = "topic-1",
				partitions = []Request_Partition {
					{partition = 0, fetch_offset = 0, log_start_offset = 0, partition_max_bytes = 4096},
				},
			},
		},
		forgotten_topics = []Request_Forgotten_Topic {
			{topic = "topic-2", partitions = []i32{0, 1, 2}},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V7) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V7)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.isolation_level == 1, "isolation_level: %d", decoded.isolation_level)
	testing.expectf(t, decoded.session_id == 7, "session_id: %d", decoded.session_id)
	testing.expectf(t, decoded.session_epoch == 1, "session_epoch: %d", decoded.session_epoch)
	testing.expectf(t, len(decoded.forgotten_topics) == 1, "forgotten_topics len: %d", len(decoded.forgotten_topics))
	if len(decoded.forgotten_topics) == 1 {
		testing.expectf(t, decoded.forgotten_topics[0].topic == "topic-2", "ft.topic: %q", decoded.forgotten_topics[0].topic)
		testing.expectf(t, len(decoded.forgotten_topics[0].partitions) == 3, "ft.partitions len")
	}
}

@(test)
test_fetch_request_v11_rack :: proc(t: ^testing.T) {
	original := Request {
		replica_id  = -1,
		isolation_level = 0,
		topics = []Request_Topic {
			{
				topic = "t1",
				partitions = []Request_Partition {
					{partition = 0, current_leader_epoch = 5, fetch_offset = 0, partition_max_bytes = 1024},
				},
			},
		},
		rack_id = "rack-a",
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &original, V11) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V11)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.rack_id == "rack-a", "rack_id: %q", decoded.rack_id)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expectf(t, decoded.topics[0].partitions[0].current_leader_epoch == 5, "current_leader_epoch")
	}
}

@(test)
test_fetch_response_v0 :: proc(t: ^testing.T) {
	original := Response {
		topics = []Response_Topic {
			{
				topic = "t1",
				partitions = []Response_Partition {
					{partition = 0, error_code = 0, high_watermark = 100, record_set = []u8{0xAA, 0xBB}},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V0)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		p := decoded.topics[0].partitions[0]
		testing.expectf(t, p.high_watermark == 100, "high_watermark: %d", p.high_watermark)
		testing.expect(t, bytes.equal(p.record_set, []u8{0xAA, 0xBB}), "record_set")
	}
}

@(test)
test_fetch_response_v4_aborted_transactions :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms = 10,
		topics = []Response_Topic {
			{
				topic = "t1",
				partitions = []Response_Partition {
					{
						partition          = 0,
						high_watermark     = 50,
						last_stable_offset = 48,
						aborted_transactions = []Response_Transaction {
							{producer_id = 1234, first_offset = 30},
							{producer_id = 5678, first_offset = 40},
						},
						record_set = []u8{0xCD},
					},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V4) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V4)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		p := decoded.topics[0].partitions[0]
		testing.expectf(t, p.last_stable_offset == 48, "last_stable_offset: %d", p.last_stable_offset)
		testing.expectf(t, len(p.aborted_transactions) == 2, "aborted_transactions len: %d", len(p.aborted_transactions))
		if len(p.aborted_transactions) == 2 {
			testing.expectf(t, p.aborted_transactions[0].producer_id == 1234, "tx[0].producer_id")
			testing.expectf(t, p.aborted_transactions[1].first_offset == 40, "tx[1].first_offset")
		}
	}
}

@(test)
test_fetch_response_v11_preferred_replica :: proc(t: ^testing.T) {
	original := Response {
		throttle_time_ms = 0,
		error_code       = 0,
		session_id       = 99,
		topics = []Response_Topic {
			{
				topic = "t1",
				partitions = []Response_Partition {
					{
						partition              = 0,
						high_watermark         = 10,
						last_stable_offset     = 10,
						log_start_offset       = 0,
						preferred_read_replica = 2,
						record_set             = []u8{},
					},
				},
			},
		},
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &original, V11) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, V11)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode returned %v", derr)
	testing.expectf(t, decoded.session_id == 99, "session_id: %d", decoded.session_id)
	if len(decoded.topics) == 1 && len(decoded.topics[0].partitions) == 1 {
		testing.expectf(t, decoded.topics[0].partitions[0].preferred_read_replica == 2, "preferred_read_replica")
	}
}
