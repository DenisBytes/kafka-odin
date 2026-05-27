package offsetcommit

import "core:testing"
import proto ".."

@(test)
test_offsetcommit_request_v3_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		group_id      = "g",
		generation_id = 42,
		member_id     = "m",
		topics = []Request_Topic {
			{
				name = "events",
				partitions = []Request_Partition {
					{partition_index = 0, committed_offset = 100, metadata_is_null = true},
					{partition_index = 1, committed_offset = 200, metadata_is_null = true},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 3) == .None, "encode v3")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 3)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode v3")
	testing.expect(t, got.generation_id == 42, "generation_id")
	if len(got.topics) == 1 && len(got.topics[0].partitions) == 2 {
		testing.expect(t, got.topics[0].partitions[1].committed_offset == 200, "p1.offset")
	} else {
		testing.expectf(t, false, "wrong topic/partition shape: %v", got)
	}
}

@(test)
test_offsetcommit_response_v3_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		topics = []Response_Topic {
			{
				name = "events",
				partitions = []Response_Partition {
					{partition_index = 0, error_code = 0},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 3) == .None, "encode v3")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 3)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode v3")
	testing.expect(t, len(got.topics) == 1, "topics")
}
