package offsetfetch

import "core:testing"
import proto ".."

@(test)
test_offsetfetch_request_specific_topics :: proc(t: ^testing.T) {
	req := Request {
		group_id = "g",
		topics = []Request_Topic {
			{name = "events", partition_indexes = []i32{0, 1, 2}},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.topics) == 1 && len(got.topics[0].partition_indexes) == 3, "shape")
}

@(test)
test_offsetfetch_request_all_topics :: proc(t: ^testing.T) {
	req := Request{group_id = "g", topics_is_null = true}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 2) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 2)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.topics_is_null, "topics_is_null")
}

@(test)
test_offsetfetch_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		topics = []Response_Topic {
			{
				name = "events",
				partitions = []Response_Partition {
					{partition_index = 0, committed_offset = 50, metadata_is_null = true, error_code = 0},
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
	if len(got.topics) == 1 && len(got.topics[0].partitions) == 1 {
		testing.expect(t, got.topics[0].partitions[0].committed_offset == 50, "offset")
	} else {
		testing.expectf(t, false, "wrong shape: %v", got)
	}
}
