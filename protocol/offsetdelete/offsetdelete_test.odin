package offsetdelete

import "core:testing"
import proto ".."

@(test)
test_offsetdelete_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		group_id = "g",
		topics = []Request_Topic {
			{
				name = "events",
				partitions = []Request_Partition{{partition_index = 0}, {partition_index = 1}},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.group_id == "g" && len(got.topics) == 1, "fields")
}

@(test)
test_offsetdelete_response :: proc(t: ^testing.T) {
	resp := Response {
		topics = []Response_Topic {
			{name = "events", partitions = []Response_Partition{{partition_index = 0, error_code = 0}}},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.topics) == 1, "topics")
}
