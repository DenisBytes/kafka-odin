package createpartitions

import "core:testing"
import proto ".."

@(test)
test_createpartitions_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		topics = []Request_Topic {
			{name = "events", count = 6, assignments_is_null = true},
		},
		timeout_ms = 5000,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.topics) == 1 && got.topics[0].count == 6, "fields")
}

@(test)
test_createpartitions_response :: proc(t: ^testing.T) {
	resp := Response {
		results = []Response_Result{{name = "events", error_message_is_null = true}},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.results) == 1, "results")
}
