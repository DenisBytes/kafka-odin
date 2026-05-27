package deletetopics

import "core:testing"
import proto ".."

@(test)
test_deletetopics_roundtrip :: proc(t: ^testing.T) {
	req := Request{topic_names = []string{"events", "alerts"}, timeout_ms = 5000}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.topic_names) == 2 && got.topic_names[0] == "events", "topic_names")
}

@(test)
test_deletetopics_response :: proc(t: ^testing.T) {
	resp := Response{responses = []Response_Topic{{name = "events", error_code = 0}}}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.responses) == 1, "responses")
}
