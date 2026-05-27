package deletegroups

import "core:testing"
import proto ".."

@(test)
test_deletegroups_roundtrip :: proc(t: ^testing.T) {
	req := Request{group_ids = []string{"g1", "g2"}}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.group_ids) == 2 && got.group_ids[1] == "g2", "group_ids")
}

@(test)
test_deletegroups_response :: proc(t: ^testing.T) {
	resp := Response {
		responses = []Response_Group{{group_id = "g1", error_code = 0}},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.responses) == 1, "responses")
}
