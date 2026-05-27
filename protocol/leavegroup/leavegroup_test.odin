package leavegroup

import "core:testing"
import proto ".."

@(test)
test_leavegroup_roundtrip :: proc(t: ^testing.T) {
	req := Request{group_id = "g", member_id = "m"}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.group_id == "g" && got.member_id == "m", "fields")
}

@(test)
test_leavegroup_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{throttle_time_ms = 0, error_code = 0}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.error_code == 0, "error_code")
}
