package syncgroup

import "core:bytes"
import "core:testing"
import proto ".."

@(test)
test_syncgroup_leader_request_roundtrip :: proc(t: ^testing.T) {
	req := Request{
		group_id      = "g",
		generation_id = 7,
		member_id     = "leader",
		assignments = []Request_Assignment {
			{member_id = "leader",   assignment = transmute([]u8)string("A0")},
			{member_id = "follower", assignment = transmute([]u8)string("F0")},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.assignments) == 2, "assignments")
	if len(got.assignments) == 2 {
		testing.expect(t, got.assignments[0].member_id == "leader",   "a0.member")
		testing.expect(t, bytes.equal(got.assignments[1].assignment, transmute([]u8)string("F0")), "a1.assignment")
	}
}

@(test)
test_syncgroup_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{assignment = transmute([]u8)string("payload")}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, bytes.equal(got.assignment, transmute([]u8)string("payload")), "assignment")
}
