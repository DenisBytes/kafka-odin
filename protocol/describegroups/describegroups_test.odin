package describegroups

import "core:testing"
import proto ".."

@(test)
test_describegroups_roundtrip :: proc(t: ^testing.T) {
	req := Request{groups = []string{"g1", "g2"}}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.groups) == 2 && got.groups[1] == "g2", "groups")
}

@(test)
test_describegroups_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		groups = []Response_Group {
			{
				group_id      = "g1",
				group_state   = "Stable",
				protocol_type = "consumer",
				protocol_data = "range",
				members = []Response_Group_Member {
					{member_id = "m1", client_id = "c1", client_host = "/127.0.0.1"},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.groups) == 1 && got.groups[0].group_state == "Stable", "groups")
}
