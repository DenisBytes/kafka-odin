package listgroups

import "core:testing"
import proto ".."

@(test)
test_listgroups_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		groups = []Response_Group {
			{group_id = "g1", protocol_type = "consumer"},
			{group_id = "g2", protocol_type = "consumer"},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.groups) == 2 && got.groups[0].group_id == "g1", "groups")
}
