package describeacls

import "core:testing"
import proto ".."

@(test)
test_describeacls_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		filter = ACL_Filter {
			resource_type_filter = 2,
			resource_name_filter = "events",
			operation            = 3,
			permission_type      = 3,
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.filter.resource_name_filter == "events", "name filter")
}

@(test)
test_describeacls_response :: proc(t: ^testing.T) {
	resp := Response{error_message_is_null = true}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.error_code == 0, "error_code")
}
