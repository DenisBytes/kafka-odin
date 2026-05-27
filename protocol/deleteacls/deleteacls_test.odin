package deleteacls

import "core:testing"
import proto ".."

@(test)
test_deleteacls_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		filters = []Request_Filter {
			{resource_type_filter = 2, resource_name_filter = "events", operation = 3, permission_type = 3},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.filters) == 1, "filters")
}

@(test)
test_deleteacls_response :: proc(t: ^testing.T) {
	resp := Response {
		filter_results = []Filter_Result {
			{error_message_is_null = true},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.filter_results) == 1, "filter_results")
}
