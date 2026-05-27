package createacls

import "core:testing"
import proto ".."

@(test)
test_createacls_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		creations = []Request_ACL {
			{
				resource_type         = RESOURCE_TYPE_TOPIC,
				resource_name         = "events",
				resource_pattern_type = PATTERN_TYPE_LITERAL,
				principal             = "User:alice",
				host                  = "*",
				operation             = OPERATION_READ,
				permission_type       = PERMISSION_ALLOW,
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.creations) == 1 {
		testing.expect(t, got.creations[0].principal == "User:alice", "principal")
	}
}

@(test)
test_createacls_response :: proc(t: ^testing.T) {
	resp := Response {
		results = []Response_ACL{{error_message_is_null = true}},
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
