package saslauthenticate

import "core:bytes"
import "core:testing"
import proto ".."

@(test)
test_saslauthenticate_roundtrip :: proc(t: ^testing.T) {
	req := Request{auth_bytes = []u8{0x00, 'u', 0x00, 'p'}}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, bytes.equal(got.auth_bytes, []u8{0x00, 'u', 0x00, 'p'}), "auth_bytes")
}

@(test)
test_saslauthenticate_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{error_code = 0, error_message_is_null = true, auth_bytes = []u8{0xCA, 0xFE}, session_lifetime_ms = 30000}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.session_lifetime_ms == 30000 && bytes.equal(got.auth_bytes, []u8{0xCA, 0xFE}), "fields")
}
