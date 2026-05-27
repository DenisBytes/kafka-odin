package saslhandshake

import "core:testing"
import proto ".."

@(test)
test_saslhandshake_roundtrip :: proc(t: ^testing.T) {
	req := Request{mechanism = MECHANISM_PLAIN}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.mechanism == MECHANISM_PLAIN, "mechanism")
}

@(test)
test_saslhandshake_response :: proc(t: ^testing.T) {
	resp := Response{error_code = 0, mechanisms = []string{MECHANISM_PLAIN, MECHANISM_SCRAM_SHA_256}}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.mechanisms) == 2 && got.mechanisms[1] == MECHANISM_SCRAM_SHA_256, "mechanisms")
}
