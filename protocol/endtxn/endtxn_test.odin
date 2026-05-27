package endtxn

import "core:testing"
import proto ".."

@(test)
test_endtxn_commit_roundtrip :: proc(t: ^testing.T) {
	req := Request{transactional_id = "txn-1", producer_id = 100, producer_epoch = 3, committed = true}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.committed && got.producer_id == 100, "fields")
}

@(test)
test_endtxn_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{error_code = 0}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.error_code == 0, "error_code")
}
