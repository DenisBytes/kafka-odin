package initproducerid

import "core:testing"
import proto ".."

@(test)
test_initproducerid_request_idempotent :: proc(t: ^testing.T) {
	req := Request{transactional_id_is_null = true, transaction_timeout_ms = 60000}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.transactional_id_is_null && got.transaction_timeout_ms == 60000, "fields")
}

@(test)
test_initproducerid_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{producer_id = 12345, producer_epoch = 7}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.producer_id == 12345 && got.producer_epoch == 7, "fields")
}
