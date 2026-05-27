package addoffsetstotxn

import "core:testing"
import proto ".."

@(test)
test_addoffsetstotxn_roundtrip :: proc(t: ^testing.T) {
	req := Request{transactional_id = "txn", producer_id = 1, producer_epoch = 0, group_id = "g"}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.group_id == "g" && got.transactional_id == "txn", "fields")
}
