package addpartitionstotxn

import "core:testing"
import proto ".."

@(test)
test_addpartitionstotxn_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		transactional_id = "txn",
		producer_id      = 1,
		producer_epoch   = 0,
		topics = []Request_Topic {
			{name = "events", partitions = []i32{0, 1, 2}},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.topics) == 1 && len(got.topics[0].partitions) == 3, "topics")
}
