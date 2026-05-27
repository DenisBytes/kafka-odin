package txnoffsetcommit

import "core:testing"
import proto ".."

@(test)
test_txnoffsetcommit_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		transactional_id = "txn",
		group_id         = "g",
		producer_id      = 1,
		producer_epoch   = 0,
		topics = []Request_Topic {
			{
				name = "events",
				partitions = []Request_Partition {
					{partition = 0, committed_offset = 50, committed_metadata_is_null = true},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.topics) == 1 && len(got.topics[0].partitions) == 1 {
		testing.expect(t, got.topics[0].partitions[0].committed_offset == 50, "offset")
	} else {
		testing.expectf(t, false, "wrong shape: %v", got)
	}
}
