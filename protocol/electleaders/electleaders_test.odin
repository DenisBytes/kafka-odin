package electleaders

import "core:testing"
import proto ".."

@(test)
test_electleaders_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		election_type = ELECTION_TYPE_PREFERRED,
		topic_partitions = []Request_Topic_Partitions {
			{topic = "events", partition_ids = []i32{0, 1, 2}},
		},
		timeout_ms = 5000,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.topic_partitions) == 1 {
		testing.expect(t, len(got.topic_partitions[0].partition_ids) == 3, "partitions")
	}
}

@(test)
test_electleaders_response :: proc(t: ^testing.T) {
	resp := Response {
		replica_election_results = []Response_Replica_Election_Result {
			{
				topic = "events",
				partition_results = []Response_Partition_Result {
					{partition_id = 0, error_message_is_null = true},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.replica_election_results) == 1, "results")
}
