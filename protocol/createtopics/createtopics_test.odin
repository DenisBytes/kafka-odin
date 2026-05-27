package createtopics

import "core:testing"
import proto ".."

@(test)
test_createtopics_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		timeout_ms = 5000,
		topics = []Request_Topic {
			{
				name               = "events",
				num_partitions     = 3,
				replication_factor = 2,
				configs = []Request_Config {
					{name = "retention.ms", value = "604800000"},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 2) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 2)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.topics) == 1 {
		testing.expect(t, got.topics[0].name == "events", "name")
		testing.expect(t, got.topics[0].num_partitions == 3, "num_partitions")
	}
}

@(test)
test_createtopics_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		topics = []Response_Topic {
			{name = "events", error_code = 0, error_message_is_null = true},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 2) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 2)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.topics) == 1 {
		testing.expect(t, got.topics[0].name == "events", "topic name")
	}
}
