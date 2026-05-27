package alterconfigs

import "core:testing"
import proto ".."

@(test)
test_alterconfigs_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		validate_only = false,
		resources = []Request_Resource {
			{
				resource_type = RESOURCE_TYPE_TOPIC,
				resource_name = "events",
				configs = []Request_Config {
					{name = "retention.ms", value = "86400000"},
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
	if len(got.resources) == 1 && len(got.resources[0].configs) == 1 {
		testing.expect(t, got.resources[0].configs[0].name == "retention.ms", "config name")
	} else {
		testing.expectf(t, false, "wrong shape: %v", got)
	}
}

@(test)
test_alterconfigs_response :: proc(t: ^testing.T) {
	resp := Response {
		responses = []Response_Resource {
			{
				error_message_is_null = true,
				resource_type         = RESOURCE_TYPE_TOPIC,
				resource_name         = "events",
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 0) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 0)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, len(got.responses) == 1, "responses")
}
