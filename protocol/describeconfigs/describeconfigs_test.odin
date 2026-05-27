package describeconfigs

import "core:testing"
import proto ".."

@(test)
test_describeconfigs_request_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		resources = []Request_Resource {
			{
				resource_type        = RESOURCE_TYPE_TOPIC,
				resource_name        = "events",
				config_names         = []string{"retention.ms", "cleanup.policy"},
				config_names_is_null = false,
			},
		},
		include_synonyms = true,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.include_synonyms, "include_synonyms")
	if len(got.resources) == 1 {
		testing.expect(t, got.resources[0].resource_name == "events", "name")
		testing.expect(t, len(got.resources[0].config_names) == 2, "config_names")
	} else {
		testing.expectf(t, false, "bad shape: %v", got)
	}
}

@(test)
test_describeconfigs_request_all_configs :: proc(t: ^testing.T) {
	// A nil/null config_names asks the broker for every config entry on
	// the resource.
	req := Request {
		resources = []Request_Resource {
			{resource_type = RESOURCE_TYPE_TOPIC, resource_name = "events", config_names_is_null = true},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 0) == .None, "encode v0")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 0)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.resources[0].config_names_is_null, "config_names_is_null")
}

@(test)
test_describeconfigs_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		resources = []Response_Resource {
			{
				error_message_is_null = true,
				resource_type         = RESOURCE_TYPE_TOPIC,
				resource_name         = "events",
				configs = []Response_Config_Entry {
					{
						name         = "retention.ms",
						value        = "604800000",
						source       = 1,
						is_sensitive = false,
					},
				},
			},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode v1")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode")
	if len(got.resources) == 1 && len(got.resources[0].configs) == 1 {
		testing.expect(t, got.resources[0].configs[0].name == "retention.ms", "config name")
		testing.expect(t, got.resources[0].configs[0].value == "604800000", "config value")
	} else {
		testing.expectf(t, false, "wrong shape: %v", got)
	}
}
