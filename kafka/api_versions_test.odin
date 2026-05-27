package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/apiversions"

@(test)
test_conn_api_versions :: proc(t: ^testing.T) {
	// Build a synthetic ApiVersions v0 response body that the listener
	// will echo back to the client.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	expected := apiversions.Response {
		error_code = 0,
		api_keys = []apiversions.Api_Key_Response {
			{api_key = i16(proto.Api_Key.Produce),     min_version = 0, max_version = 9},
			{api_key = i16(proto.Api_Key.Fetch),       min_version = 0, max_version = 11},
			{api_key = i16(proto.Api_Key.Metadata),    min_version = 0, max_version = 9},
			{api_key = i16(proto.Api_Key.Api_Versions), min_version = 0, max_version = 2},
		},
	}
	eerr := apiversions.encode_response(&body_writer, &expected, 0)
	testing.expectf(t, eerr == .None, "encode_response: %v", eerr)

	body_bytes := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	versions, err := conn_api_versions(c)
	defer delete(versions)
	testing.expectf(t, err == nil, "conn_api_versions returned %v", err)
	testing.expectf(t, len(versions) == 4, "got %d versions, want 4", len(versions))
	if len(versions) >= 4 {
		testing.expectf(t, versions[0].api_key == .Produce && versions[0].max_version == 9,
			"versions[0]: %v", versions[0])
		testing.expectf(t, versions[3].api_key == .Api_Versions && versions[3].max_version == 2,
			"versions[3]: %v", versions[3])
	}
}

@(test)
test_conn_api_versions_broker_error :: proc(t: ^testing.T) {
	// A broker that returns a non-zero error_code must surface as Error.
	body_writer := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&body_writer)

	resp := apiversions.Response{
		error_code = i16(Error.Unsupported_Version),
		api_keys   = nil,
	}
	_ = apiversions.encode_response(&body_writer, &resp, 0)

	body_bytes := make([]u8, len(proto.wire_writer_bytes(&body_writer)))
	defer delete(body_bytes)
	copy(body_bytes, proto.wire_writer_bytes(&body_writer))

	l := loopback_listener_make(body_bytes)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	versions, err := conn_api_versions(c)
	defer delete(versions)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Unsupported_Version, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}
