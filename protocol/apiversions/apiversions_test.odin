package apiversions

import "core:testing"
import proto ".."

V0 :: i16(0)
V1 :: i16(1)
V2 :: i16(2)
V3 :: i16(3)

@(test)
test_apiversions_request :: proc(t: ^testing.T) {
	// Across v0-v2 the request body is empty: encoding produces zero bytes
	// and decoding reads zero bytes.
	versions := []i16{V0, V1, V2}
	for version in versions {
		w := proto.wire_writer_make()
		defer proto.wire_writer_destroy(&w)

		req: Request
		err := encode_request(&w, &req, version)
		testing.expectf(t, err == .None, "encode_request v%d returned %v", version, err)
		testing.expectf(
			t,
			proto.wire_writer_len(&w) == 0,
			"encode_request v%d should produce 0 bytes, got %d",
			version, proto.wire_writer_len(&w),
		)

		r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
		_, derr := decode_request(&r, version)
		testing.expectf(t, derr == .None, "decode_request v%d returned %v", version, derr)
		testing.expectf(
			t,
			proto.wire_reader_done(&r),
			"decode_request v%d should consume all input",
			version,
		)
	}
}

@(test)
test_apiversions_request_v3_flexible :: proc(t: ^testing.T) {
	// v3 carries the client-software identity pair as compact strings
	// plus the empty tagged-fields trailer.
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)

	req := Request {
		client_software_name    = "kafka-odin",
		client_software_version = "0.1.0",
	}
	err := encode_request(&w, &req, V3)
	testing.expectf(t, err == .None, "encode_request v3 returned %v", err)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_request(&r, V3)
	defer request_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_request v3 returned %v", derr)
	testing.expect(t, proto.wire_reader_done(&r), "decode_request v3 should consume all input")
	testing.expectf(t, decoded.client_software_name == "kafka-odin", "got %q", decoded.client_software_name)
	testing.expectf(t, decoded.client_software_version == "0.1.0", "got %q", decoded.client_software_version)
}

@(test)
test_apiversions_response_v3_roundtrip :: proc(t: ^testing.T) {
	original := Response {
		error_code       = 0,
		throttle_time_ms = 99,
		api_keys = []Api_Key_Response {
			{api_key = 0, min_version = 0, max_version = 9},
			{api_key = 18, min_version = 0, max_version = 3},
		},
	}
	round_trip_response(t, V3, &original)
}

@(test)
test_apiversions_response_v0 :: proc(t: ^testing.T) {
	original := Response {
		error_code = 0,
		api_keys = []Api_Key_Response {
			{api_key = 0, min_version = 0, max_version = 2},
		},
	}
	round_trip_response(t, V0, &original)
}

@(test)
test_apiversions_response_v1 :: proc(t: ^testing.T) {
	original := Response {
		error_code = 0,
		api_keys = []Api_Key_Response {
			{api_key = 0, min_version = 0, max_version = 2},
		},
		throttle_time_ms = 10,
	}
	round_trip_response(t, V1, &original)
}

@(test)
test_apiversions_response_v2 :: proc(t: ^testing.T) {
	original := Response {
		error_code = 0,
		api_keys = []Api_Key_Response {
			{api_key = 0, min_version = 0, max_version = 2},
		},
		throttle_time_ms = 50,
	}
	round_trip_response(t, V2, &original)
}

@(test)
test_apiversions_response_v0_skips_throttle_time :: proc(t: ^testing.T) {
	// throttle_time_ms must not appear on the wire for v0.
	original := Response {
		error_code = 0,
		api_keys = []Api_Key_Response {
			{api_key = 1, min_version = 2, max_version = 3},
		},
		throttle_time_ms = 999, // ignored when version < 1
	}

	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	err := encode_response(&w, &original, V0)
	testing.expectf(t, err == .None, "encode_response returned %v", err)

	// Layout: error_code (i16, 2 bytes) + array len (i32, 4 bytes) +
	// one entry (3 * i16, 6 bytes). Total = 12 bytes, no throttle field.
	testing.expectf(
		t,
		proto.wire_writer_len(&w) == 12,
		"v0 wire body should be 12 bytes, got %d",
		proto.wire_writer_len(&w),
	)
}

// round_trip_response encodes original at the given version, decodes it back,
// and verifies field-by-field equality. The decoded value is destroyed before
// returning.
round_trip_response :: proc(t: ^testing.T, version: i16, original: ^Response) {
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	eerr := encode_response(&w, original, version)
	testing.expectf(t, eerr == .None, "encode_response v%d returned %v", version, eerr)

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	decoded, derr := decode_response(&r, version)
	defer response_destroy(&decoded)
	testing.expectf(t, derr == .None, "decode_response v%d returned %v", version, derr)
	testing.expectf(
		t,
		proto.wire_reader_done(&r),
		"decode_response v%d should consume all input",
		version,
	)

	testing.expectf(
		t,
		decoded.error_code == original.error_code,
		"v%d error_code: got %d, want %d",
		version, decoded.error_code, original.error_code,
	)
	testing.expectf(
		t,
		len(decoded.api_keys) == len(original.api_keys),
		"v%d api_keys length: got %d, want %d",
		version, len(decoded.api_keys), len(original.api_keys),
	)
	for i in 0 ..< len(decoded.api_keys) {
		testing.expectf(
			t,
			decoded.api_keys[i] == original.api_keys[i],
			"v%d api_keys[%d] mismatch: got %v, want %v",
			version, i, decoded.api_keys[i], original.api_keys[i],
		)
	}
	if version >= 1 {
		testing.expectf(
			t,
			decoded.throttle_time_ms == original.throttle_time_ms,
			"v%d throttle_time_ms: got %d, want %d",
			version, decoded.throttle_time_ms, original.throttle_time_ms,
		)
	} else {
		testing.expectf(
			t,
			decoded.throttle_time_ms == 0,
			"v0 throttle_time_ms should be zero, got %d",
			decoded.throttle_time_ms,
		)
	}
}
