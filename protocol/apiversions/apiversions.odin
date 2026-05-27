// Package apiversions implements the Kafka ApiVersions request and response
// types for protocol versions v0 through v2.
//
// ApiVersions is the first request a client sends to a broker. It returns the
// list of API keys the broker supports and, for each, the minimum and maximum
// versions of the request/response wire format the broker speaks. Clients use
// this to negotiate the highest mutually supported version of every API.
package apiversions

import proto ".."

// Min_Version is the lowest ApiVersions protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest ApiVersions protocol version this package
// implements. v3 introduced KIP-482 flexible encoding plus the
// client-software identity payload Kafka 4.x brokers log.
Max_Version :: i16(3)

// FLEXIBLE_MIN_VERSION is the lowest version using KIP-482 flexible
// encoding (compact strings, compact arrays, tagged-field trailers).
FLEXIBLE_MIN_VERSION :: i16(3)

// Request is the ApiVersions request. v0-v2 have an empty body; v3
// adds the client_software_name and client_software_version fields.
// Both default to empty when unset.
Request :: struct {
	client_software_name:    string,
	client_software_version: string,
}

// request_api_key returns the Kafka API key (ApiVersions) for use in
// request headers.
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Api_Versions
}

// encode_request writes the wire body of an ApiVersions request to w.
// v0-v2 carry an empty body; v3 emits the client-software identity
// pair as compact strings followed by the empty tagged-fields trailer.
encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	if version >= FLEXIBLE_MIN_VERSION {
		proto.write_compact_string(w, req.client_software_name)
		proto.write_compact_string(w, req.client_software_version)
		proto.write_empty_tagged_fields(w)
	}
	return .None
}

// decode_request reads an ApiVersions request body from r. v0-v2 leave
// the reader at its initial position; v3 consumes the compact-string
// identity pair plus the tagged-fields trailer.
decode_request :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	if version >= FLEXIBLE_MIN_VERSION {
		name, _, nerr := proto.read_compact_string(r)
		if nerr != .None {
			err = nerr
			return
		}
		ver, _, verr := proto.read_compact_string(r)
		if verr != .None {
			err = verr
			return
		}
		if len(name) > 0 {
			req.client_software_name = clone_string(name, allocator)
		}
		if len(ver) > 0 {
			req.client_software_version = clone_string(ver, allocator)
		}
		if terr := proto.read_tagged_fields(r); terr != .None {
			err = terr
			return
		}
	}
	return
}

@(private)
clone_string :: proc(s: string, allocator := context.allocator) -> string {
	if len(s) == 0 {
		return ""
	}
	buf := make([]u8, len(s), allocator)
	copy(buf, transmute([]u8)s)
	return string(buf)
}

// Api_Key_Response describes a single (api_key, version_range) tuple in the
// ApiVersions response array.
Api_Key_Response :: struct {
	api_key:     i16,
	min_version: i16,
	max_version: i16,
}

// Response is the parsed ApiVersions response. throttle_time_ms is only
// populated for v1 and above; it remains zero on v0.
Response :: struct {
	error_code:       i16,
	api_keys:         []Api_Key_Response,
	throttle_time_ms: i32,
}

// response_destroy releases the api_keys slice allocated by decode_response.
response_destroy :: proc(r: ^Response, allocator := context.allocator) {
	delete(r.api_keys, allocator)
	r.api_keys = nil
}

// request_destroy releases the v3 client_software_* strings if they
// were decoded by decode_request. Safe to call on a partially populated
// or v0-v2 Request: empty strings are skipped.
request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.client_software_name)    > 0 do delete(req.client_software_name, allocator)
	if len(req.client_software_version) > 0 do delete(req.client_software_version, allocator)
	req.client_software_name = ""
	req.client_software_version = ""
}

// response_api_key returns the Kafka API key (ApiVersions) for use in
// response headers.
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Api_Versions
}

// encode_response writes the wire body of an ApiVersions response to w
// according to the requested protocol version.
encode_response :: proc(w: ^proto.Wire_Writer, r: ^Response, version: i16) -> proto.Wire_Error {
	flexible := version >= FLEXIBLE_MIN_VERSION
	proto.write_i16(w, r.error_code)
	if flexible {
		proto.write_compact_array_len(w, len(r.api_keys))
	} else {
		proto.write_array_len(w, len(r.api_keys)) or_return
	}
	for entry in r.api_keys {
		proto.write_i16(w, entry.api_key)
		proto.write_i16(w, entry.min_version)
		proto.write_i16(w, entry.max_version)
		if flexible {
			proto.write_empty_tagged_fields(w)
		}
	}
	if version >= 1 {
		proto.write_i32(w, r.throttle_time_ms)
	}
	if flexible {
		proto.write_empty_tagged_fields(w)
	}
	return .None
}

// decode_response reads an ApiVersions response body from r according to the
// negotiated protocol version. The returned Response owns its api_keys slice;
// call response_destroy to release it. On any non-.None error the partial
// allocations are released and the returned Response is reset to its zero
// value so the caller never inherits an undelivered response.
decode_response :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp, err = decode_response_internal(r, version, allocator)
	if err != .None {
		response_destroy(&resp, allocator)
		resp = {}
	}
	return
}

@(private)
decode_response_internal :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	flexible := version >= FLEXIBLE_MIN_VERSION
	resp.error_code = proto.read_i16(r) or_return

	n: i32
	if flexible {
		nn, _ := proto.read_compact_array_len(r) or_return
		n = nn
	} else {
		nn, _ := proto.read_array_len(r) or_return
		n = nn
	}
	if n > 0 {
		resp.api_keys = make([]Api_Key_Response, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.api_keys[i].api_key     = proto.read_i16(r) or_return
			resp.api_keys[i].min_version = proto.read_i16(r) or_return
			resp.api_keys[i].max_version = proto.read_i16(r) or_return
			if flexible {
				proto.read_tagged_fields(r) or_return
			}
		}
	}
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	if flexible {
		proto.read_tagged_fields(r) or_return
	}
	return
}
