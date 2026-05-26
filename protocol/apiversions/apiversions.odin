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
// implements.
Max_Version :: i16(2)

// Request is the ApiVersions request. The wire body is empty across v0-v2;
// the type exists only so callers can refer to it by name.
Request :: struct {}

// request_api_key returns the Kafka API key (ApiVersions) for use in
// request headers.
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Api_Versions
}

// encode_request writes the wire body of an ApiVersions request to w. Across
// v0-v2 the body is empty and nothing is written.
encode_request :: proc(w: ^proto.Wire_Writer, _: ^Request, version: i16) -> proto.Wire_Error {
	_ = w
	_ = version
	return .None
}

// decode_request reads an ApiVersions request body from r. Across v0-v2 the
// body is empty so the reader is left untouched.
decode_request :: proc(r: ^proto.Wire_Reader, version: i16) -> (req: Request, err: proto.Wire_Error) {
	_ = r
	_ = version
	return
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

// response_api_key returns the Kafka API key (ApiVersions) for use in
// response headers.
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Api_Versions
}

// encode_response writes the wire body of an ApiVersions response to w
// according to the requested protocol version.
encode_response :: proc(w: ^proto.Wire_Writer, r: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i16(w, r.error_code)
	proto.write_array_len(w, len(r.api_keys)) or_return
	for entry in r.api_keys {
		proto.write_i16(w, entry.api_key)
		proto.write_i16(w, entry.min_version)
		proto.write_i16(w, entry.max_version)
	}
	if version >= 1 {
		proto.write_i32(w, r.throttle_time_ms)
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
	resp.error_code = proto.read_i16(r) or_return
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.api_keys = make([]Api_Key_Response, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.api_keys[i].api_key     = proto.read_i16(r) or_return
			resp.api_keys[i].min_version = proto.read_i16(r) or_return
			resp.api_keys[i].max_version = proto.read_i16(r) or_return
		}
	}
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	return
}
