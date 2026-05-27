// Package findcoordinator implements the Kafka FindCoordinator request and
// response types for protocol versions v0 through v2.
//
// FindCoordinator is the first step in joining a consumer group or starting
// a transactional producer: given a coordinator key (the group id or
// transactional id) the broker returns the network address of the broker
// that owns that key's coordinator state. The client then directs every
// subsequent JoinGroup, SyncGroup, Heartbeat, OffsetCommit, OffsetFetch,
// LeaveGroup, and end-of-transaction RPC at that coordinator.
package findcoordinator

import proto ".."

// Min_Version is the lowest FindCoordinator protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest FindCoordinator protocol version this package
// implements.
Max_Version :: i16(2)

// COORDINATOR_TYPE_GROUP identifies a consumer-group coordinator lookup.
COORDINATOR_TYPE_GROUP :: i8(0)

// COORDINATOR_TYPE_TRANSACTION identifies a transactional-producer
// coordinator lookup.
COORDINATOR_TYPE_TRANSACTION :: i8(1)

// Request is the FindCoordinator request.
//
// key is either a consumer group id or a transactional id, depending on
// key_type. key_type is honored on v1+; on v0 every request is treated
// as a group coordinator lookup.
Request :: struct {
	key:      string,
	key_type: i8,
}

// request_destroy releases the key string if it was decoded from the wire
// (and therefore owned by the Request). It is safe to call on a
// partially-populated Request.
request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.key) > 0 do delete(req.key, allocator)
	req.key = ""
}

// request_api_key returns the Kafka API key (FindCoordinator).
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Find_Coordinator
}

// encode_request writes a FindCoordinator request body to w according to
// version.
encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.key) or_return
	if version >= 1 {
		proto.write_i8(w, req.key_type)
	}
	return .None
}

// decode_request reads a FindCoordinator request body from r according to
// version. The returned Request owns the key string; call
// request_destroy to release it. On any non-.None error the partial
// allocations are released and the returned Request is reset to its zero
// value so the caller never inherits an undelivered request.
decode_request :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	req, err = decode_request_internal(r, version, allocator)
	if err != .None {
		request_destroy(&req, allocator)
		req = {}
	}
	return
}

@(private)
decode_request_internal :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	key, _ := proto.read_string_clone(r, allocator) or_return
	req.key = key
	if version >= 1 {
		req.key_type = proto.read_i8(r) or_return
	}
	return
}

// Response is the parsed FindCoordinator response. throttle_time_ms and
// error_message are populated on v1+; node_id, host, port carry the
// coordinator's network address on every version.
Response :: struct {
	throttle_time_ms:      i32,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	node_id:               i32,
	host:                  string,
	port:                  i32,
}

// response_destroy releases every string the response owns. It is safe
// to call on a partially-populated Response.
response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.error_message) > 0 do delete(resp.error_message, allocator)
	resp.error_message = ""
	if len(resp.host) > 0 do delete(resp.host, allocator)
	resp.host = ""
}

// response_api_key returns the Kafka API key (FindCoordinator).
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Find_Coordinator
}

// encode_response writes a FindCoordinator response body to w according
// to version.
encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_i16(w, resp.error_code)
	if version >= 1 {
		proto.write_string(w, resp.error_message, resp.error_message_is_null) or_return
	}
	proto.write_i32(w, resp.node_id)
	proto.write_string(w, resp.host) or_return
	proto.write_i32(w, resp.port)
	return .None
}

// decode_response reads a FindCoordinator response body from r according
// to version. The returned Response owns its string fields; call
// response_destroy to release them. On any non-.None error the partial
// allocations are released and the returned Response is reset to its
// zero value so the caller never inherits an undelivered response.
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
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	resp.error_code = proto.read_i16(r) or_return
	if version >= 1 {
		msg, is_null := proto.read_string_clone(r, allocator) or_return
		resp.error_message = msg
		resp.error_message_is_null = is_null
	}
	resp.node_id = proto.read_i32(r) or_return
	host, _ := proto.read_string_clone(r, allocator) or_return
	resp.host = host
	resp.port = proto.read_i32(r) or_return
	return
}
