// Package heartbeat implements the Kafka Heartbeat request and response
// types for protocol versions v0 through v3.
//
// Heartbeat is the keep-alive a group member sends to its coordinator
// during a consumer-group session. A missed heartbeat triggers a
// rebalance: the coordinator marks the member dead and reassigns its
// partitions to the remaining members.
package heartbeat

import proto ".."

// Min_Version is the lowest Heartbeat protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest Heartbeat protocol version this package
// implements. Compact/flexible v4 is deferred.
Max_Version :: i16(3)

// Request is the Heartbeat request.
Request :: struct {
	group_id:                  string,
	generation_id:             i32,
	member_id:                 string,
	group_instance_id:         string,
	group_instance_id_is_null: bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id)          > 0 do delete(req.group_id, allocator)
	if len(req.member_id)         > 0 do delete(req.member_id, allocator)
	if len(req.group_instance_id) > 0 do delete(req.group_instance_id, allocator)
	req.group_id = ""
	req.member_id = ""
	req.group_instance_id = ""
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Heartbeat
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	proto.write_i32(w, req.generation_id)
	proto.write_string(w, req.member_id) or_return
	if version >= 3 {
		proto.write_string(w, req.group_instance_id, req.group_instance_id_is_null) or_return
	}
	return .None
}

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
	gid, _ := proto.read_string_clone(r, allocator) or_return
	req.group_id = gid
	req.generation_id = proto.read_i32(r) or_return
	mid, _ := proto.read_string_clone(r, allocator) or_return
	req.member_id = mid
	if version >= 3 {
		gi, is_null := proto.read_string_clone(r, allocator) or_return
		req.group_instance_id = gi
		req.group_instance_id_is_null = is_null
	}
	return
}

// Response is the parsed Heartbeat response. throttle_time_ms is
// populated only on v1+.
Response :: struct {
	error_code:       i16,
	throttle_time_ms: i32,
}

response_destroy :: proc(_: ^Response, _ := context.allocator) {}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Heartbeat
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_i16(w, resp.error_code)
	return .None
}

decode_response :: proc(r: ^proto.Wire_Reader, version: i16, _ := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	resp.error_code = proto.read_i16(r) or_return
	return
}
