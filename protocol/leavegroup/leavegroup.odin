// Package leavegroup implements the Kafka LeaveGroup request and response
// types for protocol versions v0 through v2.
//
// LeaveGroup is the clean-shutdown signal a consumer sends to its
// coordinator. Receiving it lets the coordinator skip the session-timeout
// wait and rebalance the group immediately, so attentive clients should
// call it on graceful exit.
package leavegroup

import proto ".."

// Min_Version is the lowest LeaveGroup protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest LeaveGroup protocol version this package
// implements. v3+ uses a member list and compact/flexible encoding;
// support for that lands when the high-level ConsumerGroup needs it.
Max_Version :: i16(2)

// Request is the LeaveGroup request.
Request :: struct {
	group_id:  string,
	member_id: string,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id)  > 0 do delete(req.group_id, allocator)
	if len(req.member_id) > 0 do delete(req.member_id, allocator)
	req.group_id = ""
	req.member_id = ""
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Leave_Group
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	proto.write_string(w, req.member_id) or_return
	return .None
}

decode_request :: proc(r: ^proto.Wire_Reader, _: i16, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	req, err = decode_request_internal(r, allocator)
	if err != .None {
		request_destroy(&req, allocator)
		req = {}
	}
	return
}

@(private)
decode_request_internal :: proc(r: ^proto.Wire_Reader, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	gid, _ := proto.read_string_clone(r, allocator) or_return
	req.group_id = gid
	mid, _ := proto.read_string_clone(r, allocator) or_return
	req.member_id = mid
	return
}

// Response is the parsed LeaveGroup response. throttle_time_ms is
// populated only on v1+.
Response :: struct {
	error_code:       i16,
	throttle_time_ms: i32,
}

response_destroy :: proc(_: ^Response, _ := context.allocator) {}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Leave_Group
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
