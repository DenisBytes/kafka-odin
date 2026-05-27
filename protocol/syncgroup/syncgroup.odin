// Package syncgroup implements the Kafka SyncGroup request and response
// types for protocol versions v0 through v3.
//
// SyncGroup is the second step of a rebalance. After every member has
// completed JoinGroup, the leader assigns partitions to each member and
// submits that assignment as the SyncGroup request's Assignments. Every
// other member sends an empty SyncGroup; the coordinator routes each
// member's slice of the assignment back to them in the response.
package syncgroup

import proto ".."

// Min_Version is the lowest SyncGroup protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest SyncGroup protocol version this package
// implements. The compact/flexible v4+ variants are deferred.
Max_Version :: i16(3)

// Request_Assignment is a (member_id, opaque_assignment) tuple the group
// leader submits to the coordinator. assignment is the bytes the member
// should consume; non-leaders submit empty Assignments and let the
// coordinator route them their slice via the response.
Request_Assignment :: struct {
	member_id:  string,
	assignment: []u8,
}

// Request is the SyncGroup request.
Request :: struct {
	group_id:                  string,
	generation_id:             i32,
	member_id:                 string,
	group_instance_id:         string,
	group_instance_id_is_null: bool,
	assignments:               []Request_Assignment,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id) > 0 do delete(req.group_id, allocator)
	if len(req.member_id) > 0 do delete(req.member_id, allocator)
	if len(req.group_instance_id) > 0 do delete(req.group_instance_id, allocator)
	req.group_id = ""
	req.member_id = ""
	req.group_instance_id = ""
	for &a in req.assignments {
		if len(a.member_id) > 0 do delete(a.member_id, allocator)
		if a.assignment != nil do delete(a.assignment, allocator)
	}
	delete(req.assignments, allocator)
	req.assignments = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Sync_Group
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	proto.write_i32(w, req.generation_id)
	proto.write_string(w, req.member_id) or_return
	if version >= 3 {
		proto.write_string(w, req.group_instance_id, req.group_instance_id_is_null) or_return
	}
	proto.write_array_len(w, len(req.assignments)) or_return
	for &a in req.assignments {
		proto.write_string(w, a.member_id) or_return
		proto.write_bytes(w, a.assignment) or_return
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.assignments = make([]Request_Assignment, int(n), allocator)
		for i in 0 ..< int(n) {
			mid2, _ := proto.read_string_clone(r, allocator) or_return
			req.assignments[i].member_id = mid2
			bytes, _ := proto.read_bytes_clone(r, allocator) or_return
			req.assignments[i].assignment = bytes
		}
	}
	return
}

// Response is the parsed SyncGroup response. throttle_time_ms is
// populated only on v1+. assignment carries the bytes the coordinator
// has chosen to deliver to the calling member; the format is whatever
// the group's protocol (range, round-robin, sticky, custom) produced.
Response :: struct {
	throttle_time_ms:      i32,
	error_code:            i16,
	assignment:            []u8,
	assignment_is_null:    bool,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if resp.assignment != nil do delete(resp.assignment, allocator)
	resp.assignment = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Sync_Group
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_i16(w, resp.error_code)
	proto.write_bytes(w, resp.assignment, resp.assignment_is_null) or_return
	return .None
}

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
	a, is_null := proto.read_bytes_clone(r, allocator) or_return
	resp.assignment = a
	resp.assignment_is_null = is_null
	return
}
