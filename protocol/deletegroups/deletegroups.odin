// Package deletegroups implements the Kafka DeleteGroups request and
// response types for protocol versions v0 through v1.
//
// DeleteGroups permanently removes one or more consumer groups from the
// coordinator. The group must be in the Empty state; otherwise the
// coordinator returns Non_Empty_Group on the per-group response.
// The call must be directed at each group's coordinator (the same
// coordinator FindCoordinator names for that group).
package deletegroups

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

Request :: struct {
	group_ids: []string,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for s in req.group_ids {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(req.group_ids, allocator)
	req.group_ids = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Delete_Groups
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.group_ids)) or_return
	for s in req.group_ids {
		proto.write_string(w, s) or_return
	}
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.group_ids = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(r, allocator) or_return
			req.group_ids[i] = s
		}
	}
	return
}

Response_Group :: struct {
	group_id:   string,
	error_code: i16,
}

Response :: struct {
	throttle_time_ms: i32,
	responses:        []Response_Group,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.responses {
		if len(r.group_id) > 0 do delete(r.group_id, allocator)
	}
	delete(resp.responses, allocator)
	resp.responses = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Delete_Groups
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.responses)) or_return
	for &r in resp.responses {
		proto.write_string(w, r.group_id) or_return
		proto.write_i16(w, r.error_code)
	}
	return .None
}

decode_response :: proc(r: ^proto.Wire_Reader, _: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp, err = decode_response_internal(r, allocator)
	if err != .None {
		response_destroy(&resp, allocator)
		resp = {}
	}
	return
}

@(private)
decode_response_internal :: proc(r: ^proto.Wire_Reader, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.responses = make([]Response_Group, int(n), allocator)
		for i in 0 ..< int(n) {
			gid, _ := proto.read_string_clone(r, allocator) or_return
			resp.responses[i].group_id = gid
			resp.responses[i].error_code = proto.read_i16(r) or_return
		}
	}
	return
}
