// Package listgroups implements the Kafka ListGroups request and
// response types for protocol versions v0 through v2.
//
// ListGroups returns every consumer group the contacted broker
// coordinates. A complete cluster-wide listing fans out across every
// broker; that fan-out and merge logic lives at a higher level than
// this package, which is concerned only with the wire format of a
// single broker round-trip.
package listgroups

import proto ".."

// Min_Version is the lowest ListGroups protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest ListGroups protocol version this package
// implements.
Max_Version :: i16(2)

// Request is the ListGroups request. The wire body is empty across
// v0-v2; the type exists only so callers can refer to it by name.
Request :: struct {}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .List_Groups
}

encode_request :: proc(_: ^proto.Wire_Writer, _: ^Request, _: i16) -> proto.Wire_Error {
	return .None
}

decode_request :: proc(_: ^proto.Wire_Reader, _: i16) -> (req: Request, err: proto.Wire_Error) {
	return
}

Response_Group :: struct {
	group_id:      string,
	protocol_type: string,
}

Response :: struct {
	throttle_time_ms: i32,
	error_code:       i16,
	groups:           []Response_Group,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &g in resp.groups {
		if len(g.group_id)      > 0 do delete(g.group_id, allocator)
		if len(g.protocol_type) > 0 do delete(g.protocol_type, allocator)
	}
	delete(resp.groups, allocator)
	resp.groups = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .List_Groups
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_i16(w, resp.error_code)
	proto.write_array_len(w, len(resp.groups)) or_return
	for &g in resp.groups {
		proto.write_string(w, g.group_id) or_return
		proto.write_string(w, g.protocol_type) or_return
	}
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.groups = make([]Response_Group, int(n), allocator)
		for i in 0 ..< int(n) {
			gid, _ := proto.read_string_clone(r, allocator) or_return
			resp.groups[i].group_id = gid
			pt, _ := proto.read_string_clone(r, allocator) or_return
			resp.groups[i].protocol_type = pt
		}
	}
	return
}
