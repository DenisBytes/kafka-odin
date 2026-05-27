// Package describegroups implements the Kafka DescribeGroups request and
// response types for protocol versions v0 through v4.
//
// DescribeGroups returns the membership and state of one or more
// consumer groups. v3 adds the include_authorized_operations flag and
// the corresponding response field; the compact-encoded v5 is deferred.
package describegroups

import proto ".."

// Min_Version is the lowest DescribeGroups protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest DescribeGroups protocol version this package
// implements.
Max_Version :: i16(4)

Request :: struct {
	groups:                          []string,
	include_authorized_operations:   bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for s in req.groups {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(req.groups, allocator)
	req.groups = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Describe_Groups
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.groups)) or_return
	for s in req.groups {
		proto.write_string(w, s) or_return
	}
	if version >= 3 {
		proto.write_bool(w, req.include_authorized_operations)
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.groups = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(r, allocator) or_return
			req.groups[i] = s
		}
	}
	if version >= 3 {
		req.include_authorized_operations = proto.read_bool(r) or_return
	}
	return
}

Response_Group_Member :: struct {
	member_id:                 string,
	group_instance_id:         string,
	group_instance_id_is_null: bool,
	client_id:                 string,
	client_host:               string,
	member_metadata:           []u8,
	member_assignment:         []u8,
}

Response_Group :: struct {
	error_code:            i16,
	group_id:              string,
	group_state:           string,
	protocol_type:         string,
	protocol_data:         string,
	members:               []Response_Group_Member,
	authorized_operations: i32,
}

Response :: struct {
	throttle_time_ms: i32,
	groups:           []Response_Group,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &g in resp.groups {
		if len(g.group_id)      > 0 do delete(g.group_id, allocator)
		if len(g.group_state)   > 0 do delete(g.group_state, allocator)
		if len(g.protocol_type) > 0 do delete(g.protocol_type, allocator)
		if len(g.protocol_data) > 0 do delete(g.protocol_data, allocator)
		for &m in g.members {
			if len(m.member_id)         > 0 do delete(m.member_id, allocator)
			if len(m.group_instance_id) > 0 do delete(m.group_instance_id, allocator)
			if len(m.client_id)         > 0 do delete(m.client_id, allocator)
			if len(m.client_host)       > 0 do delete(m.client_host, allocator)
			if m.member_metadata   != nil do delete(m.member_metadata, allocator)
			if m.member_assignment != nil do delete(m.member_assignment, allocator)
		}
		delete(g.members, allocator)
	}
	delete(resp.groups, allocator)
	resp.groups = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Describe_Groups
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_array_len(w, len(resp.groups)) or_return
	for &g in resp.groups {
		proto.write_i16(w, g.error_code)
		proto.write_string(w, g.group_id) or_return
		proto.write_string(w, g.group_state) or_return
		proto.write_string(w, g.protocol_type) or_return
		proto.write_string(w, g.protocol_data) or_return
		proto.write_array_len(w, len(g.members)) or_return
		for &m in g.members {
			proto.write_string(w, m.member_id) or_return
			if version >= 4 {
				proto.write_string(w, m.group_instance_id, m.group_instance_id_is_null) or_return
			}
			proto.write_string(w, m.client_id) or_return
			proto.write_string(w, m.client_host) or_return
			proto.write_bytes(w, m.member_metadata) or_return
			proto.write_bytes(w, m.member_assignment) or_return
		}
		if version >= 3 {
			proto.write_i32(w, g.authorized_operations)
		}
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.groups = make([]Response_Group, int(n), allocator)
		for i in 0 ..< int(n) {
			g := &resp.groups[i]
			g.error_code = proto.read_i16(r) or_return
			gid, _ := proto.read_string_clone(r, allocator) or_return
			g.group_id = gid
			gs, _ := proto.read_string_clone(r, allocator) or_return
			g.group_state = gs
			pt, _ := proto.read_string_clone(r, allocator) or_return
			g.protocol_type = pt
			pd, _ := proto.read_string_clone(r, allocator) or_return
			g.protocol_data = pd

			mn, _ := proto.read_array_len(r) or_return
			if mn > 0 {
				g.members = make([]Response_Group_Member, int(mn), allocator)
				for j in 0 ..< int(mn) {
					m := &g.members[j]
					mid, _ := proto.read_string_clone(r, allocator) or_return
					m.member_id = mid
					if version >= 4 {
						gi, is_null := proto.read_string_clone(r, allocator) or_return
						m.group_instance_id = gi
						m.group_instance_id_is_null = is_null
					}
					cid, _ := proto.read_string_clone(r, allocator) or_return
					m.client_id = cid
					ch, _ := proto.read_string_clone(r, allocator) or_return
					m.client_host = ch
					md, _ := proto.read_bytes_clone(r, allocator) or_return
					m.member_metadata = md
					ma, _ := proto.read_bytes_clone(r, allocator) or_return
					m.member_assignment = ma
				}
			}
			if version >= 3 {
				g.authorized_operations = proto.read_i32(r) or_return
			}
		}
	}
	return
}
