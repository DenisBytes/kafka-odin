// Package joingroup implements the Kafka JoinGroup request and response
// types for protocol versions v0 through v5.
//
// JoinGroup is the first step of a consumer-group rebalance. Every member
// sends its supported protocols (range, round-robin, sticky, custom) to
// the coordinator together with the metadata it wants the rebalance
// leader to see. The coordinator picks one protocol every member can
// speak, elects a leader, and returns the full member list to the leader
// (with empty Members to non-leaders). The chosen protocol is then
// driven through SyncGroup.
package joingroup

import proto ".."

// Min_Version is the lowest JoinGroup protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest JoinGroup protocol version this package
// implements. v6+ adds compact/flexible encoding.
Max_Version :: i16(5)

// Request_Protocol is one of the partition-assignment protocols the
// member can speak. metadata is the opaque bytes the member wants the
// rebalance leader to consider when assigning partitions; the leader
// gets one of these per member through the JoinGroup response.
Request_Protocol :: struct {
	name:     string,
	metadata: []u8,
}

// Request is the JoinGroup request.
Request :: struct {
	group_id:                  string,
	session_timeout_ms:        i32,
	rebalance_timeout_ms:      i32,
	member_id:                 string,
	group_instance_id:         string,
	group_instance_id_is_null: bool,
	protocol_type:             string,
	protocols:                 []Request_Protocol,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id)          > 0 do delete(req.group_id, allocator)
	if len(req.member_id)         > 0 do delete(req.member_id, allocator)
	if len(req.group_instance_id) > 0 do delete(req.group_instance_id, allocator)
	if len(req.protocol_type)     > 0 do delete(req.protocol_type, allocator)
	req.group_id = ""
	req.member_id = ""
	req.group_instance_id = ""
	req.protocol_type = ""
	for &p in req.protocols {
		if len(p.name)   > 0 do delete(p.name, allocator)
		if p.metadata != nil do delete(p.metadata, allocator)
	}
	delete(req.protocols, allocator)
	req.protocols = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Join_Group
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	proto.write_i32(w, req.session_timeout_ms)
	if version >= 1 {
		proto.write_i32(w, req.rebalance_timeout_ms)
	}
	proto.write_string(w, req.member_id) or_return
	if version >= 5 {
		proto.write_string(w, req.group_instance_id, req.group_instance_id_is_null) or_return
	}
	proto.write_string(w, req.protocol_type) or_return
	proto.write_array_len(w, len(req.protocols)) or_return
	for &p in req.protocols {
		proto.write_string(w, p.name) or_return
		proto.write_bytes(w, p.metadata) or_return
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
	req.session_timeout_ms = proto.read_i32(r) or_return
	if version >= 1 {
		req.rebalance_timeout_ms = proto.read_i32(r) or_return
	}
	mid, _ := proto.read_string_clone(r, allocator) or_return
	req.member_id = mid
	if version >= 5 {
		gi, is_null := proto.read_string_clone(r, allocator) or_return
		req.group_instance_id = gi
		req.group_instance_id_is_null = is_null
	}
	pt, _ := proto.read_string_clone(r, allocator) or_return
	req.protocol_type = pt

	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.protocols = make([]Request_Protocol, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.protocols[i].name = name
			meta, _ := proto.read_bytes_clone(r, allocator) or_return
			req.protocols[i].metadata = meta
		}
	}
	return
}

// Response_Member describes one member in the group as the rebalance
// leader sees it. metadata carries the member's protocol-specific
// preferences which the leader uses to compute assignments.
Response_Member :: struct {
	member_id:                 string,
	group_instance_id:         string,
	group_instance_id_is_null: bool,
	metadata:                  []u8,
}

// Response is the parsed JoinGroup response.
Response :: struct {
	throttle_time_ms:      i32,
	error_code:            i16,
	generation_id:         i32,
	protocol_name:         string,
	leader_id:             string,
	member_id:             string,
	members:               []Response_Member,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.protocol_name) > 0 do delete(resp.protocol_name, allocator)
	if len(resp.leader_id)     > 0 do delete(resp.leader_id, allocator)
	if len(resp.member_id)     > 0 do delete(resp.member_id, allocator)
	resp.protocol_name = ""
	resp.leader_id = ""
	resp.member_id = ""
	for &m in resp.members {
		if len(m.member_id)         > 0 do delete(m.member_id, allocator)
		if len(m.group_instance_id) > 0 do delete(m.group_instance_id, allocator)
		if m.metadata != nil do delete(m.metadata, allocator)
	}
	delete(resp.members, allocator)
	resp.members = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Join_Group
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 2 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_i16(w, resp.error_code)
	proto.write_i32(w, resp.generation_id)
	proto.write_string(w, resp.protocol_name) or_return
	proto.write_string(w, resp.leader_id) or_return
	proto.write_string(w, resp.member_id) or_return
	proto.write_array_len(w, len(resp.members)) or_return
	for &m in resp.members {
		proto.write_string(w, m.member_id) or_return
		if version >= 5 {
			proto.write_string(w, m.group_instance_id, m.group_instance_id_is_null) or_return
		}
		proto.write_bytes(w, m.metadata) or_return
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
	if version >= 2 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	resp.error_code = proto.read_i16(r) or_return
	resp.generation_id = proto.read_i32(r) or_return
	pn, _ := proto.read_string_clone(r, allocator) or_return
	resp.protocol_name = pn
	lid, _ := proto.read_string_clone(r, allocator) or_return
	resp.leader_id = lid
	mid, _ := proto.read_string_clone(r, allocator) or_return
	resp.member_id = mid

	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.members = make([]Response_Member, int(n), allocator)
		for i in 0 ..< int(n) {
			mid2, _ := proto.read_string_clone(r, allocator) or_return
			resp.members[i].member_id = mid2
			if version >= 5 {
				gi, is_null := proto.read_string_clone(r, allocator) or_return
				resp.members[i].group_instance_id = gi
				resp.members[i].group_instance_id_is_null = is_null
			}
			meta, _ := proto.read_bytes_clone(r, allocator) or_return
			resp.members[i].metadata = meta
		}
	}
	return
}
