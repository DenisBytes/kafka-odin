// Package consumergroupdescribe implements the Kafka
// ConsumerGroupDescribe request and response types introduced by
// KIP-848 (next-generation consumer-group protocol). It replaces
// DescribeGroups for groups operating under the next-gen protocol.
//
// Wire encoding is KIP-482 flexible from v0.
package consumergroupdescribe

import "core:mem"
import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(0)

Request :: struct {
	group_ids:                     []string,
	include_authorized_operations: bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for s in req.group_ids {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(req.group_ids, allocator)
	req.group_ids = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Consumer_Group_Describe
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_compact_array_len(w, len(req.group_ids))
	for s in req.group_ids {
		proto.write_compact_string(w, s)
	}
	proto.write_bool(w, req.include_authorized_operations)
	proto.write_empty_tagged_fields(w)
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
	n, _ := proto.read_compact_array_len(r) or_return
	if n > 0 {
		req.group_ids = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _, serr := proto.read_compact_string(r)
			if serr != .None { err = serr; return }
			req.group_ids[i] = clone_string(s, allocator)
		}
	}
	req.include_authorized_operations = proto.read_bool(r) or_return
	proto.read_tagged_fields(r) or_return
	return
}

// Topic_Partitions identifies the partitions of one topic a member
// holds. Used in both current and target assignment payloads.
Topic_Partitions :: struct {
	topic_id:           [16]u8,
	topic_name:         string,
	partitions:         []i32,
}

Assignment :: struct {
	topic_partitions: []Topic_Partitions,
}

Member :: struct {
	member_id:                 string,
	instance_id:               string,
	instance_id_is_null:       bool,
	rack_id:                   string,
	rack_id_is_null:           bool,
	member_epoch:              i32,
	client_id:                 string,
	client_host:               string,
	subscribed_topic_names:    []string,
	subscribed_topic_regex:    string,
	subscribed_topic_regex_is_null: bool,
	assignment:                Assignment,
	target_assignment:         Assignment,
}

Response_Group :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	group_id:              string,
	group_state:           string,
	group_epoch:           i32,
	assignment_epoch:      i32,
	assignor_name:         string,
	members:               []Member,
	authorized_operations: i32,
}

Response :: struct {
	throttle_time_ms: i32,
	groups:           []Response_Group,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &g in resp.groups {
		if len(g.error_message) > 0 do delete(g.error_message, allocator)
		if len(g.group_id)      > 0 do delete(g.group_id, allocator)
		if len(g.group_state)   > 0 do delete(g.group_state, allocator)
		if len(g.assignor_name) > 0 do delete(g.assignor_name, allocator)
		for &m in g.members {
			if len(m.member_id)              > 0 do delete(m.member_id, allocator)
			if len(m.instance_id)            > 0 do delete(m.instance_id, allocator)
			if len(m.rack_id)                > 0 do delete(m.rack_id, allocator)
			if len(m.client_id)              > 0 do delete(m.client_id, allocator)
			if len(m.client_host)            > 0 do delete(m.client_host, allocator)
			if len(m.subscribed_topic_regex) > 0 do delete(m.subscribed_topic_regex, allocator)
			for s in m.subscribed_topic_names {
				if len(s) > 0 do delete(s, allocator)
			}
			delete(m.subscribed_topic_names, allocator)
			for &tp in m.assignment.topic_partitions {
				if len(tp.topic_name) > 0 do delete(tp.topic_name, allocator)
				delete(tp.partitions, allocator)
			}
			delete(m.assignment.topic_partitions, allocator)
			for &tp in m.target_assignment.topic_partitions {
				if len(tp.topic_name) > 0 do delete(tp.topic_name, allocator)
				delete(tp.partitions, allocator)
			}
			delete(m.target_assignment.topic_partitions, allocator)
		}
		delete(g.members, allocator)
	}
	delete(resp.groups, allocator)
	resp.groups = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Consumer_Group_Describe
}

// encode_response is omitted in this MVP — callers only need the
// decode side to consume the broker's reply. encode_response is the
// dual that broker-simulating tests need; it follows the same pattern
// as the decoder and can be added when those tests land.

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
	n, _ := proto.read_compact_array_len(r) or_return
	if n > 0 {
		resp.groups = make([]Response_Group, int(n), allocator)
		for i in 0 ..< int(n) {
			g := &resp.groups[i]
			g.error_code = proto.read_i16(r) or_return
			msg, msg_null, merr := proto.read_compact_string(r)
			if merr != .None { err = merr; return }
			g.error_message = clone_string(msg, allocator)
			g.error_message_is_null = msg_null

			gid, _, gerr := proto.read_compact_string(r)
			if gerr != .None { err = gerr; return }
			g.group_id = clone_string(gid, allocator)

			gs, _, gserr := proto.read_compact_string(r)
			if gserr != .None { err = gserr; return }
			g.group_state = clone_string(gs, allocator)

			g.group_epoch = proto.read_i32(r) or_return
			g.assignment_epoch = proto.read_i32(r) or_return

			an, _, anerr := proto.read_compact_string(r)
			if anerr != .None { err = anerr; return }
			g.assignor_name = clone_string(an, allocator)

			mn, _ := proto.read_compact_array_len(r) or_return
			if mn > 0 {
				g.members = make([]Member, int(mn), allocator)
				for j in 0 ..< int(mn) {
					if mdec_err := decode_member(r, &g.members[j], allocator); mdec_err != .None {
						err = mdec_err
						return
					}
				}
			}
			g.authorized_operations = proto.read_i32(r) or_return
			proto.read_tagged_fields(r) or_return
		}
	}
	proto.read_tagged_fields(r) or_return
	return
}

@(private)
decode_member :: proc(r: ^proto.Wire_Reader, m: ^Member, allocator: mem.Allocator) -> proto.Wire_Error {
	mid, _, mierr := proto.read_compact_string(r)
	if mierr != .None do return mierr
	m.member_id = clone_string(mid, allocator)

	iid, iis_null, ierr := proto.read_compact_string(r)
	if ierr != .None do return ierr
	m.instance_id = clone_string(iid, allocator)
	m.instance_id_is_null = iis_null

	rk, ris_null, rerr := proto.read_compact_string(r)
	if rerr != .None do return rerr
	m.rack_id = clone_string(rk, allocator)
	m.rack_id_is_null = ris_null

	m.member_epoch = proto.read_i32(r) or_return

	cid, _, cerr := proto.read_compact_string(r)
	if cerr != .None do return cerr
	m.client_id = clone_string(cid, allocator)

	ch, _, cherr := proto.read_compact_string(r)
	if cherr != .None do return cherr
	m.client_host = clone_string(ch, allocator)

	tn, _ := proto.read_compact_array_len(r) or_return
	if tn > 0 {
		m.subscribed_topic_names = make([]string, int(tn), allocator)
		for i in 0 ..< int(tn) {
			s, _, serr := proto.read_compact_string(r)
			if serr != .None do return serr
			m.subscribed_topic_names[i] = clone_string(s, allocator)
		}
	}
	rx, rx_null, rxerr := proto.read_compact_string(r)
	if rxerr != .None do return rxerr
	m.subscribed_topic_regex = clone_string(rx, allocator)
	m.subscribed_topic_regex_is_null = rx_null

	if aerr := decode_assignment(r, &m.assignment, allocator); aerr != .None do return aerr
	if aerr := decode_assignment(r, &m.target_assignment, allocator); aerr != .None do return aerr

	proto.read_tagged_fields(r) or_return
	return .None
}

@(private)
decode_assignment :: proc(r: ^proto.Wire_Reader, a: ^Assignment, allocator: mem.Allocator) -> proto.Wire_Error {
	n, _ := proto.read_compact_array_len(r) or_return
	if n > 0 {
		a.topic_partitions = make([]Topic_Partitions, int(n), allocator)
		for i in 0 ..< int(n) {
			id, ierr := proto.read_uuid(r)
			if ierr != .None do return ierr
			a.topic_partitions[i].topic_id = id
			name, _, nerr := proto.read_compact_string(r)
			if nerr != .None do return nerr
			a.topic_partitions[i].topic_name = clone_string(name, allocator)
			pn, _ := proto.read_compact_array_len(r) or_return
			if pn > 0 {
				a.topic_partitions[i].partitions = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					a.topic_partitions[i].partitions[j] = proto.read_i32(r) or_return
				}
			}
			proto.read_tagged_fields(r) or_return
		}
	}
	proto.read_tagged_fields(r) or_return
	return .None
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

