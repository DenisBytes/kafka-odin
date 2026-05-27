// Package consumergroupheartbeat implements the Kafka
// ConsumerGroupHeartbeat request and response types introduced by
// KIP-848 (next-generation consumer-group protocol, default in
// Kafka 4.x).
//
// ConsumerGroupHeartbeat replaces the classic JoinGroup / SyncGroup /
// Heartbeat triplet with a single rolling RPC: the client sends its
// subscription and current assignment, the server responds with the
// new assignment (possibly empty if no rebalance is in flight), and
// the client polls again at heartbeat_interval_ms.
//
// Member epoch == 0 is the implicit "I am joining" signal; the server
// returns a non-zero member_epoch + member_id, and the client echoes
// both back on subsequent heartbeats. Bumping to a new generation is
// communicated by the server returning a new member_epoch.
//
// Wire encoding is KIP-482 flexible from v0; every field uses compact
// representations and every message ends with a tagged-fields
// trailer.
package consumergroupheartbeat

import proto ".."

// Min_Version and Max_Version describe the protocol versions this
// package implements. v0 shipped with Kafka 3.7 (preview) and became
// the default in 4.x; v1 (Kafka 4.x) added subscribed_topic_regex.
Min_Version :: i16(0)
Max_Version :: i16(1)

// Request_Topic_Partitions identifies the partitions of one topic
// the client currently owns. The leader uses these to compute
// incremental rebalance instructions.
Request_Topic_Partitions :: struct {
	topic_id:   [16]u8,
	partitions: []i32,
}

// Request is the ConsumerGroupHeartbeat request. The convention:
//
// - First call: member_id = "", member_epoch = 0; the server
//   assigns both.
// - Subsequent calls: echo the most recent member_id + member_epoch.
// - On a rebalance: the server bumps member_epoch in the response;
//   the client echoes the new value back from then on.
//
// instance_id is the optional static-membership tag (KIP-345);
// rack_id is the rack-aware assignment hint (KIP-881);
// rebalance_timeout_ms is the maximum time the client takes to
// commit + revoke partitions during a rebalance. nil topic_partitions
// means "I own nothing right now" (typical for first heartbeat).
Request :: struct {
	group_id:                   string,
	member_id:                  string,
	member_epoch:               i32,
	instance_id:                string,
	instance_id_is_null:        bool,
	rack_id:                    string,
	rack_id_is_null:            bool,
	rebalance_timeout_ms:       i32,
	subscribed_topic_names:     []string,
	subscribed_topic_names_is_null: bool,
	subscribed_topic_regex:     string, // v1+ only
	subscribed_topic_regex_is_null: bool,
	server_assignor:            string,
	server_assignor_is_null:    bool,
	topic_partitions:           []Request_Topic_Partitions,
	topic_partitions_is_null:   bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id)               > 0 do delete(req.group_id, allocator)
	if len(req.member_id)              > 0 do delete(req.member_id, allocator)
	if len(req.instance_id)            > 0 do delete(req.instance_id, allocator)
	if len(req.rack_id)                > 0 do delete(req.rack_id, allocator)
	if len(req.subscribed_topic_regex) > 0 do delete(req.subscribed_topic_regex, allocator)
	if len(req.server_assignor)        > 0 do delete(req.server_assignor, allocator)
	for s in req.subscribed_topic_names {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(req.subscribed_topic_names, allocator)
	for &tp in req.topic_partitions {
		delete(tp.partitions, allocator)
	}
	delete(req.topic_partitions, allocator)
	req.group_id = ""
	req.member_id = ""
	req.instance_id = ""
	req.rack_id = ""
	req.subscribed_topic_regex = ""
	req.server_assignor = ""
	req.subscribed_topic_names = nil
	req.topic_partitions = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Consumer_Group_Heartbeat
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_compact_string(w, req.group_id)
	proto.write_compact_string(w, req.member_id)
	proto.write_i32(w, req.member_epoch)
	proto.write_compact_string(w, req.instance_id, req.instance_id_is_null)
	proto.write_compact_string(w, req.rack_id, req.rack_id_is_null)
	proto.write_i32(w, req.rebalance_timeout_ms)
	if req.subscribed_topic_names_is_null {
		proto.write_compact_array_len(w, 0, true)
	} else {
		proto.write_compact_array_len(w, len(req.subscribed_topic_names))
		for s in req.subscribed_topic_names {
			proto.write_compact_string(w, s)
		}
	}
	if version >= 1 {
		proto.write_compact_string(w, req.subscribed_topic_regex, req.subscribed_topic_regex_is_null)
	}
	proto.write_compact_string(w, req.server_assignor, req.server_assignor_is_null)
	if req.topic_partitions_is_null {
		proto.write_compact_array_len(w, 0, true)
	} else {
		proto.write_compact_array_len(w, len(req.topic_partitions))
		for &tp in req.topic_partitions {
			proto.write_uuid(w, tp.topic_id)
			proto.write_compact_array_len(w, len(tp.partitions))
			for p in tp.partitions {
				proto.write_i32(w, p)
			}
			proto.write_empty_tagged_fields(w)
		}
	}
	proto.write_empty_tagged_fields(w)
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
	gid, _, gerr := proto.read_compact_string(r)
	if gerr != .None { err = gerr; return }
	req.group_id = clone_string(gid, allocator)

	mid, _, merr := proto.read_compact_string(r)
	if merr != .None { err = merr; return }
	req.member_id = clone_string(mid, allocator)

	req.member_epoch = proto.read_i32(r) or_return

	iid, iis_null, ierr := proto.read_compact_string(r)
	if ierr != .None { err = ierr; return }
	req.instance_id = clone_string(iid, allocator)
	req.instance_id_is_null = iis_null

	rk, ris_null, rkerr := proto.read_compact_string(r)
	if rkerr != .None { err = rkerr; return }
	req.rack_id = clone_string(rk, allocator)
	req.rack_id_is_null = ris_null

	req.rebalance_timeout_ms = proto.read_i32(r) or_return

	n, is_null := proto.read_compact_array_len(r) or_return
	req.subscribed_topic_names_is_null = is_null
	if !is_null && n > 0 {
		req.subscribed_topic_names = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _, serr := proto.read_compact_string(r)
			if serr != .None { err = serr; return }
			req.subscribed_topic_names[i] = clone_string(s, allocator)
		}
	}

	if version >= 1 {
		rex, rex_null, rerr := proto.read_compact_string(r)
		if rerr != .None { err = rerr; return }
		req.subscribed_topic_regex = clone_string(rex, allocator)
		req.subscribed_topic_regex_is_null = rex_null
	} else {
		req.subscribed_topic_regex_is_null = true
	}

	sa, sa_null, saerr := proto.read_compact_string(r)
	if saerr != .None { err = saerr; return }
	req.server_assignor = clone_string(sa, allocator)
	req.server_assignor_is_null = sa_null

	tn, tp_null := proto.read_compact_array_len(r) or_return
	req.topic_partitions_is_null = tp_null
	if !tp_null && tn > 0 {
		req.topic_partitions = make([]Request_Topic_Partitions, int(tn), allocator)
		for i in 0 ..< int(tn) {
			tp_id, terr := proto.read_uuid(r)
			if terr != .None { err = terr; return }
			req.topic_partitions[i].topic_id = tp_id
			pn, _ := proto.read_compact_array_len(r) or_return
			if pn > 0 {
				req.topic_partitions[i].partitions = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					req.topic_partitions[i].partitions[j] = proto.read_i32(r) or_return
				}
			}
			proto.read_tagged_fields(r) or_return
		}
	}
	proto.read_tagged_fields(r) or_return
	return
}

// Response_Topic_Partitions mirrors the request shape: the new
// assignment the broker hands the calling member.
Response_Topic_Partitions :: struct {
	topic_id:   [16]u8,
	partitions: []i32,
}

Response_Assignment :: struct {
	topic_partitions: []Response_Topic_Partitions,
}

Response :: struct {
	throttle_time_ms:      i32,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	member_id:             string,
	member_epoch:          i32,
	heartbeat_interval_ms: i32,
	assignment:            Response_Assignment,
	assignment_is_null:    bool,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.error_message) > 0 do delete(resp.error_message, allocator)
	if len(resp.member_id)     > 0 do delete(resp.member_id, allocator)
	resp.error_message = ""
	resp.member_id = ""
	for &tp in resp.assignment.topic_partitions {
		delete(tp.partitions, allocator)
	}
	delete(resp.assignment.topic_partitions, allocator)
	resp.assignment.topic_partitions = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Consumer_Group_Heartbeat
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_i16(w, resp.error_code)
	proto.write_compact_string(w, resp.error_message, resp.error_message_is_null)
	proto.write_compact_string(w, resp.member_id)
	proto.write_i32(w, resp.member_epoch)
	proto.write_i32(w, resp.heartbeat_interval_ms)
	if resp.assignment_is_null {
		proto.write_uvarint(w, 0)
	} else {
		// Assignment is a struct, encoded as: { TopicPartitions[], tagged_fields }.
		// In flexible encoding, a nullable struct is preceded by a uvarint
		// flag: 0 = null, 1 = present.
		proto.write_uvarint(w, 1)
		proto.write_compact_array_len(w, len(resp.assignment.topic_partitions))
		for &tp in resp.assignment.topic_partitions {
			proto.write_uuid(w, tp.topic_id)
			proto.write_compact_array_len(w, len(tp.partitions))
			for p in tp.partitions {
				proto.write_i32(w, p)
			}
			proto.write_empty_tagged_fields(w)
		}
		proto.write_empty_tagged_fields(w)
	}
	proto.write_empty_tagged_fields(w)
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
decode_response_internal :: proc(r: ^proto.Wire_Reader, _: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
	resp.error_code = proto.read_i16(r) or_return

	msg, msg_null, merr := proto.read_compact_string(r)
	if merr != .None { err = merr; return }
	resp.error_message = clone_string(msg, allocator)
	resp.error_message_is_null = msg_null

	mid, _, mierr := proto.read_compact_string(r)
	if mierr != .None { err = mierr; return }
	resp.member_id = clone_string(mid, allocator)

	resp.member_epoch = proto.read_i32(r) or_return
	resp.heartbeat_interval_ms = proto.read_i32(r) or_return

	// Nullable struct: 0 = null, >=1 = present.
	flag := proto.read_uvarint(r) or_return
	if flag == 0 {
		resp.assignment_is_null = true
	} else {
		n, _ := proto.read_compact_array_len(r) or_return
		if n > 0 {
			resp.assignment.topic_partitions = make([]Response_Topic_Partitions, int(n), allocator)
			for i in 0 ..< int(n) {
				id, ierr := proto.read_uuid(r)
				if ierr != .None { err = ierr; return }
				resp.assignment.topic_partitions[i].topic_id = id
				pn, _ := proto.read_compact_array_len(r) or_return
				if pn > 0 {
					resp.assignment.topic_partitions[i].partitions = make([]i32, int(pn), allocator)
					for j in 0 ..< int(pn) {
						resp.assignment.topic_partitions[i].partitions[j] = proto.read_i32(r) or_return
					}
				}
				proto.read_tagged_fields(r) or_return
			}
		}
		proto.read_tagged_fields(r) or_return
	}
	proto.read_tagged_fields(r) or_return
	return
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
