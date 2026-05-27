package kafka

import proto "../protocol"
import "../protocol/findcoordinator"
import "../protocol/joingroup"
import "../protocol/syncgroup"
import "../protocol/heartbeat"
import "../protocol/leavegroup"
import "../protocol/offsetcommit"
import "../protocol/offsetfetch"

// Coordinator describes the broker that owns a group's or transactional
// id's state, as returned by conn_find_coordinator.
Coordinator :: struct {
	node_id: i32,
	host:    string,
	port:    i32,
}

// coordinator_destroy releases the host string the coordinator borrowed
// from the broker response.
coordinator_destroy :: proc(c: ^Coordinator, allocator := context.allocator) {
	if len(c.host) > 0 do delete(c.host, allocator)
	c.host = ""
}

// conn_find_coordinator issues a FindCoordinator v1 request for a
// consumer-group key. The returned Coordinator owns its host string.
conn_find_coordinator :: proc(
	c: ^Conn,
	key: string,
	key_type := findcoordinator.COORDINATOR_TYPE_GROUP,
	allocator := context.allocator,
) -> (
	coordinator: Coordinator,
	err: Conn_Error,
) {
	body, berr := group_round_trip(c, proto.Api_Key.Find_Coordinator, 1,
		findcoordinator.encode_request, &findcoordinator.Request{key = key, key_type = key_type})
	if berr != nil {
		err = berr
		return
	}
	defer delete(body, c.allocator)

	r := proto.wire_reader_make(body)
	resp, werr := findcoordinator.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	defer findcoordinator.response_destroy(&resp, allocator)

	if resp.error_code != 0 {
		err = Error(resp.error_code)
		return
	}
	coordinator.node_id = resp.node_id
	coordinator.port = resp.port
	if len(resp.host) > 0 {
		buf := make([]u8, len(resp.host), allocator)
		copy(buf, transmute([]u8)resp.host)
		coordinator.host = string(buf)
	}
	return
}

// conn_join_group issues a JoinGroup v2 request and returns the
// coordinator's chosen protocol plus the leader-only member roster.
// The returned response owns every string and slice it carries; release
// it with joingroup.response_destroy from the protocol/joingroup
// package once you have finished extracting fields.
conn_join_group :: proc(
	c: ^Conn,
	req: ^joingroup.Request,
	allocator := context.allocator,
) -> (
	resp: joingroup.Response,
	err: Conn_Error,
) {
	body, berr := group_round_trip(c, proto.Api_Key.Join_Group, 2, joingroup.encode_request, req)
	if berr != nil {
		err = berr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = joingroup.decode_response(&r, 2, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		joingroup.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// conn_sync_group issues a SyncGroup v1 request. The returned response
// owns its assignment slice; release it with syncgroup.response_destroy.
conn_sync_group :: proc(
	c: ^Conn,
	req: ^syncgroup.Request,
	allocator := context.allocator,
) -> (
	resp: syncgroup.Response,
	err: Conn_Error,
) {
	body, berr := group_round_trip(c, proto.Api_Key.Sync_Group, 1, syncgroup.encode_request, req)
	if berr != nil {
		err = berr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = syncgroup.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		syncgroup.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// conn_heartbeat issues a Heartbeat v1 request. Heartbeats carry no
// owned state on the response side; the broker either replies success
// or an error code signalling a needed rebalance.
conn_heartbeat :: proc(c: ^Conn, req: ^heartbeat.Request) -> Conn_Error {
	body, berr := group_round_trip(c, proto.Api_Key.Heartbeat, 1, heartbeat.encode_request, req)
	if berr != nil {
		return berr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := heartbeat.decode_response(&r, 1)
	if werr != .None {
		return werr
	}
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}
	return nil
}

// conn_leave_group issues a LeaveGroup v1 request, the clean-shutdown
// signal a consumer sends on exit so the coordinator can rebalance the
// group immediately rather than waiting for session_timeout_ms.
conn_leave_group :: proc(c: ^Conn, req: ^leavegroup.Request) -> Conn_Error {
	body, berr := group_round_trip(c, proto.Api_Key.Leave_Group, 1, leavegroup.encode_request, req)
	if berr != nil {
		return berr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := leavegroup.decode_response(&r, 1)
	if werr != .None {
		return werr
	}
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}
	return nil
}

// conn_offset_commit issues an OffsetCommit v3 request. The first
// failing per-partition error code wins.
conn_offset_commit :: proc(c: ^Conn, req: ^offsetcommit.Request) -> Conn_Error {
	body, berr := group_round_trip(c, proto.Api_Key.Offset_Commit, 3, offsetcommit.encode_request, req)
	if berr != nil {
		return berr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := offsetcommit.decode_response(&r, 3, c.allocator)
	if werr != .None {
		return werr
	}
	defer offsetcommit.response_destroy(&resp, c.allocator)
	for &topic in resp.topics {
		for &p in topic.partitions {
			if p.error_code != 0 {
				return Error(p.error_code)
			}
		}
	}
	return nil
}

// conn_offset_fetch issues an OffsetFetch v3 request. The returned
// response owns every string and slice it carries; release it with
// offsetfetch.response_destroy.
conn_offset_fetch :: proc(
	c: ^Conn,
	req: ^offsetfetch.Request,
	allocator := context.allocator,
) -> (
	resp: offsetfetch.Response,
	err: Conn_Error,
) {
	body, berr := group_round_trip(c, proto.Api_Key.Offset_Fetch, 3, offsetfetch.encode_request, req)
	if berr != nil {
		err = berr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = offsetfetch.decode_response(&r, 3, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		offsetfetch.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// group_round_trip encodes req via encode_proc, ships it through
// conn_round_trip at the configured version, and returns the raw
// response payload. Helper used by every conn_<group_api> wrapper to
// keep the encode/send glue out of each individual procedure.
@(private)
group_round_trip :: proc(
	c: ^Conn,
	key: proto.Api_Key,
	version: i16,
	encode_proc: proc(w: ^proto.Wire_Writer, req: ^$T, version: i16) -> proto.Wire_Error,
	req: ^$T2,
) -> (
	body: []u8,
	err: Conn_Error,
) {
	w := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&w)
	if werr := encode_proc(&w, req, version); werr != .None {
		err = werr
		return
	}
	nerr: Net_Error
	body, nerr = conn_round_trip(c, key, version, proto.wire_writer_bytes(&w))
	if nerr != .None {
		err = nerr
		return
	}
	return
}
