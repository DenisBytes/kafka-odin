package kafka

import "core:mem"
import "core:slice"

import "../protocol/joingroup"
import "../protocol/syncgroup"
import "../protocol/heartbeat"
import "../protocol/leavegroup"
import "../protocol/offsetcommit"
import "../protocol/offsetfetch"

// DEFAULT_SESSION_TIMEOUT_MS is the maximum interval between heartbeats
// a member can omit before the coordinator considers it dead. Ten
// seconds mirrors upstream's default.
DEFAULT_SESSION_TIMEOUT_MS :: i32(10_000)

// DEFAULT_REBALANCE_TIMEOUT_MS caps how long the coordinator waits for
// every member to complete JoinGroup. Sixty seconds matches the broker
// default.
DEFAULT_REBALANCE_TIMEOUT_MS :: i32(60_000)

// Consumer_Group orchestrates a Kafka consumer-group membership over a
// caller-supplied Conn pointed at the group's coordinator.
//
// The lifecycle is: consumer_group_make → consumer_group_join (and on
// the leader: consumer_group_lead) → consumer_group_sync, then a steady
// state of consumer_group_heartbeat / consumer_group_commit calls until
// consumer_group_leave (or consumer_group_destroy) closes the membership.
//
// The Phase 3 Consumer_Group is intentionally explicit: callers drive
// each step themselves rather than relying on a background goroutine.
// A future commit can layer a higher-level Consumer that wraps the
// whole rebalance / heartbeat / fetch loop into a single read_message
// procedure.
Consumer_Group :: struct {
	conn:     ^Conn,
	group_id: string,
	topics:   []string,

	session_timeout_ms:   i32,
	rebalance_timeout_ms: i32,

	// Populated by consumer_group_join.
	member_id:     string,
	generation_id: i32,
	leader_id:     string,

	// Populated by consumer_group_sync.
	assignment: Assignment,

	// Populated by consumer_group_join on the leader path; consumed by
	// consumer_group_lead. The slice and every string/byte inside are
	// owned by cg.allocator.
	pending_members: []joingroup.Response_Member,

	allocator: mem.Allocator,
}

// consumer_group_make constructs a Consumer_Group bound to (group_id,
// topics). The caller retains ownership of conn; consumer_group_destroy
// does not close it.
consumer_group_make :: proc(
	conn: ^Conn,
	group_id: string,
	topics: []string,
	allocator := context.allocator,
) -> ^Consumer_Group {
	cg := new(Consumer_Group, allocator)
	cg.conn      = conn
	cg.group_id  = group_id
	cg.topics    = topics
	cg.session_timeout_ms   = DEFAULT_SESSION_TIMEOUT_MS
	cg.rebalance_timeout_ms = DEFAULT_REBALANCE_TIMEOUT_MS
	cg.allocator = allocator
	return cg
}

// consumer_group_destroy releases the Consumer_Group and any cached
// state from a prior join/sync. It does NOT call LeaveGroup; callers
// should invoke consumer_group_leave first when a clean shutdown is
// possible.
consumer_group_destroy :: proc(cg: ^Consumer_Group) {
	if cg == nil {
		return
	}
	consumer_group_reset(cg)
	free(cg, cg.allocator)
}

@(private)
consumer_group_reset :: proc(cg: ^Consumer_Group) {
	if len(cg.member_id) > 0 do delete(cg.member_id, cg.allocator)
	if len(cg.leader_id) > 0 do delete(cg.leader_id, cg.allocator)
	cg.member_id = ""
	cg.leader_id = ""
	cg.generation_id = 0
	assignment_destroy(&cg.assignment, cg.allocator)
	free_pending_members(cg)
}

@(private)
free_pending_members :: proc(cg: ^Consumer_Group) {
	for &m in cg.pending_members {
		if len(m.member_id)         > 0 do delete(m.member_id, cg.allocator)
		if len(m.group_instance_id) > 0 do delete(m.group_instance_id, cg.allocator)
		if m.metadata != nil do delete(m.metadata, cg.allocator)
	}
	delete(cg.pending_members, cg.allocator)
	cg.pending_members = nil
}

// consumer_group_join sends a JoinGroup request advertising the range
// assigner and this consumer's topic subscription. On return cg holds
// the broker-assigned member_id, the new generation_id, and the
// leader_id; if leader_id == member_id this consumer is the rebalance
// leader and must call consumer_group_lead before consumer_group_sync.
// The leader-only member roster is stashed on cg.pending_members so
// consumer_group_lead can read it; non-leaders see an empty slice.
consumer_group_join :: proc(cg: ^Consumer_Group) -> Conn_Error {
	subscription := Subscription{topics = cg.topics}
	meta, merr := encode_subscription(&subscription, cg.allocator)
	if merr != .None {
		return merr
	}
	defer delete(meta, cg.allocator)

	req := joingroup.Request {
		group_id             = cg.group_id,
		session_timeout_ms   = cg.session_timeout_ms,
		rebalance_timeout_ms = cg.rebalance_timeout_ms,
		member_id            = cg.member_id,
		protocol_type        = CONSUMER_PROTOCOL_TYPE,
		protocols = []joingroup.Request_Protocol {
			{name = CONSUMER_PROTOCOL_RANGE, metadata = meta},
		},
	}

	resp, jerr := conn_join_group(cg.conn, &req, cg.allocator)
	if jerr != nil {
		return jerr
	}
	defer joingroup.response_destroy(&resp, cg.allocator)

	// Cache member_id, generation_id, leader_id on success. resp's
	// strings live in cg.allocator but they are about to be freed by
	// the defer above, so we clone everything we want to keep.
	consumer_group_reset(cg)
	cg.member_id     = clone_string(resp.member_id, cg.allocator)
	cg.leader_id     = clone_string(resp.leader_id, cg.allocator)
	cg.generation_id = resp.generation_id

	// On the leader path, deep-copy the member roster onto cg so the
	// pending_members slice survives independently of resp.
	if cg.member_id == cg.leader_id && len(resp.members) > 0 {
		cg.pending_members = make([]joingroup.Response_Member, len(resp.members), cg.allocator)
		for &m, i in resp.members {
			cg.pending_members[i].member_id = clone_string(m.member_id, cg.allocator)
			if len(m.group_instance_id) > 0 {
				cg.pending_members[i].group_instance_id = clone_string(m.group_instance_id, cg.allocator)
				cg.pending_members[i].group_instance_id_is_null = m.group_instance_id_is_null
			}
			if m.metadata != nil {
				meta_copy := make([]u8, len(m.metadata), cg.allocator)
				copy(meta_copy, m.metadata)
				cg.pending_members[i].metadata = meta_copy
			}
		}
	}
	return nil
}

// consumer_group_lead computes a range assignment for the roster
// JoinGroup populated on cg.pending_members and ships the result
// through SyncGroup. Only the rebalance leader should call this;
// non-leaders call consumer_group_sync directly with no assignments.
// The pending member roster is consumed by this call.
consumer_group_lead :: proc(
	cg: ^Consumer_Group,
	allocator := context.allocator,
) -> Conn_Error {
	defer free_pending_members(cg)
	members := cg.pending_members
	// Decode every member's subscription metadata so we know which
	// topics each is interested in.
	member_topics := make([]Group_Member_Topics, len(members), context.temp_allocator)
	for &m, i in members {
		sub, derr := decode_subscription(m.metadata, context.temp_allocator)
		if derr != .None {
			return derr
		}
		member_topics[i] = Group_Member_Topics{member_id = m.member_id, topics = sub.topics}
	}

	// Discover the partition layout of every topic any subscriber wants.
	wanted := collect_wanted_topics(member_topics)
	defer delete(wanted)
	md, mderr := conn_metadata(cg.conn, wanted, context.temp_allocator)
	defer metadata_response_destroy(&md, context.temp_allocator)
	if mderr != nil {
		return mderr
	}

	topic_parts := make([dynamic]Topic_Partitions, context.temp_allocator)
	for &t in md.topics {
		if t.error_code != 0 {
			return Error(t.error_code)
		}
		parts := make([]i32, len(t.partitions), context.temp_allocator)
		for &p, i in t.partitions {
			parts[i] = p.partition_index
		}
		slice.sort(parts)
		append(&topic_parts, Topic_Partitions{topic = t.name, partitions = parts})
	}

	assignments := assign_range(member_topics, topic_parts[:], context.temp_allocator)
	defer for i in 0 ..< len(assignments) do assignment_destroy(&assignments[i], context.temp_allocator)

	// Build the SyncGroup request: one Request_Assignment per member
	// with the encoded Assignment payload.
	req_assignments := make([]syncgroup.Request_Assignment, len(members), context.temp_allocator)
	for i in 0 ..< len(members) {
		encoded, eerr := encode_assignment(&assignments[i], context.temp_allocator)
		if eerr != .None {
			return eerr
		}
		req_assignments[i] = syncgroup.Request_Assignment {
			member_id  = members[i].member_id,
			assignment = encoded,
		}
	}

	return consumer_group_sync_with(cg, req_assignments, allocator)
}

// consumer_group_sync sends a SyncGroup with an empty assignment list
// (the non-leader path) and stores the assignment the broker hands
// back on cg.
consumer_group_sync :: proc(cg: ^Consumer_Group, allocator := context.allocator) -> Conn_Error {
	return consumer_group_sync_with(cg, nil, allocator)
}

@(private)
consumer_group_sync_with :: proc(
	cg: ^Consumer_Group,
	assignments: []syncgroup.Request_Assignment,
	allocator := context.allocator,
) -> Conn_Error {
	req := syncgroup.Request {
		group_id      = cg.group_id,
		generation_id = cg.generation_id,
		member_id     = cg.member_id,
		assignments   = assignments,
	}
	resp, err := conn_sync_group(cg.conn, &req, allocator)
	if err != nil {
		return err
	}
	defer syncgroup.response_destroy(&resp, allocator)

	if resp.assignment != nil && len(resp.assignment) > 0 {
		assignment_destroy(&cg.assignment, cg.allocator)
		a, derr := decode_assignment(resp.assignment, cg.allocator)
		if derr != .None {
			return derr
		}
		cg.assignment = a
	}
	return nil
}

// consumer_group_heartbeat ships one Heartbeat round-trip to the
// coordinator. Callers are expected to invoke it on a tick of roughly
// session_timeout_ms / 3 so the broker keeps the membership alive.
// Error.Rebalance_In_Progress means the caller must re-run
// consumer_group_join + sync; Error.Unknown_Member_Id or
// Illegal_Generation mean the cg state is stale and must be reset.
consumer_group_heartbeat :: proc(cg: ^Consumer_Group) -> Conn_Error {
	req := heartbeat.Request {
		group_id      = cg.group_id,
		generation_id = cg.generation_id,
		member_id     = cg.member_id,
	}
	return conn_heartbeat(cg.conn, &req)
}

// consumer_group_commit_offsets persists offsets for one or more
// (topic, partition) pairs under cg's group_id + generation_id +
// member_id. The first per-partition broker error code wins.
consumer_group_commit_offsets :: proc(cg: ^Consumer_Group, topics: []offsetcommit.Request_Topic) -> Conn_Error {
	req := offsetcommit.Request {
		group_id      = cg.group_id,
		generation_id = cg.generation_id,
		member_id     = cg.member_id,
		topics        = topics,
	}
	return conn_offset_commit(cg.conn, &req)
}

// consumer_group_fetch_offsets reads the committed offsets for the
// supplied topics under cg's group_id. The returned response owns
// its strings and slices; release with offsetfetch.response_destroy.
consumer_group_fetch_offsets :: proc(
	cg: ^Consumer_Group,
	topics: []offsetfetch.Request_Topic,
	allocator := context.allocator,
) -> (
	resp: offsetfetch.Response,
	err: Conn_Error,
) {
	req := offsetfetch.Request{group_id = cg.group_id, topics = topics}
	return conn_offset_fetch(cg.conn, &req, allocator)
}

// consumer_group_leave ships a LeaveGroup so the coordinator can
// rebalance the group immediately rather than waiting for
// session_timeout_ms. Call before consumer_group_destroy on clean
// shutdown.
consumer_group_leave :: proc(cg: ^Consumer_Group) -> Conn_Error {
	if len(cg.member_id) == 0 {
		return nil
	}
	req := leavegroup.Request{group_id = cg.group_id, member_id = cg.member_id}
	return conn_leave_group(cg.conn, &req)
}

@(private)
collect_wanted_topics :: proc(members: []Group_Member_Topics) -> []string {
	seen := make(map[string]bool)
	defer delete(seen)
	for &m in members {
		for t in m.topics {
			seen[t] = true
		}
	}
	out := make([dynamic]string, 0, len(seen))
	for k in seen {
		append(&out, k)
	}
	return out[:]
}

@(private)
clone_string :: proc(s: string, allocator: mem.Allocator) -> string {
	if len(s) == 0 {
		return ""
	}
	buf := make([]u8, len(s), allocator)
	copy(buf, transmute([]u8)s)
	return string(buf)
}
