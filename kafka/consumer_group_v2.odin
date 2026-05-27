package kafka

import "core:mem"
import "core:time"

import proto "../protocol"
import "../protocol/consumergroupheartbeat"

// Consumer_Group_Next is the next-generation consumer-group
// orchestrator KIP-848 defines and Kafka 4.x defaults to. Where the
// classic Consumer_Group drives a join → (optionally lead) → sync
// dance, Consumer_Group_Next drives a single ConsumerGroupHeartbeat
// RPC on a ticker: the first call asks to join, every subsequent
// call announces "I still own these partitions" and picks up
// incremental rebalance instructions in the response.
//
// The orchestrator stays explicit about state transitions: callers
// invoke consumer_group_next_heartbeat themselves at the cadence the
// broker advertises through heartbeat_interval_ms. A future commit
// can wrap a ticker thread around it.
Consumer_Group_Next :: struct {
	conn:     ^Conn,
	group_id: string,
	topics:   []string,

	rebalance_timeout_ms: i32,
	server_assignor:      string, // "uniform", "range", or "" for broker default

	// Populated / updated by consumer_group_next_heartbeat.
	member_id:             string,
	member_epoch:          i32,
	heartbeat_interval_ms: i32,
	assignment:            []Consumer_Group_Next_Assigned_Topic,

	allocator: mem.Allocator,
}

// Consumer_Group_Next_Assigned_Topic is the per-topic partition
// assignment the broker has handed this member. Keyed by topic UUID
// because KIP-848 assignments never name topics by string; callers
// resolve names through Topic_Id_Cache.
Consumer_Group_Next_Assigned_Topic :: struct {
	topic_id:   [16]u8,
	partitions: []i32,
}

// consumer_group_next_make constructs the orchestrator. topics is
// the static subscription; future commits can add dynamic
// subscription updates via consumer_group_next_subscribe.
consumer_group_next_make :: proc(
	conn: ^Conn,
	group_id: string,
	topics: []string,
	allocator := context.allocator,
) -> ^Consumer_Group_Next {
	g := new(Consumer_Group_Next, allocator)
	g.conn      = conn
	g.group_id  = group_id
	g.topics    = topics
	g.rebalance_timeout_ms = 60_000
	g.heartbeat_interval_ms = 3000
	g.allocator = allocator
	return g
}

// consumer_group_next_destroy releases the cached state and the
// stored assignment slices.
consumer_group_next_destroy :: proc(g: ^Consumer_Group_Next) {
	if g == nil {
		return
	}
	consumer_group_next_reset_state(g)
	free(g, g.allocator)
}

@(private)
consumer_group_next_reset_state :: proc(g: ^Consumer_Group_Next) {
	if len(g.member_id) > 0 do delete(g.member_id, g.allocator)
	g.member_id = ""
	g.member_epoch = 0
	for &t in g.assignment {
		delete(t.partitions, g.allocator)
	}
	delete(g.assignment, g.allocator)
	g.assignment = nil
}

// consumer_group_next_heartbeat sends one ConsumerGroupHeartbeat RPC
// and stores the broker's response on g. Callers ticker-call this
// every heartbeat_interval_ms; the first call (with member_epoch = 0)
// is the implicit "join" signal.
//
// On a rebalance the broker bumps member_epoch in the response;
// consumer_group_next_assignment after this call returns the new
// (incremental) assignment.
consumer_group_next_heartbeat :: proc(g: ^Consumer_Group_Next) -> Conn_Error {
	current_partitions := build_current_topic_partitions(g)
	defer for &tp in current_partitions do delete(tp.partitions, context.temp_allocator)
	defer delete(current_partitions, context.temp_allocator)

	req := consumergroupheartbeat.Request {
		group_id                       = g.group_id,
		member_id                      = g.member_id,
		member_epoch                   = g.member_epoch,
		instance_id_is_null            = true,
		rack_id_is_null                = true,
		rebalance_timeout_ms           = g.rebalance_timeout_ms,
		subscribed_topic_names         = g.topics,
		subscribed_topic_regex_is_null = true,
		server_assignor                = g.server_assignor,
		server_assignor_is_null        = len(g.server_assignor) == 0,
		topic_partitions               = current_partitions,
	}

	body_writer := proto.wire_writer_make(g.conn.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := consumergroupheartbeat.encode_request(&body_writer, &req, 0); werr != .None {
		return werr
	}

	body, nerr := conn_round_trip(g.conn, proto.Api_Key.Consumer_Group_Heartbeat, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, g.conn.allocator)

	r := proto.wire_reader_make(body)
	resp, werr := consumergroupheartbeat.decode_response(&r, 0, g.allocator)
	defer consumergroupheartbeat.response_destroy(&resp, g.allocator)
	if werr != .None {
		return werr
	}
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}

	// member_id is what the broker assigned (or echoed); we always
	// re-clone so g owns it.
	if len(g.member_id) > 0 do delete(g.member_id, g.allocator)
	g.member_id = clone_string(resp.member_id, g.allocator)
	g.member_epoch = resp.member_epoch
	if resp.heartbeat_interval_ms > 0 {
		g.heartbeat_interval_ms = resp.heartbeat_interval_ms
	}

	if !resp.assignment_is_null && len(resp.assignment.topic_partitions) > 0 {
		// Replace the cached assignment with the broker's new one.
		for &t in g.assignment {
			delete(t.partitions, g.allocator)
		}
		delete(g.assignment, g.allocator)
		g.assignment = make([]Consumer_Group_Next_Assigned_Topic, len(resp.assignment.topic_partitions), g.allocator)
		for &tp, i in resp.assignment.topic_partitions {
			g.assignment[i].topic_id = tp.topic_id
			g.assignment[i].partitions = make([]i32, len(tp.partitions), g.allocator)
			copy(g.assignment[i].partitions, tp.partitions)
		}
	}
	return nil
}

// consumer_group_next_leave sends a heartbeat with member_epoch = -1,
// the KIP-848 protocol's clean-shutdown signal: the broker rebalances
// the group immediately rather than waiting for the session timeout.
consumer_group_next_leave :: proc(g: ^Consumer_Group_Next) -> Conn_Error {
	g.member_epoch = -1
	return consumer_group_next_heartbeat(g)
}

// consumer_group_next_assignment returns the topic UUIDs and
// partition lists the broker has assigned to this member. Empty
// before the first successful heartbeat.
consumer_group_next_assignment :: proc(g: ^Consumer_Group_Next) -> []Consumer_Group_Next_Assigned_Topic {
	return g.assignment
}

// consumer_group_next_heartbeat_interval reports how long the broker
// suggested the client wait before the next heartbeat. Updated on
// every successful round-trip.
consumer_group_next_heartbeat_interval :: proc(g: ^Consumer_Group_Next) -> time.Duration {
	return time.Duration(g.heartbeat_interval_ms) * time.Millisecond
}

@(private)
build_current_topic_partitions :: proc(g: ^Consumer_Group_Next) -> []consumergroupheartbeat.Request_Topic_Partitions {
	if len(g.assignment) == 0 {
		return nil
	}
	out := make([]consumergroupheartbeat.Request_Topic_Partitions, len(g.assignment), context.temp_allocator)
	for &a, i in g.assignment {
		out[i].topic_id = a.topic_id
		out[i].partitions = make([]i32, len(a.partitions), context.temp_allocator)
		copy(out[i].partitions, a.partitions)
	}
	return out
}
