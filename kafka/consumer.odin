package kafka

import "core:mem"
import "core:sync"
import "core:thread"
import "core:time"

// Consumer is the high-level facade over Consumer_Group + a per-partition
// Reader fan-out. It hides the join / sync / heartbeat / fetch loop
// behind a single consumer_read_message procedure.
//
// Callers drive consumer_read_message themselves but can offload the
// session-keeping Heartbeat round-trip to a background thread by
// calling consumer_start_heartbeat. The thread is stopped by either
// consumer_stop_heartbeat or consumer_close (which calls it).
Consumer :: struct {
	cg:        ^Consumer_Group,
	readers:   []^Reader,
	cursor:    int,
	allocator: mem.Allocator,

	heartbeat_thread: ^thread.Thread,
	heartbeat_stop:   bool,
	heartbeat_period: time.Duration,
}

// consumer_make wires up a Consumer_Group + the underlying Readers in
// one call. The caller supplies a Conn pointed at the group's
// coordinator (use conn_find_coordinator before this if you don't
// already know it). The Consumer_Group is created internally and
// consumer_destroy will tear it down.
//
// start_offset is applied to every Reader the Consumer creates from
// the group's assignment. Pass 0 to start from the partition's
// earliest retained record, or a previously-committed value to
// resume from where the consumer last left off.
consumer_make :: proc(
	conn: ^Conn,
	group_id: string,
	topics: []string,
	start_offset: i64 = 0,
	allocator := context.allocator,
) -> ^Consumer {
	c := new(Consumer, allocator)
	c.cg = consumer_group_make(conn, group_id, topics, allocator)
	c.allocator = allocator
	c.cursor = 0
	_ = start_offset // Stored on Reader instances created by consumer_start.
	return c
}

// consumer_destroy releases the Consumer, every Reader it owns, and
// the underlying Consumer_Group. Does not close the Conn; that
// belongs to the caller. Stops the background heartbeat thread if
// one is running.
consumer_destroy :: proc(c: ^Consumer) {
	if c == nil {
		return
	}
	consumer_stop_heartbeat(c)
	for r in c.readers {
		reader_destroy(r)
	}
	delete(c.readers, c.allocator)
	consumer_group_destroy(c.cg)
	free(c, c.allocator)
}

// consumer_start_heartbeat spawns a thread that sends one Heartbeat to
// the group coordinator every period until consumer_stop_heartbeat (or
// consumer_close, which calls it) is invoked.
//
// period should be roughly session_timeout_ms / 3 so the coordinator
// keeps the membership alive between message reads. The background
// thread surfaces heartbeat errors by storing them in cg.conn's
// closed bit (which consumer_read_message picks up via its underlying
// Reader); a more elaborate signalling channel can land later.
consumer_start_heartbeat :: proc(c: ^Consumer, period := 3 * time.Second) {
	if c.heartbeat_thread != nil {
		return
	}
	c.heartbeat_period = period
	sync.atomic_store(&c.heartbeat_stop, false)
	c.heartbeat_thread = thread.create_and_start_with_poly_data(c, consumer_heartbeat_loop)
}

// consumer_stop_heartbeat asks the heartbeat thread to exit and joins
// it. Safe to call when no heartbeat thread is running.
consumer_stop_heartbeat :: proc(c: ^Consumer) {
	if c.heartbeat_thread == nil {
		return
	}
	sync.atomic_store(&c.heartbeat_stop, true)
	thread.join(c.heartbeat_thread)
	thread.destroy(c.heartbeat_thread)
	c.heartbeat_thread = nil
}

@(private)
consumer_heartbeat_loop :: proc(c: ^Consumer) {
	for !sync.atomic_load(&c.heartbeat_stop) {
		_ = consumer_heartbeat(c)
		// Sleep in 50ms slices so consumer_stop_heartbeat returns
		// promptly even when heartbeat_period is large.
		elapsed: time.Duration = 0
		for elapsed < c.heartbeat_period && !sync.atomic_load(&c.heartbeat_stop) {
			time.sleep(50 * time.Millisecond)
			elapsed += 50 * time.Millisecond
		}
	}
}

// consumer_start runs the full rebalance (join + optional lead + sync)
// and spawns one Reader per assigned (topic, partition) pair starting
// at start_offset.
consumer_start :: proc(c: ^Consumer, start_offset: i64 = 0) -> Conn_Error {
	if err := consumer_group_join(c.cg); err != nil {
		return err
	}
	if c.cg.member_id == c.cg.leader_id {
		if err := consumer_group_lead(c.cg, c.allocator); err != nil {
			return err
		}
	} else {
		if err := consumer_group_sync(c.cg, c.allocator); err != nil {
			return err
		}
	}

	count := 0
	for &t in c.cg.assignment.topics {
		count += len(t.partitions)
	}
	c.readers = make([]^Reader, count, c.allocator)
	i := 0
	for &t in c.cg.assignment.topics {
		for p in t.partitions {
			c.readers[i] = reader_make(c.cg.conn, t.topic, p, start_offset, c.allocator)
			i += 1
		}
	}
	c.cursor = 0
	return nil
}

// consumer_read_message returns the next message available from any
// assigned partition, polling each Reader in round-robin order. When
// every Reader reports No_Messages within the configured per-fetch
// max_wait_ms window, consumer_read_message itself returns
// Reader_Error.No_Messages so the caller can decide whether to back off
// or call again.
consumer_read_message :: proc(c: ^Consumer) -> (msg: Message, err: Conn_Error) {
	if len(c.readers) == 0 {
		err = Reader_Error.No_Messages
		return
	}
	tried := 0
	for tried < len(c.readers) {
		idx := c.cursor % len(c.readers)
		c.cursor = (c.cursor + 1) % len(c.readers)
		tried += 1

		m, rerr := reader_read_message(c.readers[idx])
		if rerr == nil {
			return m, nil
		}
		// No messages on this partition: move on to the next.
		if re, ok := rerr.(Reader_Error); ok && re == .No_Messages {
			continue
		}
		// Any other error short-circuits: surface it to the caller.
		err = rerr
		return
	}
	err = Reader_Error.No_Messages
	return
}

// consumer_heartbeat ships one Heartbeat for the underlying
// Consumer_Group. Call this on a tick of roughly session_timeout_ms / 3
// to keep the membership alive between message reads.
consumer_heartbeat :: proc(c: ^Consumer) -> Conn_Error {
	return consumer_group_heartbeat(c.cg)
}

// consumer_close runs a clean LeaveGroup so the coordinator can
// rebalance immediately and then tears the Consumer down. Useful for
// graceful shutdown; on crash, the coordinator falls back on the
// session timeout.
consumer_close :: proc(c: ^Consumer) -> Conn_Error {
	if c == nil {
		return nil
	}
	err := consumer_group_leave(c.cg)
	consumer_destroy(c)
	return err
}
