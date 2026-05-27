package kafka

import "core:mem"

import proto "../protocol"
import "../protocol/produce"

// REQUIRED_ACKS_NONE asks the broker to acknowledge the produce request as
// soon as it has been written to the network buffer. The broker does not
// confirm that any replica has the record. Lowest latency, weakest
// durability guarantee; should not be used for data the application
// cannot afford to lose.
REQUIRED_ACKS_NONE :: i16(0)

// REQUIRED_ACKS_ONE asks the broker to wait until the leader has written
// the record to its local log before returning. Replicas may or may not
// have it yet.
REQUIRED_ACKS_ONE :: i16(1)

// REQUIRED_ACKS_ALL asks the broker to wait until every in-sync replica
// has written the record. Highest durability, highest latency.
REQUIRED_ACKS_ALL :: i16(-1)

// DEFAULT_PRODUCE_TIMEOUT_MS is the request-timeout the broker uses for a
// single produce request when the Writer does not override it.
DEFAULT_PRODUCE_TIMEOUT_MS :: i32(10_000)

// Writer publishes a stream of Messages to a single Kafka topic.
//
// Phase 2 ships an MVP Writer: the caller supplies an already-dialed Conn
// pointed at any broker in the cluster and tells the Writer the topic's
// partition count at construction. There is no batching, no async mode,
// and no automatic retries. A single writer_write_messages call performs
// one Produce round-trip carrying every supplied message; the balancer
// decides which partition each message lands in.
//
// Multi-broker awareness (leader discovery via Metadata, redialing on
// leader changes, connection pooling) is deferred to a follow-up commit
// that introduces a Transport abstraction. Batching, async mode, and
// retries come after that.
Writer :: struct {
	conn:            ^Conn,
	topic:           string,
	partition_count: i32,
	balancer:        Balancer,
	required_acks:   i16,
	timeout_ms:      i32,

	// default_round_robin backs balancer when the caller does not supply
	// their own. Owned by the Writer.
	default_round_robin: Round_Robin,

	allocator: mem.Allocator,
}

// writer_make constructs a Writer that publishes to topic via conn. The
// caller retains ownership of conn; the Writer does not close it on
// writer_destroy.
//
// partition_count tells the Writer how many partitions the topic has.
// Pass a positive value to skip discovery; pass 0 (or any non-positive)
// to ask the Writer to look up the count itself via a Metadata request
// on its first writer_write_messages call. Auto-discovery caches the
// result for the lifetime of the Writer.
writer_make :: proc(
	conn: ^Conn,
	topic: string,
	partition_count: i32,
	allocator := context.allocator,
) -> ^Writer {
	w := new(Writer, allocator)
	w.conn = conn
	w.topic = topic
	w.partition_count = partition_count
	w.balancer = round_robin_to_balancer(&w.default_round_robin)
	w.required_acks = REQUIRED_ACKS_ALL
	w.timeout_ms = DEFAULT_PRODUCE_TIMEOUT_MS
	w.allocator = allocator
	return w
}

// writer_make_auto constructs a Writer that discovers the topic's
// partition count automatically on the first writer_write_messages call.
// Equivalent to writer_make(conn, topic, 0, allocator) but reads
// more clearly at call sites where the caller does not happen to know
// the partition layout in advance.
writer_make_auto :: proc(conn: ^Conn, topic: string, allocator := context.allocator) -> ^Writer {
	return writer_make(conn, topic, 0, allocator)
}

// writer_destroy releases the Writer struct itself. The underlying Conn
// belongs to the caller and is not closed; release it explicitly with
// conn_close.
writer_destroy :: proc(w: ^Writer) {
	if w == nil {
		return
	}
	free(w, w.allocator)
}

// writer_set_balancer replaces the Writer's partition balancer. The
// previous balancer's state (if any) is discarded but the caller-owned
// state behind the new balancer is not copied; the caller must keep it
// alive for as long as the Writer holds the pointer.
writer_set_balancer :: proc(w: ^Writer, b: Balancer) {
	w.balancer = b
}

// writer_discover_partitions issues a Metadata request through w.conn to
// learn how many partitions the topic has and caches the result on w.
// Called lazily from writer_write_messages when partition_count was not
// set explicitly at writer_make time. Returns Error.Unknown_Topic_Or_Partition
// if the broker does not know the topic.
@(private)
writer_discover_partitions :: proc(w: ^Writer) -> Conn_Error {
	topics := []string{w.topic}
	resp, err := conn_metadata(w.conn, topics, context.temp_allocator)
	defer metadata_response_destroy(&resp, context.temp_allocator)
	if err != nil {
		return err
	}
	for &t in resp.topics {
		if t.name != w.topic {
			continue
		}
		if t.error_code != 0 {
			return Error(t.error_code)
		}
		w.partition_count = i32(len(t.partitions))
		return nil
	}
	return Error.Unknown_Topic_Or_Partition
}

// writer_write_messages publishes msgs to the topic the Writer is bound
// to. Messages are grouped by partition (chosen via the Writer's
// balancer), each group is wrapped in a v2 RecordBatch, and the whole set
// is shipped in a single Produce v3 request.
//
// On success the broker has acknowledged the request at the configured
// required_acks level and any per-partition errors are surfaced via the
// returned Conn_Error. The first failing partition's error code wins; a
// future revision will expose per-partition results so callers can retry
// at finer granularity.
writer_write_messages :: proc(w: ^Writer, msgs: []Message) -> Conn_Error {
	if len(msgs) == 0 {
		return nil
	}
	if w.partition_count <= 0 {
		if err := writer_discover_partitions(w); err != nil {
			return err
		}
	}

	partitions := make([]i32, w.partition_count, context.temp_allocator)
	for i in 0 ..< int(w.partition_count) {
		partitions[i] = i32(i)
	}

	// Assign each message to a partition via the balancer.
	assignments := make([]i32, len(msgs), context.temp_allocator)
	for i in 0 ..< len(msgs) {
		assignments[i] = balancer_balance(&w.balancer, &msgs[i], partitions)
	}

	// Group message indices by partition.
	groups := make(map[i32][dynamic]int, 0, context.temp_allocator)
	for partition, i in assignments {
		list, ok := groups[partition]
		if !ok {
			list = make([dynamic]int, context.temp_allocator)
		}
		append(&list, i)
		groups[partition] = list
	}

	// Encode each group as a v2 RecordBatch and assemble the Produce
	// request body.
	req_partitions := make([dynamic]produce.Request_Partition, context.temp_allocator)
	encoded_batches := make([dynamic][]u8, context.temp_allocator)
	defer for batch in encoded_batches do delete(batch, w.allocator)

	// Iterate partitions in numeric order rather than relying on map
	// iteration order so the encoded request body is deterministic
	// across runs. Brokers accept any order, but determinism makes
	// hex-dumps and test assertions sane.
	for p in 0 ..< int(w.partition_count) {
		partition := i32(p)
		indices, has := groups[partition]
		if !has {
			continue
		}
		records := make([]proto.Record, len(indices), context.temp_allocator)
		for msg_idx, i in indices {
			records[i] = proto.Record {
				time    = msgs[msg_idx].time,
				key     = msgs[msg_idx].key,
				value   = msgs[msg_idx].value,
				headers = msgs[msg_idx].headers,
			}
		}

		batch := proto.Record_Batch {
			base_offset            = 0,
			partition_leader_epoch = -1,
			producer_id            = -1,
			producer_epoch         = -1,
			base_sequence          = -1,
			records                = records,
		}

		batch_writer := proto.wire_writer_make(w.allocator)
		if eerr := proto.encode_record_batch_v2(&batch_writer, &batch); eerr != .None {
			proto.wire_writer_destroy(&batch_writer)
			return eerr
		}
		// Hand ownership of the wire_writer buffer to encoded_batches so we
		// keep it alive across the call.
		batch_bytes := make([]u8, len(proto.wire_writer_bytes(&batch_writer)), w.allocator)
		copy(batch_bytes, proto.wire_writer_bytes(&batch_writer))
		proto.wire_writer_destroy(&batch_writer)
		append(&encoded_batches, batch_bytes)

		append(&req_partitions, produce.Request_Partition {
			partition  = partition,
			record_set = batch_bytes,
		})
	}

	req := produce.Request {
		transactional_id_is_null = true,
		acks                     = w.required_acks,
		timeout                  = w.timeout_ms,
		topics                   = []produce.Request_Topic {
			{
				topic      = w.topic,
				partitions = req_partitions[:],
			},
		},
	}

	body_writer := proto.wire_writer_make(w.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if eerr := produce.encode_request(&body_writer, &req, 3); eerr != .None {
		return eerr
	}

	response, nerr := conn_round_trip(w.conn, proto.Api_Key.Produce, 3, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(response, w.conn.allocator)

	r := proto.wire_reader_make(response)
	resp, werr := produce.decode_response(&r, 3, context.temp_allocator)
	if werr != .None {
		return werr
	}
	defer produce.response_destroy(&resp, context.temp_allocator)

	// Surface the first per-partition broker error code if any.
	for &topic in resp.topics {
		for &part in topic.partitions {
			if part.error_code != 0 {
				return Error(part.error_code)
			}
		}
	}
	return nil
}
