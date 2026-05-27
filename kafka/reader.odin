package kafka

import "core:mem"

import proto "../protocol"
import "../protocol/fetch"

// DEFAULT_FETCH_MIN_BYTES is the smallest payload the broker will return
// from a Fetch request before max_wait_ms elapses. Setting it to one byte
// means the broker may return as soon as any new record is available.
DEFAULT_FETCH_MIN_BYTES :: i32(1)

// DEFAULT_FETCH_MAX_BYTES caps the total bytes the broker may return in a
// single Fetch response. Fifty megabytes mirrors upstream's default.
DEFAULT_FETCH_MAX_BYTES :: i32(50 * 1024 * 1024)

// DEFAULT_PARTITION_FETCH_MAX_BYTES caps the bytes the broker will return
// for any single partition within a Fetch request. One megabyte mirrors
// upstream's default and prevents one partition from monopolizing a fetch.
DEFAULT_PARTITION_FETCH_MAX_BYTES :: i32(1 * 1024 * 1024)

// DEFAULT_MAX_WAIT_MS is the longest the broker is allowed to block a
// Fetch waiting for enough data to satisfy fetch_min_bytes. Five hundred
// ms gives reasonably responsive polling without spinning.
DEFAULT_MAX_WAIT_MS :: i32(500)

// Reader consumes messages from a single (topic, partition) pair.
//
// The Phase 2 MVP Reader operates against a caller-supplied Conn pointed
// at the partition's leader broker. Each reader_read_message call returns
// the next record in the internal batch buffer, fetching a fresh batch
// from the broker when the current one is exhausted. Returned Message
// fields (key, value, headers) borrow from the Reader's internal batch
// buffer and remain valid only until the next reader_read_message call
// (which may refill the buffer) or reader_destroy.
//
// Multi-broker leader rediscovery, consumer-group offset commit, and a
// background fetch loop are deferred to follow-up commits.
Reader :: struct {
	conn:           ^Conn,
	topic:          string,
	partition:      i32,
	offset:         i64,
	high_watermark: i64,

	fetch_min_bytes:           i32,
	fetch_max_bytes:           i32,
	partition_fetch_max_bytes: i32,
	max_wait_ms:               i32,

	// batch holds the most recently fetched RecordBatch. batch_pos is the
	// index of the next record to return; when batch_pos == len(records)
	// we refetch.
	batch:       proto.Record_Batch,
	batch_valid: bool,
	batch_pos:   int,

	allocator: mem.Allocator,
}

// reader_make constructs a Reader bound to (topic, partition) on conn,
// positioned at start_offset. The caller retains ownership of conn; the
// Reader does not close it on reader_destroy.
reader_make :: proc(
	conn: ^Conn,
	topic: string,
	partition: i32,
	start_offset: i64,
	allocator := context.allocator,
) -> ^Reader {
	r := new(Reader, allocator)
	r.conn = conn
	r.topic = topic
	r.partition = partition
	r.offset = start_offset
	r.fetch_min_bytes = DEFAULT_FETCH_MIN_BYTES
	r.fetch_max_bytes = DEFAULT_FETCH_MAX_BYTES
	r.partition_fetch_max_bytes = DEFAULT_PARTITION_FETCH_MAX_BYTES
	r.max_wait_ms = DEFAULT_MAX_WAIT_MS
	r.allocator = allocator
	return r
}

// reader_destroy releases the Reader and any batch it has cached. The
// underlying Conn belongs to the caller and is not closed.
reader_destroy :: proc(r: ^Reader) {
	if r == nil {
		return
	}
	if r.batch_valid {
		proto.record_batch_destroy(&r.batch, r.allocator)
	}
	free(r, r.allocator)
}

// reader_offset returns the next offset reader_read_message will attempt
// to read from. Callers can persist this value to resume later.
reader_offset :: proc(r: ^Reader) -> i64 {
	return r.offset
}

// reader_high_watermark returns the highest offset the partition reported
// in the most recent Fetch response. Returns zero before the first fetch.
reader_high_watermark :: proc(r: ^Reader) -> i64 {
	return r.high_watermark
}

// reader_read_message returns the next message from the partition.
//
// On success the returned Message borrows its key, value, and headers
// from the Reader's internal batch buffer; the borrow is valid only
// until the next reader_read_message call or reader_destroy. Callers
// that need to retain a message past those points must clone its bytes.
//
// When the broker has no records to deliver before max_wait_ms expires
// reader_read_message returns Reader_Error.No_Messages so the caller can
// either back off or call again. A reader sitting at an out-of-range
// offset returns Reader_Error.Offset_Out_Of_Range and does not advance.
reader_read_message :: proc(r: ^Reader) -> (msg: Message, err: Conn_Error) {
	if r.batch_valid && r.batch_pos < len(r.batch.records) {
		return reader_take_buffered_message(r), nil
	}

	if err = reader_fetch(r); err != nil {
		return
	}
	if !r.batch_valid || len(r.batch.records) == 0 {
		err = Reader_Error.No_Messages
		return
	}
	r.batch_pos = 0
	return reader_take_buffered_message(r), nil
}

@(private)
reader_take_buffered_message :: proc(r: ^Reader) -> Message {
	rec := r.batch.records[r.batch_pos]
	r.batch_pos += 1
	r.offset = rec.offset + 1
	return Message {
		topic            = r.topic,
		partition        = int(r.partition),
		offset           = rec.offset,
		high_water_mark  = r.high_watermark,
		key              = rec.key,
		value            = rec.value,
		headers          = rec.headers,
		time             = rec.time,
	}
}

// reader_fetch issues a single Fetch v5 request for the Reader's current
// (topic, partition, offset) and replaces r.batch with the decoded result.
// Callers should treat reader_fetch as an implementation detail of
// reader_read_message; it is exposed only so test code can drive a fetch
// independently of the message stream.
@(private)
reader_fetch :: proc(r: ^Reader) -> Conn_Error {
	req := fetch.Request {
		replica_id      = -1,
		max_wait_time   = r.max_wait_ms,
		min_bytes       = r.fetch_min_bytes,
		max_bytes       = r.fetch_max_bytes,
		isolation_level = 0,
		topics = []fetch.Request_Topic {
			{
				topic = r.topic,
				partitions = []fetch.Request_Partition {
					{
						partition            = r.partition,
						current_leader_epoch = -1,
						fetch_offset         = r.offset,
						log_start_offset     = -1,
						partition_max_bytes  = r.partition_fetch_max_bytes,
					},
				},
			},
		},
	}

	body_writer := proto.wire_writer_make(r.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if eerr := fetch.encode_request(&body_writer, &req, 5); eerr != .None {
		return eerr
	}

	response, nerr := conn_round_trip(r.conn, proto.Api_Key.Fetch, 5, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(response, r.conn.allocator)

	rr := proto.wire_reader_make(response)
	resp, werr := fetch.decode_response(&rr, 5, r.allocator)
	if werr != .None {
		return werr
	}
	defer fetch.response_destroy(&resp, r.allocator)

	// Find our (topic, partition) in the response.
	for &topic in resp.topics {
		if topic.topic != r.topic {
			continue
		}
		for &p in topic.partitions {
			if p.partition != r.partition {
				continue
			}
			if p.error_code != 0 {
				if i16(Error.Offset_Out_Of_Range) == p.error_code {
					return Reader_Error.Offset_Out_Of_Range
				}
				return Error(p.error_code)
			}
			r.high_watermark = p.high_watermark
			if r.batch_valid {
				proto.record_batch_destroy(&r.batch, r.allocator)
				r.batch_valid = false
			}
			if len(p.record_set) == 0 {
				return nil
			}
			batch_reader := proto.wire_reader_make(p.record_set)
			batch, berr := proto.decode_record_batch_v2(&batch_reader, r.allocator)
			if berr != .None {
				return berr
			}
			r.batch = batch
			r.batch_valid = true
			r.batch_pos = 0
			return nil
		}
	}
	return Reader_Error.No_Messages
}
