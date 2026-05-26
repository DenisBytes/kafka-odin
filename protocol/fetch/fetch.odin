// Package fetch implements the Kafka Fetch request and response types for
// protocol versions v0 through v11.
//
// Fetch is the API a client uses to consume records from a topic-partition.
// Each request carries a set of topic-partition fetch positions plus
// per-version session, isolation, and rack metadata; the broker responds
// with the high watermark, the last stable offset, any aborted transactions,
// and the record-set bytes for each partition.
//
// As in the produce package, record-set bytes are kept opaque: callers
// decode each partition's record_set via the protocol package's
// decode_record_batch_v2 procedure when they need to inspect records.
package fetch

import proto ".."

// Min_Version is the lowest Fetch protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest Fetch protocol version this package
// implements.
Max_Version :: i16(11)

// Request is the Fetch request. All fields named below correspond to the
// upstream Go RequestXxx fields; the per-version wire layout is implemented
// inside encode_request and decode_request.
Request :: struct {
	replica_id:        i32,
	max_wait_time:     i32,
	min_bytes:         i32,
	max_bytes:         i32,
	isolation_level:   i8,
	session_id:        i32,
	session_epoch:     i32,
	topics:            []Request_Topic,
	forgotten_topics:  []Request_Forgotten_Topic,
	rack_id:           string,
}

// Request_Topic carries one or more partitions worth of fetch positions for
// a single topic.
Request_Topic :: struct {
	topic:      string,
	partitions: []Request_Partition,
}

// Request_Partition describes the fetch position for a single partition.
Request_Partition :: struct {
	partition:            i32,
	current_leader_epoch: i32,
	fetch_offset:         i64,
	log_start_offset:     i64,
	partition_max_bytes:  i32,
}

// Request_Forgotten_Topic identifies a topic-partition the client wants
// dropped from an existing fetch session (v7+).
Request_Forgotten_Topic :: struct {
	topic:      string,
	partitions: []i32,
}

// request_destroy releases every string and slice the request owns. It is
// safe to call on a partially-populated Request.
request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &topic in req.topics {
		if len(topic.topic) > 0 do delete(topic.topic, allocator)
		delete(topic.partitions, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil

	for &ft in req.forgotten_topics {
		if len(ft.topic) > 0 do delete(ft.topic, allocator)
		delete(ft.partitions, allocator)
	}
	delete(req.forgotten_topics, allocator)
	req.forgotten_topics = nil

	if len(req.rack_id) > 0 do delete(req.rack_id, allocator)
	req.rack_id = ""
}

// request_api_key returns the Kafka API key (Fetch).
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Fetch
}

// encode_request writes a Fetch request body to w according to version.
encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, req.replica_id)
	proto.write_i32(w, req.max_wait_time)
	proto.write_i32(w, req.min_bytes)
	if version >= 3 {
		proto.write_i32(w, req.max_bytes)
	}
	if version >= 4 {
		proto.write_i8(w, req.isolation_level)
	}
	if version >= 7 {
		proto.write_i32(w, req.session_id)
		proto.write_i32(w, req.session_epoch)
	}

	proto.write_array_len(w, len(req.topics)) or_return
	for &topic in req.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			if version >= 9 {
				proto.write_i32(w, p.current_leader_epoch)
			}
			proto.write_i64(w, p.fetch_offset)
			if version >= 5 {
				proto.write_i64(w, p.log_start_offset)
			}
			proto.write_i32(w, p.partition_max_bytes)
		}
	}

	if version >= 7 {
		proto.write_array_len(w, len(req.forgotten_topics)) or_return
		for &ft in req.forgotten_topics {
			proto.write_string(w, ft.topic) or_return
			proto.write_array_len(w, len(ft.partitions)) or_return
			for p in ft.partitions {
				proto.write_i32(w, p)
			}
		}
	}

	if version >= 11 {
		proto.write_string(w, req.rack_id) or_return
	}

	return .None
}

// decode_request reads a Fetch request body from r according to version.
// The returned Request owns every string and slice it references; call
// request_destroy to release them. On any non-.None error the partial
// allocations are released and the returned Request is reset to its zero
// value so the caller never inherits an undelivered request.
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
	req.replica_id = proto.read_i32(r) or_return
	req.max_wait_time = proto.read_i32(r) or_return
	req.min_bytes = proto.read_i32(r) or_return
	if version >= 3 {
		req.max_bytes = proto.read_i32(r) or_return
	}
	if version >= 4 {
		req.isolation_level = proto.read_i8(r) or_return
	}
	if version >= 7 {
		req.session_id = proto.read_i32(r) or_return
		req.session_epoch = proto.read_i32(r) or_return
	}

	topics_n, _ := proto.read_array_len(r) or_return
	if topics_n > 0 {
		req.topics = make([]Request_Topic, int(topics_n), allocator)
		for i in 0 ..< int(topics_n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topics[i].topic = name
			parts_n, _ := proto.read_array_len(r) or_return
			if parts_n > 0 {
				req.topics[i].partitions = make([]Request_Partition, int(parts_n), allocator)
				for j in 0 ..< int(parts_n) {
					p := &req.topics[i].partitions[j]
					p.partition = proto.read_i32(r) or_return
					if version >= 9 {
						p.current_leader_epoch = proto.read_i32(r) or_return
					}
					p.fetch_offset = proto.read_i64(r) or_return
					if version >= 5 {
						p.log_start_offset = proto.read_i64(r) or_return
					}
					p.partition_max_bytes = proto.read_i32(r) or_return
				}
			}
		}
	}

	if version >= 7 {
		ft_n, _ := proto.read_array_len(r) or_return
		if ft_n > 0 {
			req.forgotten_topics = make([]Request_Forgotten_Topic, int(ft_n), allocator)
			for i in 0 ..< int(ft_n) {
				name, _ := proto.read_string_clone(r, allocator) or_return
				req.forgotten_topics[i].topic = name
				ps_n, _ := proto.read_array_len(r) or_return
				if ps_n > 0 {
					req.forgotten_topics[i].partitions = make([]i32, int(ps_n), allocator)
					for j in 0 ..< int(ps_n) {
						req.forgotten_topics[i].partitions[j] = proto.read_i32(r) or_return
					}
				}
			}
		}
	}

	if version >= 11 {
		rack, _ := proto.read_string_clone(r, allocator) or_return
		req.rack_id = rack
	}
	return
}

// Response is the parsed Fetch response. throttle_time_ms is populated only
// on v1+; error_code and session_id are populated only on v7+.
Response :: struct {
	throttle_time_ms: i32,
	error_code:       i16,
	session_id:       i32,
	topics:           []Response_Topic,
}

// Response_Topic carries the per-partition status for one topic.
Response_Topic :: struct {
	topic:      string,
	partitions: []Response_Partition,
}

// Response_Partition describes the fetch outcome for a single partition.
// last_stable_offset / aborted_transactions are populated on v4+,
// log_start_offset on v5+, preferred_read_replica on v11 only.
// record_set carries the opaque pre-encoded batch bytes (which the caller
// is expected to feed to decode_record_batch_v2 when records are needed).
Response_Partition :: struct {
	partition:              i32,
	error_code:             i16,
	high_watermark:         i64,
	last_stable_offset:     i64,
	log_start_offset:       i64,
	aborted_transactions:   []Response_Transaction,
	preferred_read_replica: i32,
	record_set:             []u8,
	record_set_is_null:     bool,
}

// Response_Transaction identifies an aborted transaction the consumer must
// filter out when read_committed isolation is in use. Populated on v4+.
Response_Transaction :: struct {
	producer_id:  i64,
	first_offset: i64,
}

// response_destroy releases every string and slice the response owns. It
// is safe to call on a partially-populated Response.
response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &topic in resp.topics {
		if len(topic.topic) > 0 do delete(topic.topic, allocator)
		for &p in topic.partitions {
			delete(p.aborted_transactions, allocator)
			if p.record_set != nil do delete(p.record_set, allocator)
		}
		delete(topic.partitions, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

// response_api_key returns the Kafka API key (Fetch).
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Fetch
}

// encode_response writes a Fetch response body to w according to version.
encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	if version >= 7 {
		proto.write_i16(w, resp.error_code)
		proto.write_i32(w, resp.session_id)
	}
	proto.write_array_len(w, len(resp.topics)) or_return
	for &topic in resp.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			proto.write_i16(w, p.error_code)
			proto.write_i64(w, p.high_watermark)
			if version >= 4 {
				proto.write_i64(w, p.last_stable_offset)
			}
			if version >= 5 {
				proto.write_i64(w, p.log_start_offset)
			}
			if version >= 4 {
				proto.write_array_len(w, len(p.aborted_transactions)) or_return
				for &tx in p.aborted_transactions {
					proto.write_i64(w, tx.producer_id)
					proto.write_i64(w, tx.first_offset)
				}
			}
			if version >= 11 {
				proto.write_i32(w, p.preferred_read_replica)
			}
			proto.write_bytes(w, p.record_set, p.record_set_is_null) or_return
		}
	}
	return .None
}

// decode_response reads a Fetch response body from r according to version.
// The returned Response owns every string and slice it references; call
// response_destroy to release them. On any non-.None error the partial
// allocations are released and the returned Response is reset to its zero
// value so the caller never inherits an undelivered response.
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
	if version >= 7 {
		resp.error_code = proto.read_i16(r) or_return
		resp.session_id = proto.read_i32(r) or_return
	}
	topics_n, _ := proto.read_array_len(r) or_return
	if topics_n > 0 {
		resp.topics = make([]Response_Topic, int(topics_n), allocator)
		for i in 0 ..< int(topics_n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.topics[i].topic = name
			parts_n, _ := proto.read_array_len(r) or_return
			if parts_n > 0 {
				resp.topics[i].partitions = make([]Response_Partition, int(parts_n), allocator)
				for j in 0 ..< int(parts_n) {
					p := &resp.topics[i].partitions[j]
					p.partition = proto.read_i32(r) or_return
					p.error_code = proto.read_i16(r) or_return
					p.high_watermark = proto.read_i64(r) or_return
					if version >= 4 {
						p.last_stable_offset = proto.read_i64(r) or_return
					}
					if version >= 5 {
						p.log_start_offset = proto.read_i64(r) or_return
					}
					if version >= 4 {
						tx_n, _ := proto.read_array_len(r) or_return
						if tx_n > 0 {
							p.aborted_transactions = make([]Response_Transaction, int(tx_n), allocator)
							for k in 0 ..< int(tx_n) {
								p.aborted_transactions[k].producer_id = proto.read_i64(r) or_return
								p.aborted_transactions[k].first_offset = proto.read_i64(r) or_return
							}
						}
					}
					if version >= 11 {
						p.preferred_read_replica = proto.read_i32(r) or_return
					}
					rs, rs_is_null := proto.read_bytes_clone(r, allocator) or_return
					p.record_set = rs
					p.record_set_is_null = rs_is_null
				}
			}
		}
	}
	return
}
