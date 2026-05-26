// Package produce implements the Kafka Produce request and response types
// for protocol versions v0 through v8.
//
// Produce is the API a client uses to publish records to a topic-partition.
// Each request carries one or more (topic, partition, record set) tuples;
// the broker returns the assigned base offset (or an error) for every
// partition. The records field is treated as raw, pre-encoded bytes here:
// callers compose a v2 RecordBatch via the protocol package's
// encode_record_batch_v2 procedure and pass the resulting buffer in
// Request_Partition.record_set.
package produce

import proto ".."

// Min_Version is the lowest Produce protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest Produce protocol version this package
// implements.
Max_Version :: i16(8)

// Request is the Produce request.
//
// transactional_id is honored on v3 and above; on v0-v2 the field is
// ignored on encode and forced to is_null on decode.
//
// acks selects the broker's acknowledgement mode: 0 = fire and forget,
// 1 = leader ack, -1 = full ISR ack. The broker omits the response when
// acks == 0.
//
// timeout is the maximum number of milliseconds the broker will wait
// before responding (only meaningful for acks == -1).
Request :: struct {
	transactional_id:         string,
	transactional_id_is_null: bool,
	acks:                     i16,
	timeout:                  i32,
	topics:                   []Request_Topic,
}

// Request_Topic carries one or more partitions worth of records for a
// single topic.
Request_Topic :: struct {
	topic:      string,
	partitions: []Request_Partition,
}

// Request_Partition carries the pre-encoded record-set bytes destined for
// one partition of a topic. The bytes must already be a fully-formed Kafka
// record batch (typically produced by protocol.encode_record_batch_v2).
Request_Partition :: struct {
	partition:           i32,
	record_set:          []u8,
	record_set_is_null:  bool,
}

// request_destroy releases every slice owned by req and the strings owned
// by topics/partitions. Provided so callers that built a Request via the
// decoder can free it symmetrically. It is safe to call on a
// partially-populated Request.
request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.transactional_id) > 0 do delete(req.transactional_id, allocator)
	req.transactional_id = ""
	for &topic in req.topics {
		if len(topic.topic) > 0 do delete(topic.topic, allocator)
		for &p in topic.partitions {
			if p.record_set != nil do delete(p.record_set, allocator)
		}
		delete(topic.partitions, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

// request_api_key returns the Kafka API key (Produce).
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Produce
}

// encode_request writes a Produce request body to w according to version.
encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	if version >= 3 {
		proto.write_string(w, req.transactional_id, req.transactional_id_is_null) or_return
	}
	proto.write_i16(w, req.acks)
	proto.write_i32(w, req.timeout)
	proto.write_array_len(w, len(req.topics)) or_return
	for &topic in req.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			proto.write_bytes(w, p.record_set, p.record_set_is_null) or_return
		}
	}
	return .None
}

// decode_request reads a Produce request body from r according to version.
// The returned Request owns every string and slice it references; call
// request_destroy to free them. On any non-.None error the partial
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
	if version >= 3 {
		tid, tid_is_null := proto.read_string_clone(r, allocator) or_return
		req.transactional_id = tid
		req.transactional_id_is_null = tid_is_null
	} else {
		req.transactional_id_is_null = true
	}
	req.acks = proto.read_i16(r) or_return
	req.timeout = proto.read_i32(r) or_return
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
					req.topics[i].partitions[j].partition = proto.read_i32(r) or_return
					rs, rs_is_null := proto.read_bytes_clone(r, allocator) or_return
					req.topics[i].partitions[j].record_set = rs
					req.topics[i].partitions[j].record_set_is_null = rs_is_null
				}
			}
		}
	}
	return
}

// Response is the parsed Produce response. throttle_time_ms is populated
// only on v1 and above; record_errors and the per-partition error_message
// fields are populated only on v8.
Response :: struct {
	topics:           []Response_Topic,
	throttle_time_ms: i32,
}

// Response_Topic carries the per-partition status for one topic.
Response_Topic :: struct {
	topic:      string,
	partitions: []Response_Partition,
}

// Response_Partition describes the outcome of the produce attempt for one
// partition. base_offset is the offset the broker assigned to the first
// record in the batch; log_append_time and log_start_offset are populated
// on v2 and v5 respectively; record_errors and error_message are only set
// on v8.
Response_Partition :: struct {
	partition:               i32,
	error_code:              i16,
	base_offset:             i64,
	log_append_time:         i64,
	log_start_offset:        i64,
	record_errors:           []Response_Error,
	error_message:           string,
	error_message_is_null:   bool,
}

// Response_Error attaches a per-record diagnostic to a partition response.
// Populated only on v8 of the Produce protocol.
Response_Error :: struct {
	batch_index:                 i32,
	batch_index_error_message:   string,
	batch_index_msg_is_null:     bool,
}

// response_destroy releases every string and slice the response owns. It
// is safe to call on a partially-populated Response.
response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &topic in resp.topics {
		if len(topic.topic) > 0 do delete(topic.topic, allocator)
		for &p in topic.partitions {
			for &re in p.record_errors {
				if len(re.batch_index_error_message) > 0 do delete(re.batch_index_error_message, allocator)
			}
			delete(p.record_errors, allocator)
			if len(p.error_message) > 0 do delete(p.error_message, allocator)
		}
		delete(topic.partitions, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

// response_api_key returns the Kafka API key (Produce).
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Produce
}

// encode_response writes a Produce response body to w according to version.
encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(resp.topics)) or_return
	for &topic in resp.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			proto.write_i16(w, p.error_code)
			proto.write_i64(w, p.base_offset)
			if version >= 2 {
				proto.write_i64(w, p.log_append_time)
			}
			if version >= 5 {
				proto.write_i64(w, p.log_start_offset)
			}
			if version >= 8 {
				proto.write_array_len(w, len(p.record_errors)) or_return
				for &re in p.record_errors {
					proto.write_i32(w, re.batch_index)
					proto.write_string(w, re.batch_index_error_message, re.batch_index_msg_is_null) or_return
				}
				proto.write_string(w, p.error_message, p.error_message_is_null) or_return
			}
		}
	}
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	return .None
}

// decode_response reads a Produce response body from r according to
// version. The returned Response owns every string and slice it
// references; call response_destroy to release them. On any non-.None
// error the partial allocations are released and the returned Response is
// reset to its zero value so the caller never inherits an undelivered
// response.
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
					p.base_offset = proto.read_i64(r) or_return
					if version >= 2 {
						p.log_append_time = proto.read_i64(r) or_return
					}
					if version >= 5 {
						p.log_start_offset = proto.read_i64(r) or_return
					}
					if version >= 8 {
						errs_n, _ := proto.read_array_len(r) or_return
						if errs_n > 0 {
							p.record_errors = make([]Response_Error, int(errs_n), allocator)
							for k in 0 ..< int(errs_n) {
								p.record_errors[k].batch_index = proto.read_i32(r) or_return
								m, m_is_null := proto.read_string_clone(r, allocator) or_return
								p.record_errors[k].batch_index_error_message = m
								p.record_errors[k].batch_index_msg_is_null = m_is_null
							}
						}
						em, em_is_null := proto.read_string_clone(r, allocator) or_return
						p.error_message = em
						p.error_message_is_null = em_is_null
					}
				}
			}
		}
	}
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	return
}
