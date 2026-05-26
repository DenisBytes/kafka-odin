// Package listoffsets implements the Kafka ListOffsets request and response
// types for protocol versions v1 through v5.
//
// ListOffsets returns the earliest, latest, or by-timestamp offset for a
// set of topic-partitions. Clients use it to discover starting positions
// when joining a partition (sentinel timestamps -2 for earliest and -1 for
// latest) and to locate the offset corresponding to a wall-clock time.
//
// Like upstream, this package skips v0 of the API: v0 returned multiple
// offsets in a single response and made little sense after kafka 0.10
// shipped v1.
package listoffsets

import proto ".."

// Min_Version is the lowest ListOffsets protocol version this package
// implements. v0 is deliberately skipped; see the package documentation.
Min_Version :: i16(1)

// Max_Version is the highest ListOffsets protocol version this package
// implements.
Max_Version :: i16(5)

// Request is the ListOffsets request.
Request :: struct {
	replica_id:      i32,
	isolation_level: i8,
	topics:          []Request_Topic,
}

// Request_Topic carries one or more partition queries for a single topic.
Request_Topic :: struct {
	topic:      string,
	partitions: []Request_Partition,
}

// Request_Partition describes a single offset lookup. Timestamp -2 asks
// for the earliest available offset, -1 the latest; any other value asks
// for the offset of the first record whose timestamp is greater than or
// equal to the value. current_leader_epoch is honored on v4+.
Request_Partition :: struct {
	partition:            i32,
	current_leader_epoch: i32,
	timestamp:            i64,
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
}

// request_api_key returns the Kafka API key (ListOffsets).
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .List_Offsets
}

// encode_request writes a ListOffsets request body to w according to version.
encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, req.replica_id)
	if version >= 2 {
		proto.write_i8(w, req.isolation_level)
	}
	proto.write_array_len(w, len(req.topics)) or_return
	for &topic in req.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			if version >= 4 {
				proto.write_i32(w, p.current_leader_epoch)
			}
			proto.write_i64(w, p.timestamp)
		}
	}
	return .None
}

// decode_request reads a ListOffsets request body from r according to
// version. The returned Request owns every string and slice it references;
// call request_destroy to release them. On any non-.None error the partial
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
	if version >= 2 {
		req.isolation_level = proto.read_i8(r) or_return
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
					if version >= 4 {
						p.current_leader_epoch = proto.read_i32(r) or_return
					}
					p.timestamp = proto.read_i64(r) or_return
				}
			}
		}
	}
	return
}

// Response is the parsed ListOffsets response. throttle_time_ms is
// populated only on v2+.
Response :: struct {
	throttle_time_ms: i32,
	topics:           []Response_Topic,
}

// Response_Topic carries the per-partition lookup result for one topic.
Response_Topic :: struct {
	topic:      string,
	partitions: []Response_Partition,
}

// Response_Partition reports the offset that satisfied the lookup. timestamp
// is the timestamp Kafka returned with the offset, which may differ from
// the requested timestamp (the broker may return -1 for sentinel queries).
// leader_epoch is populated only on v4+.
Response_Partition :: struct {
	partition:    i32,
	error_code:   i16,
	timestamp:    i64,
	offset:       i64,
	leader_epoch: i32,
}

// response_destroy releases every string and slice the response owns. It
// is safe to call on a partially-populated Response.
response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &topic in resp.topics {
		if len(topic.topic) > 0 do delete(topic.topic, allocator)
		delete(topic.partitions, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

// response_api_key returns the Kafka API key (ListOffsets).
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .List_Offsets
}

// encode_response writes a ListOffsets response body to w according to version.
encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 2 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_array_len(w, len(resp.topics)) or_return
	for &topic in resp.topics {
		proto.write_string(w, topic.topic) or_return
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i32(w, p.partition)
			proto.write_i16(w, p.error_code)
			proto.write_i64(w, p.timestamp)
			proto.write_i64(w, p.offset)
			if version >= 4 {
				proto.write_i32(w, p.leader_epoch)
			}
		}
	}
	return .None
}

// decode_response reads a ListOffsets response body from r according to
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
	if version >= 2 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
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
					p.timestamp = proto.read_i64(r) or_return
					p.offset = proto.read_i64(r) or_return
					if version >= 4 {
						p.leader_epoch = proto.read_i32(r) or_return
					}
				}
			}
		}
	}
	return
}
