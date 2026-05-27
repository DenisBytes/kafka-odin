// Package offsetfetch implements the Kafka OffsetFetch request and
// response types for protocol versions v0 through v4.
//
// OffsetFetch is the read-back of OffsetCommit. Given a group id and a
// list of topic-partitions, the broker returns the last committed offset
// for each. A nil Topics slice asks the broker to return offsets for
// every topic the group has committed against.
package offsetfetch

import proto ".."

// Min_Version is the lowest OffsetFetch protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest OffsetFetch protocol version this package
// implements. v5 changes the wire format substantially (per-topic error
// codes, committed_leader_epoch) and is deferred until needed.
Max_Version :: i16(4)

Request_Topic :: struct {
	name:              string,
	partition_indexes: []i32,
}

// Request is the OffsetFetch request. topics_is_null = true asks the
// broker for offsets across every committed topic in the group.
Request :: struct {
	group_id:        string,
	topics:          []Request_Topic,
	topics_is_null:  bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id) > 0 do delete(req.group_id, allocator)
	req.group_id = ""
	for &t in req.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		delete(t.partition_indexes, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Offset_Fetch
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	if req.topics_is_null {
		proto.write_array_len(w, 0, true) or_return
	} else {
		proto.write_array_len(w, len(req.topics)) or_return
		for &t in req.topics {
			proto.write_string(w, t.name) or_return
			proto.write_array_len(w, len(t.partition_indexes)) or_return
			for p in t.partition_indexes {
				proto.write_i32(w, p)
			}
		}
	}
	return .None
}

decode_request :: proc(r: ^proto.Wire_Reader, _: i16, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	req, err = decode_request_internal(r, allocator)
	if err != .None {
		request_destroy(&req, allocator)
		req = {}
	}
	return
}

@(private)
decode_request_internal :: proc(r: ^proto.Wire_Reader, allocator := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	gid, _ := proto.read_string_clone(r, allocator) or_return
	req.group_id = gid

	n, is_null := proto.read_array_len(r) or_return
	req.topics_is_null = is_null
	if !is_null && n > 0 {
		req.topics = make([]Request_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topics[i].name = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				req.topics[i].partition_indexes = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					req.topics[i].partition_indexes[j] = proto.read_i32(r) or_return
				}
			}
		}
	}
	return
}

Response_Partition :: struct {
	partition_index:   i32,
	committed_offset:  i64,
	metadata:          string,
	metadata_is_null:  bool,
	error_code:        i16,
}

Response_Topic :: struct {
	name:       string,
	partitions: []Response_Partition,
}

Response :: struct {
	throttle_time_ms: i32,
	topics:           []Response_Topic,
	error_code:       i16,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &t in resp.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		for &p in t.partitions {
			if len(p.metadata) > 0 do delete(p.metadata, allocator)
		}
		delete(t.partitions, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Offset_Fetch
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 3 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_array_len(w, len(resp.topics)) or_return
	for &t in resp.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for &p in t.partitions {
			proto.write_i32(w, p.partition_index)
			proto.write_i64(w, p.committed_offset)
			proto.write_string(w, p.metadata, p.metadata_is_null) or_return
			proto.write_i16(w, p.error_code)
		}
	}
	if version >= 2 {
		proto.write_i16(w, resp.error_code)
	}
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
decode_response_internal :: proc(r: ^proto.Wire_Reader, version: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	if version >= 3 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.topics = make([]Response_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.topics[i].name = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				resp.topics[i].partitions = make([]Response_Partition, int(pn), allocator)
				for j in 0 ..< int(pn) {
					p := &resp.topics[i].partitions[j]
					p.partition_index = proto.read_i32(r) or_return
					p.committed_offset = proto.read_i64(r) or_return
					meta, is_null := proto.read_string_clone(r, allocator) or_return
					p.metadata = meta
					p.metadata_is_null = is_null
					p.error_code = proto.read_i16(r) or_return
				}
			}
		}
	}
	if version >= 2 {
		resp.error_code = proto.read_i16(r) or_return
	}
	return
}
