// Package offsetcommit implements the Kafka OffsetCommit request and
// response types for protocol versions v0 through v5.
//
// OffsetCommit is how a consumer durably persists its read position with
// the broker. Members of a consumer group call it through their group
// coordinator; standalone consumers can call any broker, omitting the
// generation id / member id fields the group protocol adds.
package offsetcommit

import proto ".."

// Min_Version is the lowest OffsetCommit protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest OffsetCommit protocol version this package
// implements. v6+ adds committed_leader_epoch and v7 adds compact
// encoding plus group_instance_id, both deferred.
Max_Version :: i16(5)

// Request_Partition describes the offset being committed for a single
// partition. metadata is opaque application data the broker stores
// alongside the offset (and returns on OffsetFetch).
Request_Partition :: struct {
	partition_index:    i32,
	committed_offset:   i64,
	committed_metadata: string,
	metadata_is_null:   bool,
}

Request_Topic :: struct {
	name:       string,
	partitions: []Request_Partition,
}

// Request is the OffsetCommit request.
//
// On v0, generation_id and member_id are absent on the wire; the broker
// treats every commit as standalone. On v1+ they identify which member
// of which group generation is committing. retention_time_ms is only on
// v2-v4.
Request :: struct {
	group_id:         string,
	generation_id:    i32,
	member_id:        string,
	retention_time_ms: i64,
	topics:           []Request_Topic,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id)  > 0 do delete(req.group_id, allocator)
	if len(req.member_id) > 0 do delete(req.member_id, allocator)
	req.group_id = ""
	req.member_id = ""
	for &t in req.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		for &p in t.partitions {
			if len(p.committed_metadata) > 0 do delete(p.committed_metadata, allocator)
		}
		delete(t.partitions, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Offset_Commit
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	if version >= 1 {
		proto.write_i32(w, req.generation_id)
		proto.write_string(w, req.member_id) or_return
	}
	if version >= 2 && version <= 4 {
		proto.write_i64(w, req.retention_time_ms)
	}
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for &p in t.partitions {
			proto.write_i32(w, p.partition_index)
			proto.write_i64(w, p.committed_offset)
			proto.write_string(w, p.committed_metadata, p.metadata_is_null) or_return
		}
	}
	return .None
}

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
	gid, _ := proto.read_string_clone(r, allocator) or_return
	req.group_id = gid
	if version >= 1 {
		req.generation_id = proto.read_i32(r) or_return
		mid, _ := proto.read_string_clone(r, allocator) or_return
		req.member_id = mid
	}
	if version >= 2 && version <= 4 {
		req.retention_time_ms = proto.read_i64(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.topics = make([]Request_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topics[i].name = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				req.topics[i].partitions = make([]Request_Partition, int(pn), allocator)
				for j in 0 ..< int(pn) {
					p := &req.topics[i].partitions[j]
					p.partition_index = proto.read_i32(r) or_return
					p.committed_offset = proto.read_i64(r) or_return
					meta, is_null := proto.read_string_clone(r, allocator) or_return
					p.committed_metadata = meta
					p.metadata_is_null = is_null
				}
			}
		}
	}
	return
}

Response_Partition :: struct {
	partition_index: i32,
	error_code:      i16,
}

Response_Topic :: struct {
	name:       string,
	partitions: []Response_Partition,
}

Response :: struct {
	throttle_time_ms: i32,
	topics:           []Response_Topic,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &t in resp.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		delete(t.partitions, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Offset_Commit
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
			proto.write_i16(w, p.error_code)
		}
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
					p.error_code = proto.read_i16(r) or_return
				}
			}
		}
	}
	return
}
