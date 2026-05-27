// Package txnoffsetcommit implements the Kafka TxnOffsetCommit request
// and response types for protocol versions v0 through v2.
//
// TxnOffsetCommit is the transactional analogue of OffsetCommit: it
// ships consumer-group offsets to the coordinator under the protection
// of an in-flight transaction so the offsets become visible only if the
// transaction commits. v3 adds compact encoding plus group_instance_id
// and is deferred.
package txnoffsetcommit

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(2)

Request_Partition :: struct {
	partition:                 i32,
	committed_offset:          i64,
	committed_leader_epoch:    i32,
	committed_metadata:        string,
	committed_metadata_is_null: bool,
}

Request_Topic :: struct {
	name:       string,
	partitions: []Request_Partition,
}

Request :: struct {
	transactional_id: string,
	group_id:         string,
	producer_id:      i64,
	producer_epoch:   i16,
	topics:           []Request_Topic,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.transactional_id) > 0 do delete(req.transactional_id, allocator)
	if len(req.group_id)         > 0 do delete(req.group_id, allocator)
	req.transactional_id = ""
	req.group_id = ""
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
	return .Txn_Offset_Commit
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_string(w, req.transactional_id) or_return
	proto.write_string(w, req.group_id) or_return
	proto.write_i64(w, req.producer_id)
	proto.write_i16(w, req.producer_epoch)
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for &p in t.partitions {
			proto.write_i32(w, p.partition)
			proto.write_i64(w, p.committed_offset)
			if version >= 2 {
				proto.write_i32(w, p.committed_leader_epoch)
			}
			proto.write_string(w, p.committed_metadata, p.committed_metadata_is_null) or_return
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
	tid, _ := proto.read_string_clone(r, allocator) or_return
	req.transactional_id = tid
	gid, _ := proto.read_string_clone(r, allocator) or_return
	req.group_id = gid
	req.producer_id = proto.read_i64(r) or_return
	req.producer_epoch = proto.read_i16(r) or_return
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
					p.partition = proto.read_i32(r) or_return
					p.committed_offset = proto.read_i64(r) or_return
					if version >= 2 {
						p.committed_leader_epoch = proto.read_i32(r) or_return
					}
					meta, is_null := proto.read_string_clone(r, allocator) or_return
					p.committed_metadata = meta
					p.committed_metadata_is_null = is_null
				}
			}
		}
	}
	return
}

Response_Partition :: struct {
	partition:  i32,
	error_code: i16,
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
	return .Txn_Offset_Commit
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.topics)) or_return
	for &t in resp.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for &p in t.partitions {
			proto.write_i32(w, p.partition)
			proto.write_i16(w, p.error_code)
		}
	}
	return .None
}

decode_response :: proc(r: ^proto.Wire_Reader, _: i16, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp, err = decode_response_internal(r, allocator)
	if err != .None {
		response_destroy(&resp, allocator)
		resp = {}
	}
	return
}

@(private)
decode_response_internal :: proc(r: ^proto.Wire_Reader, allocator := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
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
					resp.topics[i].partitions[j].partition = proto.read_i32(r) or_return
					resp.topics[i].partitions[j].error_code = proto.read_i16(r) or_return
				}
			}
		}
	}
	return
}
