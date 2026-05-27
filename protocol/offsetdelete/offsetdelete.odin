// Package offsetdelete implements the Kafka OffsetDelete request and
// response type for protocol version v0.
//
// OffsetDelete removes the committed offset entries a consumer group
// holds for specific (topic, partition) pairs. The call must be
// addressed to the group's coordinator.
package offsetdelete

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(0)

Request_Partition :: struct {
	partition_index: i32,
}

Request_Topic :: struct {
	name:       string,
	partitions: []Request_Partition,
}

Request :: struct {
	group_id: string,
	topics:   []Request_Topic,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.group_id) > 0 do delete(req.group_id, allocator)
	for &t in req.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		delete(t.partitions, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Offset_Delete
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.group_id) or_return
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for &p in t.partitions {
			proto.write_i32(w, p.partition_index)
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
					req.topics[i].partitions[j].partition_index = proto.read_i32(r) or_return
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
	error_code:       i16,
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
	return .Offset_Delete
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i16(w, resp.error_code)
	proto.write_i32(w, resp.throttle_time_ms)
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
	resp.error_code = proto.read_i16(r) or_return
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
					resp.topics[i].partitions[j].partition_index = proto.read_i32(r) or_return
					resp.topics[i].partitions[j].error_code = proto.read_i16(r) or_return
				}
			}
		}
	}
	return
}
