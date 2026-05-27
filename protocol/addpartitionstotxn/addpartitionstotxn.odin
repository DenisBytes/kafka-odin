// Package addpartitionstotxn implements the Kafka AddPartitionsToTxn
// request and response types for protocol versions v0 through v2.
//
// AddPartitionsToTxn registers each (topic, partition) the transactional
// producer will write to with its transaction coordinator. Producers
// must call this before sending the first Produce for any partition
// inside a transaction so the coordinator can fence concurrent
// transactions and undo the partition on abort.
package addpartitionstotxn

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(2)

Request_Topic :: struct {
	name:       string,
	partitions: []i32,
}

Request :: struct {
	transactional_id: string,
	producer_id:      i64,
	producer_epoch:   i16,
	topics:           []Request_Topic,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.transactional_id) > 0 do delete(req.transactional_id, allocator)
	req.transactional_id = ""
	for &t in req.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		delete(t.partitions, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Add_Partitions_To_Txn
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.transactional_id) or_return
	proto.write_i64(w, req.producer_id)
	proto.write_i16(w, req.producer_epoch)
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_array_len(w, len(t.partitions)) or_return
		for p in t.partitions {
			proto.write_i32(w, p)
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
	tid, _ := proto.read_string_clone(r, allocator) or_return
	req.transactional_id = tid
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
				req.topics[i].partitions = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					req.topics[i].partitions[j] = proto.read_i32(r) or_return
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

Response_Result :: struct {
	name:    string,
	results: []Response_Partition,
}

Response :: struct {
	throttle_time_ms: i32,
	results:          []Response_Result,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.results {
		if len(r.name) > 0 do delete(r.name, allocator)
		delete(r.results, allocator)
	}
	delete(resp.results, allocator)
	resp.results = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Add_Partitions_To_Txn
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.results)) or_return
	for &r in resp.results {
		proto.write_string(w, r.name) or_return
		proto.write_array_len(w, len(r.results)) or_return
		for &p in r.results {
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
	resp.throttle_time_ms = proto.read_i32(r) or_return
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.results = make([]Response_Result, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.results[i].name = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				resp.results[i].results = make([]Response_Partition, int(pn), allocator)
				for j in 0 ..< int(pn) {
					resp.results[i].results[j].partition_index = proto.read_i32(r) or_return
					resp.results[i].results[j].error_code = proto.read_i16(r) or_return
				}
			}
		}
	}
	return
}
