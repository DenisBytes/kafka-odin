// Package electleaders implements the Kafka ElectLeaders request and
// response types for protocol versions v0 through v1.
//
// ElectLeaders triggers a leader election for specific (topic,
// partition) pairs (or every partition if topic_partitions is empty).
// v1 adds an election_type field so callers can pick between preferred
// and unclean elections.
package electleaders

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

// ELECTION_TYPE_PREFERRED elects the configured preferred replica even
// if it is not currently in sync.
ELECTION_TYPE_PREFERRED :: i8(0)

// ELECTION_TYPE_UNCLEAN elects any in-sync replica, accepting potential
// data loss when no preferred replica is available.
ELECTION_TYPE_UNCLEAN :: i8(1)

Request_Topic_Partitions :: struct {
	topic:         string,
	partition_ids: []i32,
}

Request :: struct {
	election_type:    i8,
	topic_partitions: []Request_Topic_Partitions,
	timeout_ms:       i32,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &tp in req.topic_partitions {
		if len(tp.topic) > 0 do delete(tp.topic, allocator)
		delete(tp.partition_ids, allocator)
	}
	delete(req.topic_partitions, allocator)
	req.topic_partitions = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Elect_Leaders
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i8(w, req.election_type)
	}
	proto.write_array_len(w, len(req.topic_partitions)) or_return
	for &tp in req.topic_partitions {
		proto.write_string(w, tp.topic) or_return
		proto.write_array_len(w, len(tp.partition_ids)) or_return
		for p in tp.partition_ids {
			proto.write_i32(w, p)
		}
	}
	proto.write_i32(w, req.timeout_ms)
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
	if version >= 1 {
		req.election_type = proto.read_i8(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.topic_partitions = make([]Request_Topic_Partitions, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topic_partitions[i].topic = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				req.topic_partitions[i].partition_ids = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					req.topic_partitions[i].partition_ids[j] = proto.read_i32(r) or_return
				}
			}
		}
	}
	req.timeout_ms = proto.read_i32(r) or_return
	return
}

Response_Partition_Result :: struct {
	partition_id:          i32,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
}

Response_Replica_Election_Result :: struct {
	topic:             string,
	partition_results: []Response_Partition_Result,
}

Response :: struct {
	throttle_time_ms:         i32,
	error_code:               i16,
	replica_election_results: []Response_Replica_Election_Result,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.replica_election_results {
		if len(r.topic) > 0 do delete(r.topic, allocator)
		for &p in r.partition_results {
			if len(p.error_message) > 0 do delete(p.error_message, allocator)
		}
		delete(r.partition_results, allocator)
	}
	delete(resp.replica_election_results, allocator)
	resp.replica_election_results = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Elect_Leaders
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	if version >= 1 {
		proto.write_i16(w, resp.error_code)
	}
	proto.write_array_len(w, len(resp.replica_election_results)) or_return
	for &r in resp.replica_election_results {
		proto.write_string(w, r.topic) or_return
		proto.write_array_len(w, len(r.partition_results)) or_return
		for &p in r.partition_results {
			proto.write_i32(w, p.partition_id)
			proto.write_i16(w, p.error_code)
			proto.write_string(w, p.error_message, p.error_message_is_null) or_return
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
	resp.throttle_time_ms = proto.read_i32(r) or_return
	if version >= 1 {
		resp.error_code = proto.read_i16(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.replica_election_results = make([]Response_Replica_Election_Result, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.replica_election_results[i].topic = name
			pn, _ := proto.read_array_len(r) or_return
			if pn > 0 {
				resp.replica_election_results[i].partition_results = make([]Response_Partition_Result, int(pn), allocator)
				for j in 0 ..< int(pn) {
					p := &resp.replica_election_results[i].partition_results[j]
					p.partition_id = proto.read_i32(r) or_return
					p.error_code = proto.read_i16(r) or_return
					msg, is_null := proto.read_string_clone(r, allocator) or_return
					p.error_message = msg
					p.error_message_is_null = is_null
				}
			}
		}
	}
	return
}
