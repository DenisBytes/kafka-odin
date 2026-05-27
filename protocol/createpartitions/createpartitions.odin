// Package createpartitions implements the Kafka CreatePartitions
// request and response types for protocol versions v0 through v1.
//
// CreatePartitions grows an existing topic to a higher partition
// count. The new partitions can optionally be pinned to specific broker
// replica sets via per-partition Assignment entries; otherwise the
// controller picks the placement. The call must go to the cluster
// controller.
package createpartitions

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

Request_Assignment :: struct {
	broker_ids: []i32,
}

Request_Topic :: struct {
	name:                string,
	count:               i32,
	assignments:         []Request_Assignment,
	assignments_is_null: bool,
}

Request :: struct {
	topics:        []Request_Topic,
	timeout_ms:    i32,
	validate_only: bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &t in req.topics {
		if len(t.name) > 0 do delete(t.name, allocator)
		for &a in t.assignments {
			delete(a.broker_ids, allocator)
		}
		delete(t.assignments, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Create_Partitions
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_i32(w, t.count)
		if t.assignments_is_null {
			proto.write_array_len(w, 0, true) or_return
		} else {
			proto.write_array_len(w, len(t.assignments)) or_return
			for &a in t.assignments {
				proto.write_array_len(w, len(a.broker_ids)) or_return
				for b in a.broker_ids {
					proto.write_i32(w, b)
				}
			}
		}
	}
	proto.write_i32(w, req.timeout_ms)
	proto.write_bool(w, req.validate_only)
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.topics = make([]Request_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topics[i].name = name
			req.topics[i].count = proto.read_i32(r) or_return
			an, is_null := proto.read_array_len(r) or_return
			req.topics[i].assignments_is_null = is_null
			if !is_null && an > 0 {
				req.topics[i].assignments = make([]Request_Assignment, int(an), allocator)
				for j in 0 ..< int(an) {
					bn, _ := proto.read_array_len(r) or_return
					if bn > 0 {
						req.topics[i].assignments[j].broker_ids = make([]i32, int(bn), allocator)
						for k in 0 ..< int(bn) {
							req.topics[i].assignments[j].broker_ids[k] = proto.read_i32(r) or_return
						}
					}
				}
			}
		}
	}
	req.timeout_ms = proto.read_i32(r) or_return
	req.validate_only = proto.read_bool(r) or_return
	return
}

Response_Result :: struct {
	name:                  string,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
}

Response :: struct {
	throttle_time_ms: i32,
	results:          []Response_Result,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.results {
		if len(r.name)          > 0 do delete(r.name, allocator)
		if len(r.error_message) > 0 do delete(r.error_message, allocator)
	}
	delete(resp.results, allocator)
	resp.results = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Create_Partitions
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.results)) or_return
	for &r in resp.results {
		proto.write_string(w, r.name) or_return
		proto.write_i16(w, r.error_code)
		proto.write_string(w, r.error_message, r.error_message_is_null) or_return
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
			resp.results[i].error_code = proto.read_i16(r) or_return
			msg, is_null := proto.read_string_clone(r, allocator) or_return
			resp.results[i].error_message = msg
			resp.results[i].error_message_is_null = is_null
		}
	}
	return
}
