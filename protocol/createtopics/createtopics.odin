// Package createtopics implements the Kafka CreateTopics request and
// response types for protocol versions v0 through v4.
//
// CreateTopics provisions one or more topics on the cluster. The request
// must go to the controller broker; clients use a Metadata round-trip to
// discover the current controller. v4 added per-topic config returns and
// improved error reporting; the compact-encoded v5 is deferred.
package createtopics

import proto ".."

// Min_Version is the lowest CreateTopics protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest CreateTopics protocol version this package
// implements.
Max_Version :: i16(4)

Request_Assignment :: struct {
	partition_index: i32,
	broker_ids:      []i32,
}

Request_Config :: struct {
	name:          string,
	value:         string,
	value_is_null: bool,
}

Request_Topic :: struct {
	name:               string,
	num_partitions:     i32,
	replication_factor: i16,
	assignments:        []Request_Assignment,
	configs:            []Request_Config,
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
		for &c in t.configs {
			if len(c.name)  > 0 do delete(c.name, allocator)
			if len(c.value) > 0 do delete(c.value, allocator)
		}
		delete(t.configs, allocator)
	}
	delete(req.topics, allocator)
	req.topics = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Create_Topics
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.topics)) or_return
	for &t in req.topics {
		proto.write_string(w, t.name) or_return
		proto.write_i32(w, t.num_partitions)
		proto.write_i16(w, t.replication_factor)
		proto.write_array_len(w, len(t.assignments)) or_return
		for &a in t.assignments {
			proto.write_i32(w, a.partition_index)
			proto.write_array_len(w, len(a.broker_ids)) or_return
			for b in a.broker_ids {
				proto.write_i32(w, b)
			}
		}
		proto.write_array_len(w, len(t.configs)) or_return
		for &c in t.configs {
			proto.write_string(w, c.name) or_return
			proto.write_string(w, c.value, c.value_is_null) or_return
		}
	}
	proto.write_i32(w, req.timeout_ms)
	if version >= 1 {
		proto.write_bool(w, req.validate_only)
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		req.topics = make([]Request_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.topics[i].name = name
			req.topics[i].num_partitions = proto.read_i32(r) or_return
			req.topics[i].replication_factor = proto.read_i16(r) or_return

			an, _ := proto.read_array_len(r) or_return
			if an > 0 {
				req.topics[i].assignments = make([]Request_Assignment, int(an), allocator)
				for j in 0 ..< int(an) {
					req.topics[i].assignments[j].partition_index = proto.read_i32(r) or_return
					bn, _ := proto.read_array_len(r) or_return
					if bn > 0 {
						req.topics[i].assignments[j].broker_ids = make([]i32, int(bn), allocator)
						for k in 0 ..< int(bn) {
							req.topics[i].assignments[j].broker_ids[k] = proto.read_i32(r) or_return
						}
					}
				}
			}

			cn, _ := proto.read_array_len(r) or_return
			if cn > 0 {
				req.topics[i].configs = make([]Request_Config, int(cn), allocator)
				for j in 0 ..< int(cn) {
					cname, _ := proto.read_string_clone(r, allocator) or_return
					req.topics[i].configs[j].name = cname
					cvalue, is_null := proto.read_string_clone(r, allocator) or_return
					req.topics[i].configs[j].value = cvalue
					req.topics[i].configs[j].value_is_null = is_null
				}
			}
		}
	}
	req.timeout_ms = proto.read_i32(r) or_return
	if version >= 1 {
		req.validate_only = proto.read_bool(r) or_return
	}
	return
}

Response_Topic :: struct {
	name:                  string,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
}

Response :: struct {
	throttle_time_ms: i32,
	topics:           []Response_Topic,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &t in resp.topics {
		if len(t.name)          > 0 do delete(t.name, allocator)
		if len(t.error_message) > 0 do delete(t.error_message, allocator)
	}
	delete(resp.topics, allocator)
	resp.topics = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Create_Topics
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 2 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_array_len(w, len(resp.topics)) or_return
	for &t in resp.topics {
		proto.write_string(w, t.name) or_return
		proto.write_i16(w, t.error_code)
		if version >= 1 {
			proto.write_string(w, t.error_message, t.error_message_is_null) or_return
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
	if version >= 2 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.topics = make([]Response_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.topics[i].name = name
			resp.topics[i].error_code = proto.read_i16(r) or_return
			if version >= 1 {
				msg, is_null := proto.read_string_clone(r, allocator) or_return
				resp.topics[i].error_message = msg
				resp.topics[i].error_message_is_null = is_null
			}
		}
	}
	return
}
