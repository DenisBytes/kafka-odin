// Package deletetopics implements the Kafka DeleteTopics request and
// response types for protocol versions v0 through v3.
//
// DeleteTopics requests the cluster controller mark one or more topics
// for asynchronous deletion. The actual log deletion runs on each
// affected broker in the background; the response only reports the
// admission decision.
package deletetopics

import proto ".."

// Min_Version is the lowest DeleteTopics protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest DeleteTopics protocol version this package
// implements.
Max_Version :: i16(3)

Request :: struct {
	topic_names: []string,
	timeout_ms:  i32,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for s in req.topic_names {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(req.topic_names, allocator)
	req.topic_names = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Delete_Topics
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.topic_names)) or_return
	for s in req.topic_names {
		proto.write_string(w, s) or_return
	}
	proto.write_i32(w, req.timeout_ms)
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
		req.topic_names = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(r, allocator) or_return
			req.topic_names[i] = s
		}
	}
	req.timeout_ms = proto.read_i32(r) or_return
	return
}

Response_Topic :: struct {
	name:       string,
	error_code: i16,
}

Response :: struct {
	throttle_time_ms: i32,
	responses:        []Response_Topic,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.responses {
		if len(r.name) > 0 do delete(r.name, allocator)
	}
	delete(resp.responses, allocator)
	resp.responses = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Delete_Topics
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 1 {
		proto.write_i32(w, resp.throttle_time_ms)
	}
	proto.write_array_len(w, len(resp.responses)) or_return
	for &r in resp.responses {
		proto.write_string(w, r.name) or_return
		proto.write_i16(w, r.error_code)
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
	if version >= 1 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.responses = make([]Response_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.responses[i].name = name
			resp.responses[i].error_code = proto.read_i16(r) or_return
		}
	}
	return
}
