// Package createacls implements the Kafka CreateAcls request and
// response types for protocol versions v0 through v1.
//
// CreateAcls registers one or more (principal, host, operation,
// resource) tuples with the cluster authorizer. The call must be sent
// to the cluster controller. Per-ACL outcomes appear in matching order
// on the response.
package createacls

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

// RESOURCE_TYPE_* identify the resource targeted by an ACL. Mirrors the
// constants Apache Kafka publishes in its ResourceType enum.
RESOURCE_TYPE_TOPIC          :: i8(2)
RESOURCE_TYPE_GROUP          :: i8(3)
RESOURCE_TYPE_CLUSTER        :: i8(4)
RESOURCE_TYPE_TRANSACTIONAL  :: i8(5)
RESOURCE_TYPE_DELEGATION_TOK :: i8(6)

// PATTERN_TYPE_LITERAL matches the exact resource name.
PATTERN_TYPE_LITERAL :: i8(3)
// PATTERN_TYPE_PREFIXED matches any resource whose name starts with the
// supplied prefix.
PATTERN_TYPE_PREFIXED :: i8(4)

// OPERATION_* enumerate the operations an ACL grants or denies.
OPERATION_READ        :: i8(3)
OPERATION_WRITE       :: i8(4)
OPERATION_CREATE      :: i8(5)
OPERATION_DELETE      :: i8(6)
OPERATION_ALTER       :: i8(7)
OPERATION_DESCRIBE    :: i8(8)
OPERATION_CLUSTER_ACT :: i8(9)
OPERATION_ALL         :: i8(2)

// PERMISSION_ALLOW / PERMISSION_DENY are the two values an ACL's
// permission_type may take.
PERMISSION_DENY  :: i8(2)
PERMISSION_ALLOW :: i8(3)

Request_ACL :: struct {
	resource_type:         i8,
	resource_name:         string,
	resource_pattern_type: i8,
	principal:             string,
	host:                  string,
	operation:             i8,
	permission_type:       i8,
}

Request :: struct {
	creations: []Request_ACL,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &r in req.creations {
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
		if len(r.principal)     > 0 do delete(r.principal, allocator)
		if len(r.host)          > 0 do delete(r.host, allocator)
	}
	delete(req.creations, allocator)
	req.creations = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Create_Acls
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.creations)) or_return
	for &r in req.creations {
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
		if version >= 1 {
			proto.write_i8(w, r.resource_pattern_type)
		}
		proto.write_string(w, r.principal) or_return
		proto.write_string(w, r.host) or_return
		proto.write_i8(w, r.operation)
		proto.write_i8(w, r.permission_type)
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
		req.creations = make([]Request_ACL, int(n), allocator)
		for i in 0 ..< int(n) {
			req.creations[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.creations[i].resource_name = name
			if version >= 1 {
				req.creations[i].resource_pattern_type = proto.read_i8(r) or_return
			}
			prin, _ := proto.read_string_clone(r, allocator) or_return
			req.creations[i].principal = prin
			host, _ := proto.read_string_clone(r, allocator) or_return
			req.creations[i].host = host
			req.creations[i].operation = proto.read_i8(r) or_return
			req.creations[i].permission_type = proto.read_i8(r) or_return
		}
	}
	return
}

Response_ACL :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
}

Response :: struct {
	throttle_time_ms: i32,
	results:          []Response_ACL,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.results {
		if len(r.error_message) > 0 do delete(r.error_message, allocator)
	}
	delete(resp.results, allocator)
	resp.results = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Create_Acls
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.results)) or_return
	for &r in resp.results {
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
		resp.results = make([]Response_ACL, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.results[i].error_code = proto.read_i16(r) or_return
			msg, is_null := proto.read_string_clone(r, allocator) or_return
			resp.results[i].error_message = msg
			resp.results[i].error_message_is_null = is_null
		}
	}
	return
}
