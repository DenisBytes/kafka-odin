// Package describeacls implements the Kafka DescribeAcls request and
// response types for protocol versions v0 through v1.
//
// DescribeAcls is the read side of CreateAcls / DeleteAcls. The filter
// fields use null/empty to mean "wildcard"; the cluster controller
// returns every (resource, ACL) pair that matches all non-null filter
// fields.
package describeacls

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

ACL_Filter :: struct {
	resource_type_filter:         i8,
	resource_name_filter:         string,
	resource_name_is_null:        bool,
	resource_pattern_type_filter: i8,
	principal_filter:             string,
	principal_is_null:            bool,
	host_filter:                  string,
	host_is_null:                 bool,
	operation:                    i8,
	permission_type:              i8,
}

Request :: struct {
	filter: ACL_Filter,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.filter.resource_name_filter) > 0 do delete(req.filter.resource_name_filter, allocator)
	if len(req.filter.principal_filter)     > 0 do delete(req.filter.principal_filter, allocator)
	if len(req.filter.host_filter)          > 0 do delete(req.filter.host_filter, allocator)
	req.filter = {}
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Describe_Acls
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_i8(w, req.filter.resource_type_filter)
	proto.write_string(w, req.filter.resource_name_filter, req.filter.resource_name_is_null) or_return
	if version >= 1 {
		proto.write_i8(w, req.filter.resource_pattern_type_filter)
	}
	proto.write_string(w, req.filter.principal_filter, req.filter.principal_is_null) or_return
	proto.write_string(w, req.filter.host_filter, req.filter.host_is_null) or_return
	proto.write_i8(w, req.filter.operation)
	proto.write_i8(w, req.filter.permission_type)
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
	req.filter.resource_type_filter = proto.read_i8(r) or_return
	name, is_null := proto.read_string_clone(r, allocator) or_return
	req.filter.resource_name_filter = name
	req.filter.resource_name_is_null = is_null
	if version >= 1 {
		req.filter.resource_pattern_type_filter = proto.read_i8(r) or_return
	}
	prin, is_null2 := proto.read_string_clone(r, allocator) or_return
	req.filter.principal_filter = prin
	req.filter.principal_is_null = is_null2
	host, is_null3 := proto.read_string_clone(r, allocator) or_return
	req.filter.host_filter = host
	req.filter.host_is_null = is_null3
	req.filter.operation = proto.read_i8(r) or_return
	req.filter.permission_type = proto.read_i8(r) or_return
	return
}

Response_ACL :: struct {
	principal:       string,
	host:            string,
	operation:       i8,
	permission_type: i8,
}

Response_Resource :: struct {
	resource_type: i8,
	resource_name: string,
	pattern_type:  i8,
	acls:          []Response_ACL,
}

Response :: struct {
	throttle_time_ms:      i32,
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	resources:             []Response_Resource,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.error_message) > 0 do delete(resp.error_message, allocator)
	resp.error_message = ""
	for &r in resp.resources {
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
		for &a in r.acls {
			if len(a.principal) > 0 do delete(a.principal, allocator)
			if len(a.host)      > 0 do delete(a.host, allocator)
		}
		delete(r.acls, allocator)
	}
	delete(resp.resources, allocator)
	resp.resources = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Describe_Acls
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_i16(w, resp.error_code)
	proto.write_string(w, resp.error_message, resp.error_message_is_null) or_return
	proto.write_array_len(w, len(resp.resources)) or_return
	for &r in resp.resources {
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
		if version >= 1 {
			proto.write_i8(w, r.pattern_type)
		}
		proto.write_array_len(w, len(r.acls)) or_return
		for &a in r.acls {
			proto.write_string(w, a.principal) or_return
			proto.write_string(w, a.host) or_return
			proto.write_i8(w, a.operation)
			proto.write_i8(w, a.permission_type)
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
	resp.error_code = proto.read_i16(r) or_return
	msg, is_null := proto.read_string_clone(r, allocator) or_return
	resp.error_message = msg
	resp.error_message_is_null = is_null
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.resources = make([]Response_Resource, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.resources[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.resources[i].resource_name = name
			if version >= 1 {
				resp.resources[i].pattern_type = proto.read_i8(r) or_return
			}
			an, _ := proto.read_array_len(r) or_return
			if an > 0 {
				resp.resources[i].acls = make([]Response_ACL, int(an), allocator)
				for j in 0 ..< int(an) {
					prin, _ := proto.read_string_clone(r, allocator) or_return
					resp.resources[i].acls[j].principal = prin
					host, _ := proto.read_string_clone(r, allocator) or_return
					resp.resources[i].acls[j].host = host
					resp.resources[i].acls[j].operation = proto.read_i8(r) or_return
					resp.resources[i].acls[j].permission_type = proto.read_i8(r) or_return
				}
			}
		}
	}
	return
}
