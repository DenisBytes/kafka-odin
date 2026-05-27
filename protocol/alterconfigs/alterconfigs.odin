// Package alterconfigs implements the Kafka AlterConfigs request and
// response types for protocol versions v0 through v1.
//
// AlterConfigs rewrites the named configuration entries of a topic or
// broker resource. Unlike IncrementalAlterConfigs, every call must
// supply the full set of desired values; entries omitted from the
// request are reset to their defaults. v2+ deprecates this API in
// favour of IncrementalAlterConfigs.
package alterconfigs

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

// RESOURCE_TYPE_TOPIC identifies a topic resource. Mirrors the constant
// in protocol/describeconfigs.
RESOURCE_TYPE_TOPIC :: i8(2)

// RESOURCE_TYPE_BROKER identifies a broker resource.
RESOURCE_TYPE_BROKER :: i8(4)

Request_Config :: struct {
	name:          string,
	value:         string,
	value_is_null: bool,
}

Request_Resource :: struct {
	resource_type: i8,
	resource_name: string,
	configs:       []Request_Config,
}

Request :: struct {
	resources:     []Request_Resource,
	validate_only: bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &r in req.resources {
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
		for &c in r.configs {
			if len(c.name)  > 0 do delete(c.name, allocator)
			if len(c.value) > 0 do delete(c.value, allocator)
		}
		delete(r.configs, allocator)
	}
	delete(req.resources, allocator)
	req.resources = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Alter_Configs
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.resources)) or_return
	for &r in req.resources {
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
		proto.write_array_len(w, len(r.configs)) or_return
		for &c in r.configs {
			proto.write_string(w, c.name) or_return
			proto.write_string(w, c.value, c.value_is_null) or_return
		}
	}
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
		req.resources = make([]Request_Resource, int(n), allocator)
		for i in 0 ..< int(n) {
			req.resources[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.resources[i].resource_name = name
			cn, _ := proto.read_array_len(r) or_return
			if cn > 0 {
				req.resources[i].configs = make([]Request_Config, int(cn), allocator)
				for j in 0 ..< int(cn) {
					cname, _ := proto.read_string_clone(r, allocator) or_return
					req.resources[i].configs[j].name = cname
					cvalue, is_null := proto.read_string_clone(r, allocator) or_return
					req.resources[i].configs[j].value = cvalue
					req.resources[i].configs[j].value_is_null = is_null
				}
			}
		}
	}
	req.validate_only = proto.read_bool(r) or_return
	return
}

Response_Resource :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	resource_type:         i8,
	resource_name:         string,
}

Response :: struct {
	throttle_time_ms: i32,
	responses:        []Response_Resource,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.responses {
		if len(r.error_message) > 0 do delete(r.error_message, allocator)
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
	}
	delete(resp.responses, allocator)
	resp.responses = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Alter_Configs
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.responses)) or_return
	for &r in resp.responses {
		proto.write_i16(w, r.error_code)
		proto.write_string(w, r.error_message, r.error_message_is_null) or_return
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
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
		resp.responses = make([]Response_Resource, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.responses[i].error_code = proto.read_i16(r) or_return
			msg, is_null := proto.read_string_clone(r, allocator) or_return
			resp.responses[i].error_message = msg
			resp.responses[i].error_message_is_null = is_null
			resp.responses[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.responses[i].resource_name = name
		}
	}
	return
}
