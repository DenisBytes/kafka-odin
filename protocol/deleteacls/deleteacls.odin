// Package deleteacls implements the Kafka DeleteAcls request and
// response types for protocol versions v0 through v1.
//
// DeleteAcls removes every (resource, ACL) entry matching each supplied
// filter. The response lists the matching ACLs the broker actually
// removed; an empty matching list with error_code = 0 means the filter
// matched nothing.
package deleteacls

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

Request_Filter :: struct {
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
	filters: []Request_Filter,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &f in req.filters {
		if len(f.resource_name_filter) > 0 do delete(f.resource_name_filter, allocator)
		if len(f.principal_filter)     > 0 do delete(f.principal_filter, allocator)
		if len(f.host_filter)          > 0 do delete(f.host_filter, allocator)
	}
	delete(req.filters, allocator)
	req.filters = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Delete_Acls
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.filters)) or_return
	for &f in req.filters {
		proto.write_i8(w, f.resource_type_filter)
		proto.write_string(w, f.resource_name_filter, f.resource_name_is_null) or_return
		if version >= 1 {
			proto.write_i8(w, f.resource_pattern_type_filter)
		}
		proto.write_string(w, f.principal_filter, f.principal_is_null) or_return
		proto.write_string(w, f.host_filter, f.host_is_null) or_return
		proto.write_i8(w, f.operation)
		proto.write_i8(w, f.permission_type)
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
		req.filters = make([]Request_Filter, int(n), allocator)
		for i in 0 ..< int(n) {
			req.filters[i].resource_type_filter = proto.read_i8(r) or_return
			name, is_null := proto.read_string_clone(r, allocator) or_return
			req.filters[i].resource_name_filter = name
			req.filters[i].resource_name_is_null = is_null
			if version >= 1 {
				req.filters[i].resource_pattern_type_filter = proto.read_i8(r) or_return
			}
			prin, is_null2 := proto.read_string_clone(r, allocator) or_return
			req.filters[i].principal_filter = prin
			req.filters[i].principal_is_null = is_null2
			host, is_null3 := proto.read_string_clone(r, allocator) or_return
			req.filters[i].host_filter = host
			req.filters[i].host_is_null = is_null3
			req.filters[i].operation = proto.read_i8(r) or_return
			req.filters[i].permission_type = proto.read_i8(r) or_return
		}
	}
	return
}

Matching_ACL :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	resource_type:         i8,
	resource_name:         string,
	resource_pattern_type: i8,
	principal:             string,
	host:                  string,
	operation:             i8,
	permission_type:       i8,
}

Filter_Result :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	matching_acls:         []Matching_ACL,
}

Response :: struct {
	throttle_time_ms: i32,
	filter_results:   []Filter_Result,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &fr in resp.filter_results {
		if len(fr.error_message) > 0 do delete(fr.error_message, allocator)
		for &m in fr.matching_acls {
			if len(m.error_message) > 0 do delete(m.error_message, allocator)
			if len(m.resource_name) > 0 do delete(m.resource_name, allocator)
			if len(m.principal)     > 0 do delete(m.principal, allocator)
			if len(m.host)          > 0 do delete(m.host, allocator)
		}
		delete(fr.matching_acls, allocator)
	}
	delete(resp.filter_results, allocator)
	resp.filter_results = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Delete_Acls
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.filter_results)) or_return
	for &fr in resp.filter_results {
		proto.write_i16(w, fr.error_code)
		proto.write_string(w, fr.error_message, fr.error_message_is_null) or_return
		proto.write_array_len(w, len(fr.matching_acls)) or_return
		for &m in fr.matching_acls {
			proto.write_i16(w, m.error_code)
			proto.write_string(w, m.error_message, m.error_message_is_null) or_return
			proto.write_i8(w, m.resource_type)
			proto.write_string(w, m.resource_name) or_return
			if version >= 1 {
				proto.write_i8(w, m.resource_pattern_type)
			}
			proto.write_string(w, m.principal) or_return
			proto.write_string(w, m.host) or_return
			proto.write_i8(w, m.operation)
			proto.write_i8(w, m.permission_type)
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
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.filter_results = make([]Filter_Result, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.filter_results[i].error_code = proto.read_i16(r) or_return
			msg, is_null := proto.read_string_clone(r, allocator) or_return
			resp.filter_results[i].error_message = msg
			resp.filter_results[i].error_message_is_null = is_null
			mn, _ := proto.read_array_len(r) or_return
			if mn > 0 {
				resp.filter_results[i].matching_acls = make([]Matching_ACL, int(mn), allocator)
				for j in 0 ..< int(mn) {
					m := &resp.filter_results[i].matching_acls[j]
					m.error_code = proto.read_i16(r) or_return
					emsg, eis_null := proto.read_string_clone(r, allocator) or_return
					m.error_message = emsg
					m.error_message_is_null = eis_null
					m.resource_type = proto.read_i8(r) or_return
					name, _ := proto.read_string_clone(r, allocator) or_return
					m.resource_name = name
					if version >= 1 {
						m.resource_pattern_type = proto.read_i8(r) or_return
					}
					prin, _ := proto.read_string_clone(r, allocator) or_return
					m.principal = prin
					host, _ := proto.read_string_clone(r, allocator) or_return
					m.host = host
					m.operation = proto.read_i8(r) or_return
					m.permission_type = proto.read_i8(r) or_return
				}
			}
		}
	}
	return
}
