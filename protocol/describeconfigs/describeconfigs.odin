// Package describeconfigs implements the Kafka DescribeConfigs request
// and response types for protocol versions v0 through v2.
//
// DescribeConfigs returns the current values of every (or a requested
// subset of) configuration entry on a broker or topic resource. Topic
// requests can go to any broker; broker requests must be directed at
// the specific broker the resource_name names.
package describeconfigs

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(2)

// RESOURCE_TYPE_TOPIC identifies a topic resource in a DescribeConfigs
// request.
RESOURCE_TYPE_TOPIC :: i8(2)

// RESOURCE_TYPE_BROKER identifies a broker resource in a DescribeConfigs
// request.
RESOURCE_TYPE_BROKER :: i8(4)

Request_Resource :: struct {
	resource_type:        i8,
	resource_name:        string,
	config_names:         []string,
	config_names_is_null: bool,
}

Request :: struct {
	resources:        []Request_Resource,
	include_synonyms: bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	for &r in req.resources {
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
		for s in r.config_names {
			if len(s) > 0 do delete(s, allocator)
		}
		delete(r.config_names, allocator)
	}
	delete(req.resources, allocator)
	req.resources = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Describe_Configs
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_array_len(w, len(req.resources)) or_return
	for &r in req.resources {
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
		if r.config_names_is_null {
			proto.write_array_len(w, 0, true) or_return
		} else {
			proto.write_array_len(w, len(r.config_names)) or_return
			for s in r.config_names {
				proto.write_string(w, s) or_return
			}
		}
	}
	if version >= 1 {
		proto.write_bool(w, req.include_synonyms)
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
		req.resources = make([]Request_Resource, int(n), allocator)
		for i in 0 ..< int(n) {
			req.resources[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			req.resources[i].resource_name = name
			cn, is_null := proto.read_array_len(r) or_return
			req.resources[i].config_names_is_null = is_null
			if !is_null && cn > 0 {
				req.resources[i].config_names = make([]string, int(cn), allocator)
				for j in 0 ..< int(cn) {
					s, _ := proto.read_string_clone(r, allocator) or_return
					req.resources[i].config_names[j] = s
				}
			}
		}
	}
	if version >= 1 {
		req.include_synonyms = proto.read_bool(r) or_return
	}
	return
}

Response_Config_Synonym :: struct {
	name:          string,
	value:         string,
	value_is_null: bool,
	source:        i8,
}

Response_Config_Entry :: struct {
	name:          string,
	value:         string,
	value_is_null: bool,
	read_only:     bool,
	is_default:    bool,
	source:        i8,
	is_sensitive:  bool,
	synonyms:      []Response_Config_Synonym,
}

Response_Resource :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	resource_type:         i8,
	resource_name:         string,
	configs:               []Response_Config_Entry,
}

Response :: struct {
	throttle_time_ms: i32,
	resources:        []Response_Resource,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for &r in resp.resources {
		if len(r.error_message) > 0 do delete(r.error_message, allocator)
		if len(r.resource_name) > 0 do delete(r.resource_name, allocator)
		for &c in r.configs {
			if len(c.name)  > 0 do delete(c.name, allocator)
			if len(c.value) > 0 do delete(c.value, allocator)
			for &s in c.synonyms {
				if len(s.name)  > 0 do delete(s.name, allocator)
				if len(s.value) > 0 do delete(s.value, allocator)
			}
			delete(c.synonyms, allocator)
		}
		delete(r.configs, allocator)
	}
	delete(resp.resources, allocator)
	resp.resources = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Describe_Configs
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_array_len(w, len(resp.resources)) or_return
	for &r in resp.resources {
		proto.write_i16(w, r.error_code)
		proto.write_string(w, r.error_message, r.error_message_is_null) or_return
		proto.write_i8(w, r.resource_type)
		proto.write_string(w, r.resource_name) or_return
		proto.write_array_len(w, len(r.configs)) or_return
		for &c in r.configs {
			proto.write_string(w, c.name) or_return
			proto.write_string(w, c.value, c.value_is_null) or_return
			proto.write_bool(w, c.read_only)
			if version == 0 {
				proto.write_bool(w, c.is_default)
			}
			if version >= 1 {
				proto.write_i8(w, c.source)
			}
			proto.write_bool(w, c.is_sensitive)
			if version >= 1 {
				proto.write_array_len(w, len(c.synonyms)) or_return
				for &s in c.synonyms {
					proto.write_string(w, s.name) or_return
					proto.write_string(w, s.value, s.value_is_null) or_return
					proto.write_i8(w, s.source)
				}
			}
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
		resp.resources = make([]Response_Resource, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.resources[i].error_code = proto.read_i16(r) or_return
			msg, is_null := proto.read_string_clone(r, allocator) or_return
			resp.resources[i].error_message = msg
			resp.resources[i].error_message_is_null = is_null
			resp.resources[i].resource_type = proto.read_i8(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.resources[i].resource_name = name
			cn, _ := proto.read_array_len(r) or_return
			if cn > 0 {
				resp.resources[i].configs = make([]Response_Config_Entry, int(cn), allocator)
				for j in 0 ..< int(cn) {
					c := &resp.resources[i].configs[j]
					cname, _ := proto.read_string_clone(r, allocator) or_return
					c.name = cname
					cvalue, is_null2 := proto.read_string_clone(r, allocator) or_return
					c.value = cvalue
					c.value_is_null = is_null2
					c.read_only = proto.read_bool(r) or_return
					if version == 0 {
						c.is_default = proto.read_bool(r) or_return
					}
					if version >= 1 {
						c.source = proto.read_i8(r) or_return
					}
					c.is_sensitive = proto.read_bool(r) or_return
					if version >= 1 {
						sn, _ := proto.read_array_len(r) or_return
						if sn > 0 {
							c.synonyms = make([]Response_Config_Synonym, int(sn), allocator)
							for k in 0 ..< int(sn) {
								syn := &c.synonyms[k]
								sname, _ := proto.read_string_clone(r, allocator) or_return
								syn.name = sname
								svalue, is_null3 := proto.read_string_clone(r, allocator) or_return
								syn.value = svalue
								syn.value_is_null = is_null3
								syn.source = proto.read_i8(r) or_return
							}
						}
					}
				}
			}
		}
	}
	return
}
