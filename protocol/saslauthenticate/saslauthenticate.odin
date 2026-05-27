// Package saslauthenticate implements the Kafka SaslAuthenticate
// request and response types for protocol versions v0 and v1.
//
// SaslAuthenticate carries the opaque challenge/response bytes a SASL
// mechanism exchanges. The semantics of auth_bytes depend on the
// mechanism named in the preceding SaslHandshake: PLAIN ships a single
// "\\x00user\\x00pass" frame; SCRAM-* runs a multi-round exchange.
package saslauthenticate

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

Request :: struct {
	auth_bytes: []u8,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if req.auth_bytes != nil do delete(req.auth_bytes, allocator)
	req.auth_bytes = nil
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Sasl_Authenticate
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_bytes(w, req.auth_bytes) or_return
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
	b, _ := proto.read_bytes_clone(r, allocator) or_return
	req.auth_bytes = b
	return
}

Response :: struct {
	error_code:            i16,
	error_message:         string,
	error_message_is_null: bool,
	auth_bytes:            []u8,
	session_lifetime_ms:   i64,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.error_message) > 0 do delete(resp.error_message, allocator)
	if resp.auth_bytes         != nil do delete(resp.auth_bytes, allocator)
	resp.error_message = ""
	resp.auth_bytes = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Sasl_Authenticate
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i16(w, resp.error_code)
	proto.write_string(w, resp.error_message, resp.error_message_is_null) or_return
	proto.write_bytes(w, resp.auth_bytes) or_return
	if version >= 1 {
		proto.write_i64(w, resp.session_lifetime_ms)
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
	resp.error_code = proto.read_i16(r) or_return
	msg, is_null := proto.read_string_clone(r, allocator) or_return
	resp.error_message = msg
	resp.error_message_is_null = is_null
	ab, _ := proto.read_bytes_clone(r, allocator) or_return
	resp.auth_bytes = ab
	if version >= 1 {
		resp.session_lifetime_ms = proto.read_i64(r) or_return
	}
	return
}
