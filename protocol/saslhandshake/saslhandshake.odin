// Package saslhandshake implements the Kafka SaslHandshake request and
// response types for protocol versions v0 and v1.
//
// SaslHandshake is the first step of SASL authentication: the client
// names the mechanism it wants to use (PLAIN, SCRAM-SHA-256, etc.) and
// the broker either confirms (error_code = 0) or returns the list of
// mechanisms it supports. Once accepted, the subsequent
// SaslAuthenticate calls carry the challenge/response bytes specific to
// that mechanism.
package saslhandshake

import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

// MECHANISM_PLAIN is the SASL PLAIN mechanism: username + password in
// the clear. Safe only over TLS-encrypted connections.
MECHANISM_PLAIN :: "PLAIN"

// MECHANISM_SCRAM_SHA_256 is the salted-challenge-response mechanism
// based on SHA-256. Doesn't transmit the password in the clear.
MECHANISM_SCRAM_SHA_256 :: "SCRAM-SHA-256"

// MECHANISM_SCRAM_SHA_512 is the salted-challenge-response mechanism
// based on SHA-512.
MECHANISM_SCRAM_SHA_512 :: "SCRAM-SHA-512"

Request :: struct {
	mechanism: string,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.mechanism) > 0 do delete(req.mechanism, allocator)
	req.mechanism = ""
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Sasl_Handshake
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.mechanism) or_return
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
	m, _ := proto.read_string_clone(r, allocator) or_return
	req.mechanism = m
	return
}

Response :: struct {
	error_code: i16,
	mechanisms: []string,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	for s in resp.mechanisms {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(resp.mechanisms, allocator)
	resp.mechanisms = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Sasl_Handshake
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i16(w, resp.error_code)
	proto.write_array_len(w, len(resp.mechanisms)) or_return
	for s in resp.mechanisms {
		proto.write_string(w, s) or_return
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
	resp.error_code = proto.read_i16(r) or_return
	n, _ := proto.read_array_len(r) or_return
	if n > 0 {
		resp.mechanisms = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(r, allocator) or_return
			resp.mechanisms[i] = s
		}
	}
	return
}
