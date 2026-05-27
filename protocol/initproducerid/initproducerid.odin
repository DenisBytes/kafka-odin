// Package initproducerid implements the Kafka InitProducerId request and
// response types for protocol versions v0 through v2.
//
// InitProducerId is the first call a transactional or idempotent producer
// makes: the broker assigns a unique (producer_id, producer_epoch) tuple
// the client embeds in every subsequent Produce request. A nil
// transactional_id requests an idempotent-only producer; a non-nil one
// requests transactional semantics scoped to that id.
package initproducerid

import proto ".."

// Min_Version is the lowest InitProducerId protocol version this package
// implements.
Min_Version :: i16(0)

// Max_Version is the highest InitProducerId protocol version this package
// implements. v3+ adds producer_id/epoch to the request body for
// fencing during fresh InitProducerId calls; v2+ uses compact encoding.
Max_Version :: i16(2)

// Request is the InitProducerId request. transactional_id_is_null = true
// requests an idempotent-only producer (no transactional scope).
Request :: struct {
	transactional_id:         string,
	transactional_id_is_null: bool,
	transaction_timeout_ms:   i32,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.transactional_id) > 0 do delete(req.transactional_id, allocator)
	req.transactional_id = ""
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Init_Producer_Id
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.transactional_id, req.transactional_id_is_null) or_return
	proto.write_i32(w, req.transaction_timeout_ms)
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
	tid, is_null := proto.read_string_clone(r, allocator) or_return
	req.transactional_id = tid
	req.transactional_id_is_null = is_null
	req.transaction_timeout_ms = proto.read_i32(r) or_return
	return
}

Response :: struct {
	throttle_time_ms: i32,
	error_code:       i16,
	producer_id:      i64,
	producer_epoch:   i16,
}

response_destroy :: proc(_: ^Response, _ := context.allocator) {}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Init_Producer_Id
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_i16(w, resp.error_code)
	proto.write_i64(w, resp.producer_id)
	proto.write_i16(w, resp.producer_epoch)
	return .None
}

decode_response :: proc(r: ^proto.Wire_Reader, _: i16, _ := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
	resp.error_code = proto.read_i16(r) or_return
	resp.producer_id = proto.read_i64(r) or_return
	resp.producer_epoch = proto.read_i16(r) or_return
	return
}
