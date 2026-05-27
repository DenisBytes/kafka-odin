// Package endtxn implements the Kafka EndTxn request and response types
// for protocol versions v0 through v2.
//
// EndTxn closes a transaction. committed = true commits and makes every
// record in the transaction visible to read_committed consumers;
// committed = false aborts and marks them for filtering. The producer
// must call this before another transaction can start under the same
// transactional_id.
package endtxn

import proto ".."

// Min_Version is the lowest EndTxn protocol version this package implements.
Min_Version :: i16(0)

// Max_Version is the highest EndTxn protocol version this package
// implements. v3 uses compact encoding and is deferred.
Max_Version :: i16(2)

Request :: struct {
	transactional_id: string,
	producer_id:      i64,
	producer_epoch:   i16,
	committed:        bool,
}

request_destroy :: proc(req: ^Request, allocator := context.allocator) {
	if len(req.transactional_id) > 0 do delete(req.transactional_id, allocator)
	req.transactional_id = ""
}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .End_Txn
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, _: i16) -> proto.Wire_Error {
	proto.write_string(w, req.transactional_id) or_return
	proto.write_i64(w, req.producer_id)
	proto.write_i16(w, req.producer_epoch)
	proto.write_bool(w, req.committed)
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
	tid, _ := proto.read_string_clone(r, allocator) or_return
	req.transactional_id = tid
	req.producer_id = proto.read_i64(r) or_return
	req.producer_epoch = proto.read_i16(r) or_return
	req.committed = proto.read_bool(r) or_return
	return
}

Response :: struct {
	throttle_time_ms: i32,
	error_code:       i16,
}

response_destroy :: proc(_: ^Response, _ := context.allocator) {}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .End_Txn
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, _: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_i16(w, resp.error_code)
	return .None
}

decode_response :: proc(r: ^proto.Wire_Reader, _: i16, _ := context.allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
	resp.error_code = proto.read_i16(r) or_return
	return
}
