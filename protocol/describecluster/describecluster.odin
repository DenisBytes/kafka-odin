// Package describecluster implements the Kafka DescribeCluster request
// and response types (API key 60, introduced in Kafka 2.8 via KIP-700).
// DescribeCluster is a leaner alternative to Metadata: it returns just
// the cluster's broker list, controller id, and cluster id, without
// any topic metadata.
//
// Wire encoding is KIP-482 flexible from v0; v1 added the
// endpoint_type discriminator KIP-919 introduced.
package describecluster

import "core:mem"
import proto ".."

Min_Version :: i16(0)
Max_Version :: i16(1)

// ENDPOINT_TYPE_BROKERS asks the responding broker to enumerate the
// cluster's broker endpoints.
ENDPOINT_TYPE_BROKERS :: i8(1)

// ENDPOINT_TYPE_CONTROLLERS asks the responding broker to enumerate
// the cluster's KRaft controller endpoints (v1+).
ENDPOINT_TYPE_CONTROLLERS :: i8(2)

Request :: struct {
	include_cluster_authorized_operations: bool,
	endpoint_type:                         i8, // v1+
}

request_destroy :: proc(_: ^Request, _ := context.allocator) {}

request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Describe_Cluster
}

encode_request :: proc(w: ^proto.Wire_Writer, req: ^Request, version: i16) -> proto.Wire_Error {
	proto.write_bool(w, req.include_cluster_authorized_operations)
	if version >= 1 {
		proto.write_i8(w, req.endpoint_type)
	}
	proto.write_empty_tagged_fields(w)
	return .None
}

decode_request :: proc(r: ^proto.Wire_Reader, version: i16, _ := context.allocator) -> (req: Request, err: proto.Wire_Error) {
	req.include_cluster_authorized_operations = proto.read_bool(r) or_return
	if version >= 1 {
		req.endpoint_type = proto.read_i8(r) or_return
	}
	proto.read_tagged_fields(r) or_return
	return
}

Response_Broker :: struct {
	broker_id:    i32,
	host:         string,
	port:         i32,
	rack:         string,
	rack_is_null: bool,
}

Response :: struct {
	throttle_time_ms:               i32,
	error_code:                     i16,
	error_message:                  string,
	error_message_is_null:          bool,
	endpoint_type:                  i8, // v1+
	cluster_id:                     string,
	controller_id:                  i32,
	brokers:                        []Response_Broker,
	cluster_authorized_operations:  i32,
}

response_destroy :: proc(resp: ^Response, allocator := context.allocator) {
	if len(resp.error_message) > 0 do delete(resp.error_message, allocator)
	if len(resp.cluster_id)    > 0 do delete(resp.cluster_id, allocator)
	resp.error_message = ""
	resp.cluster_id = ""
	for &b in resp.brokers {
		if len(b.host) > 0 do delete(b.host, allocator)
		if len(b.rack) > 0 do delete(b.rack, allocator)
	}
	delete(resp.brokers, allocator)
	resp.brokers = nil
}

response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Describe_Cluster
}

encode_response :: proc(w: ^proto.Wire_Writer, resp: ^Response, version: i16) -> proto.Wire_Error {
	proto.write_i32(w, resp.throttle_time_ms)
	proto.write_i16(w, resp.error_code)
	proto.write_compact_string(w, resp.error_message, resp.error_message_is_null)
	if version >= 1 {
		proto.write_i8(w, resp.endpoint_type)
	}
	proto.write_compact_string(w, resp.cluster_id)
	proto.write_i32(w, resp.controller_id)
	proto.write_compact_array_len(w, len(resp.brokers))
	for &b in resp.brokers {
		proto.write_i32(w, b.broker_id)
		proto.write_compact_string(w, b.host)
		proto.write_i32(w, b.port)
		proto.write_compact_string(w, b.rack, b.rack_is_null)
		proto.write_empty_tagged_fields(w)
	}
	proto.write_i32(w, resp.cluster_authorized_operations)
	proto.write_empty_tagged_fields(w)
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
decode_response_internal :: proc(r: ^proto.Wire_Reader, version: i16, allocator: mem.Allocator) -> (resp: Response, err: proto.Wire_Error) {
	resp.throttle_time_ms = proto.read_i32(r) or_return
	resp.error_code = proto.read_i16(r) or_return

	msg, msg_null, merr := proto.read_compact_string(r)
	if merr != .None { err = merr; return }
	resp.error_message = clone_string(msg, allocator)
	resp.error_message_is_null = msg_null

	if version >= 1 {
		resp.endpoint_type = proto.read_i8(r) or_return
	}

	cid, _, cerr := proto.read_compact_string(r)
	if cerr != .None { err = cerr; return }
	resp.cluster_id = clone_string(cid, allocator)

	resp.controller_id = proto.read_i32(r) or_return

	n, _ := proto.read_compact_array_len(r) or_return
	if n > 0 {
		resp.brokers = make([]Response_Broker, int(n), allocator)
		for i in 0 ..< int(n) {
			resp.brokers[i].broker_id = proto.read_i32(r) or_return
			host, _, herr := proto.read_compact_string(r)
			if herr != .None { err = herr; return }
			resp.brokers[i].host = clone_string(host, allocator)
			resp.brokers[i].port = proto.read_i32(r) or_return
			rack, rack_null, rerr := proto.read_compact_string(r)
			if rerr != .None { err = rerr; return }
			resp.brokers[i].rack = clone_string(rack, allocator)
			resp.brokers[i].rack_is_null = rack_null
			proto.read_tagged_fields(r) or_return
		}
	}
	resp.cluster_authorized_operations = proto.read_i32(r) or_return
	proto.read_tagged_fields(r) or_return
	return
}

@(private)
clone_string :: proc(s: string, allocator: mem.Allocator) -> string {
	if len(s) == 0 {
		return ""
	}
	buf := make([]u8, len(s), allocator)
	copy(buf, transmute([]u8)s)
	return string(buf)
}
