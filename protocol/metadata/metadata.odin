// Package metadata implements the Kafka Metadata request and response types
// for protocol versions v0 through v8.
//
// Metadata is the broker discovery API. Clients send a Metadata request to
// any broker and receive back the full cluster topology: the list of
// brokers, their host/port/rack, and for each requested topic the partition
// layout including leader, replica set, and ISR. Newer versions add fields
// for throttling, controller identification, auto-topic creation, and
// per-resource authorized-operations metadata.
package metadata

import proto ".."

// Min_Version is the lowest Metadata protocol version this package implements.
Min_Version :: i16(0)

// Max_Version is the highest Metadata protocol version this package
// implements.
Max_Version :: i16(8)

// Request is the Metadata request.
//
// topic_names is the list of topic names whose metadata the broker should
// return. A nil topic_names with topic_names_is_null = true asks the broker
// to return metadata for every topic in the cluster (v0-v8). The other
// boolean fields are gated by protocol version; see encode_request for the
// exact wire layout per version.
Request :: struct {
	topic_names:                           []string,
	topic_names_is_null:                   bool,
	allow_auto_topic_creation:             bool,
	include_cluster_authorized_operations: bool,
	include_topic_authorized_operations:   bool,
}

// request_destroy releases the topic_names slice and the strings it owns.
// It is safe to call on a partially-populated Request: empty strings and
// nil slices are skipped.
request_destroy :: proc(r: ^Request, allocator := context.allocator) {
	for s in r.topic_names {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(r.topic_names, allocator)
	r.topic_names = nil
}

// request_api_key returns the Kafka API key (Metadata).
request_api_key :: proc(_: ^Request) -> proto.Api_Key {
	return .Metadata
}

// encode_request writes a Metadata request body to w according to version.
encode_request :: proc(w: ^proto.Wire_Writer, r: ^Request, version: i16) -> proto.Wire_Error {
	if r.topic_names_is_null {
		proto.write_array_len(w, 0, true) or_return
	} else {
		proto.write_array_len(w, len(r.topic_names)) or_return
		for s in r.topic_names {
			proto.write_string(w, s) or_return
		}
	}
	if version >= 4 {
		proto.write_bool(w, r.allow_auto_topic_creation)
	}
	if version >= 8 {
		proto.write_bool(w, r.include_cluster_authorized_operations)
		proto.write_bool(w, r.include_topic_authorized_operations)
	}
	return .None
}

// decode_request reads a Metadata request body from r. The returned Request
// owns its topic_names slice and the strings it contains; call
// request_destroy to release them. On any non-.None error the partial
// allocations are released and the returned Request is reset to its zero
// value so the caller never inherits an undelivered request.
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
	n, is_null := proto.read_array_len(r) or_return
	req.topic_names_is_null = is_null
	if !is_null && n > 0 {
		req.topic_names = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(r, allocator) or_return
			req.topic_names[i] = s
		}
	}
	if version >= 4 {
		req.allow_auto_topic_creation = proto.read_bool(r) or_return
	}
	if version >= 8 {
		req.include_cluster_authorized_operations = proto.read_bool(r) or_return
		req.include_topic_authorized_operations = proto.read_bool(r) or_return
	}
	return
}

// Response is the parsed Metadata response. Version-conditional fields
// (throttle_time_ms, cluster_id, controller_id, ...) are populated only when
// the negotiated version supports them and are left at their zero values
// otherwise.
Response :: struct {
	throttle_time_ms:              i32,
	brokers:                       []Response_Broker,
	cluster_id:                    string,
	cluster_id_is_null:            bool,
	controller_id:                 i32,
	topics:                        []Response_Topic,
	cluster_authorized_operations: i32,
}

// Response_Broker describes a single broker in the Metadata response.
// rack is populated only on v1+; it is the empty string and rack_is_null is
// true on v0.
Response_Broker :: struct {
	node_id:      i32,
	host:         string,
	port:         i32,
	rack:         string,
	rack_is_null: bool,
}

// Response_Topic describes a single topic in the Metadata response.
// topic_id is the 16-byte UUID Kafka 4.x assigns to every topic
// (KIP-516); it is read from the wire on v10+ and zero-valued
// otherwise. Callers building a topic-id-aware client (Reader using
// Fetch v13+) consult kafka.Topic_Id_Cache to look it up by name.
Response_Topic :: struct {
	error_code:                  i16,
	name:                        string,
	topic_id:                    [16]u8,
	is_internal:                 bool,
	partitions:                  []Response_Partition,
	topic_authorized_operations: i32,
}

// Response_Partition describes a single partition of a Response_Topic.
Response_Partition :: struct {
	error_code:       i16,
	partition_index:  i32,
	leader_id:        i32,
	leader_epoch:     i32,
	replica_nodes:    []i32,
	isr_nodes:        []i32,
	offline_replicas: []i32,
}

// response_destroy releases every slice and string allocated by
// decode_response (via the same allocator). It is safe to call on a
// partially-populated Response: empty strings and nil slices are skipped,
// so an undelivered response from a mid-decode error is cleaned correctly.
response_destroy :: proc(r: ^Response, allocator := context.allocator) {
	for &b in r.brokers {
		if len(b.host) > 0 do delete(b.host, allocator)
		if len(b.rack) > 0 do delete(b.rack, allocator)
	}
	delete(r.brokers, allocator)
	r.brokers = nil

	if len(r.cluster_id) > 0 do delete(r.cluster_id, allocator)
	r.cluster_id = ""

	for &topic in r.topics {
		if len(topic.name) > 0 do delete(topic.name, allocator)
		for &p in topic.partitions {
			delete(p.replica_nodes, allocator)
			delete(p.isr_nodes, allocator)
			delete(p.offline_replicas, allocator)
		}
		delete(topic.partitions, allocator)
	}
	delete(r.topics, allocator)
	r.topics = nil
}

// response_api_key returns the Kafka API key (Metadata).
response_api_key :: proc(_: ^Response) -> proto.Api_Key {
	return .Metadata
}

// encode_response writes a Metadata response body to w according to version.
encode_response :: proc(w: ^proto.Wire_Writer, r: ^Response, version: i16) -> proto.Wire_Error {
	if version >= 3 {
		proto.write_i32(w, r.throttle_time_ms)
	}
	proto.write_array_len(w, len(r.brokers)) or_return
	for &b in r.brokers {
		proto.write_i32(w, b.node_id)
		proto.write_string(w, b.host) or_return
		proto.write_i32(w, b.port)
		if version >= 1 {
			proto.write_string(w, b.rack, b.rack_is_null) or_return
		}
	}
	if version >= 2 {
		proto.write_string(w, r.cluster_id, r.cluster_id_is_null) or_return
	}
	if version >= 1 {
		proto.write_i32(w, r.controller_id)
	}
	proto.write_array_len(w, len(r.topics)) or_return
	for &topic in r.topics {
		proto.write_i16(w, topic.error_code)
		proto.write_string(w, topic.name) or_return
		if version >= 1 {
			proto.write_bool(w, topic.is_internal)
		}
		proto.write_array_len(w, len(topic.partitions)) or_return
		for &p in topic.partitions {
			proto.write_i16(w, p.error_code)
			proto.write_i32(w, p.partition_index)
			proto.write_i32(w, p.leader_id)
			if version >= 7 {
				proto.write_i32(w, p.leader_epoch)
			}
			write_i32_array(w, p.replica_nodes) or_return
			write_i32_array(w, p.isr_nodes) or_return
			if version >= 5 {
				write_i32_array(w, p.offline_replicas) or_return
			}
		}
		if version >= 8 {
			proto.write_i32(w, topic.topic_authorized_operations)
		}
	}
	if version >= 8 {
		proto.write_i32(w, r.cluster_authorized_operations)
	}
	return .None
}

// decode_response reads a Metadata response body from r according to the
// negotiated protocol version. The returned Response owns every string and
// slice it references; call response_destroy to release them. On any
// non-.None error the partial allocations are released and the response is
// reset to its zero value so the caller never inherits an undelivered
// response.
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
	if version >= 3 {
		resp.throttle_time_ms = proto.read_i32(r) or_return
	}

	brokers_n, _ := proto.read_array_len(r) or_return
	if brokers_n > 0 {
		resp.brokers = make([]Response_Broker, int(brokers_n), allocator)
		for i in 0 ..< int(brokers_n) {
			resp.brokers[i].node_id = proto.read_i32(r) or_return
			host, _ := proto.read_string_clone(r, allocator) or_return
			resp.brokers[i].host = host
			resp.brokers[i].port = proto.read_i32(r) or_return
			if version >= 1 {
				rack, rack_is_null := proto.read_string_clone(r, allocator) or_return
				resp.brokers[i].rack = rack
				resp.brokers[i].rack_is_null = rack_is_null
			} else {
				resp.brokers[i].rack_is_null = true
			}
		}
	}

	if version >= 2 {
		cluster_id, cluster_id_is_null := proto.read_string_clone(r, allocator) or_return
		resp.cluster_id = cluster_id
		resp.cluster_id_is_null = cluster_id_is_null
	} else {
		resp.cluster_id_is_null = true
	}

	if version >= 1 {
		resp.controller_id = proto.read_i32(r) or_return
	}

	topics_n, _ := proto.read_array_len(r) or_return
	if topics_n > 0 {
		resp.topics = make([]Response_Topic, int(topics_n), allocator)
		for i in 0 ..< int(topics_n) {
			resp.topics[i].error_code = proto.read_i16(r) or_return
			name, _ := proto.read_string_clone(r, allocator) or_return
			resp.topics[i].name = name
			if version >= 1 {
				resp.topics[i].is_internal = proto.read_bool(r) or_return
			}
			partitions_n, _ := proto.read_array_len(r) or_return
			if partitions_n > 0 {
				resp.topics[i].partitions = make([]Response_Partition, int(partitions_n), allocator)
				for j in 0 ..< int(partitions_n) {
					p := &resp.topics[i].partitions[j]
					p.error_code = proto.read_i16(r) or_return
					p.partition_index = proto.read_i32(r) or_return
					p.leader_id = proto.read_i32(r) or_return
					if version >= 7 {
						p.leader_epoch = proto.read_i32(r) or_return
					}
					read_i32_array(r, &p.replica_nodes, allocator) or_return
					read_i32_array(r, &p.isr_nodes, allocator) or_return
					if version >= 5 {
						read_i32_array(r, &p.offline_replicas, allocator) or_return
					}
				}
			}
			if version >= 8 {
				resp.topics[i].topic_authorized_operations = proto.read_i32(r) or_return
			}
		}
	}

	if version >= 8 {
		resp.cluster_authorized_operations = proto.read_i32(r) or_return
	}
	return
}

@(private)
write_i32_array :: proc(w: ^proto.Wire_Writer, xs: []i32) -> proto.Wire_Error {
	proto.write_array_len(w, len(xs)) or_return
	for x in xs {
		proto.write_i32(w, x)
	}
	return .None
}

@(private)
read_i32_array :: proc(r: ^proto.Wire_Reader, out: ^[]i32, allocator := context.allocator) -> proto.Wire_Error {
	n, _ := proto.read_array_len(r) or_return
	if n <= 0 {
		return .None
	}
	out^ = make([]i32, int(n), allocator)
	for i in 0 ..< int(n) {
		out^[i] = proto.read_i32(r) or_return
	}
	return .None
}
