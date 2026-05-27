package kafka

import proto "../protocol"
import "../protocol/createtopics"
import "../protocol/deletetopics"
import "../protocol/listgroups"
import "../protocol/describegroups"
import "../protocol/describeconfigs"
import "../protocol/alterconfigs"
import "../protocol/createpartitions"
import "../protocol/deletegroups"
import "../protocol/createacls"
import "../protocol/describeacls"
import "../protocol/deleteacls"
import "../protocol/electleaders"
import "../protocol/offsetdelete"
import "../protocol/describecluster"

// conn_create_topics issues a CreateTopics v2 request and returns the
// per-topic outcome. Each Response_Topic carries either error_code == 0
// (success) or a non-zero code with an optional error_message.
//
// CreateTopics must be sent to the cluster controller; conn_metadata's
// controller_id field names it. The caller is responsible for dialing
// the right broker before issuing this call.
conn_create_topics :: proc(
	c: ^Conn,
	topics: []createtopics.Request_Topic,
	timeout_ms: i32 = 5000,
	allocator := context.allocator,
) -> (
	resp: createtopics.Response,
	err: Conn_Error,
) {
	req := createtopics.Request{topics = topics, timeout_ms = timeout_ms}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := createtopics.encode_request(&body_writer, &req, 2); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Create_Topics, 2, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = createtopics.decode_response(&r, 2, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_delete_topics issues a DeleteTopics v1 request and returns the
// per-topic outcome. Like CreateTopics, this must be sent to the
// controller; the caller is responsible for picking the right Conn.
conn_delete_topics :: proc(
	c: ^Conn,
	topic_names: []string,
	timeout_ms: i32 = 5000,
	allocator := context.allocator,
) -> (
	resp: deletetopics.Response,
	err: Conn_Error,
) {
	req := deletetopics.Request{topic_names = topic_names, timeout_ms = timeout_ms}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := deletetopics.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Delete_Topics, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = deletetopics.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_list_groups issues a ListGroups v1 request enumerating every
// consumer group the contacted broker coordinates. A full cluster-wide
// listing requires fanning the call out across every broker.
conn_list_groups :: proc(
	c: ^Conn,
	allocator := context.allocator,
) -> (
	resp: listgroups.Response,
	err: Conn_Error,
) {
	req := listgroups.Request{}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := listgroups.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.List_Groups, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = listgroups.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		listgroups.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// conn_describe_groups issues a DescribeGroups v1 request returning
// detailed state for the named groups (membership, protocol, assignment
// metadata). The caller must call response_destroy on the result.
conn_describe_groups :: proc(
	c: ^Conn,
	groups: []string,
	allocator := context.allocator,
) -> (
	resp: describegroups.Response,
	err: Conn_Error,
) {
	req := describegroups.Request{groups = groups}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := describegroups.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Describe_Groups, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = describegroups.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_describe_configs issues a DescribeConfigs v1 request returning
// the current configuration entries on the supplied topic / broker
// resources. The caller owns the resulting response and must call
// describeconfigs.response_destroy on it once done.
conn_describe_configs :: proc(
	c: ^Conn,
	resources: []describeconfigs.Request_Resource,
	allocator := context.allocator,
) -> (
	resp: describeconfigs.Response,
	err: Conn_Error,
) {
	req := describeconfigs.Request{resources = resources, include_synonyms = false}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := describeconfigs.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Describe_Configs, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = describeconfigs.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_alter_configs issues an AlterConfigs v1 request, rewriting the
// supplied configuration entries on each named resource. The first
// per-resource non-zero error code wins.
conn_alter_configs :: proc(c: ^Conn, resources: []alterconfigs.Request_Resource, validate_only := false) -> Conn_Error {
	req := alterconfigs.Request{resources = resources, validate_only = validate_only}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := alterconfigs.encode_request(&body_writer, &req, 1); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Alter_Configs, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := alterconfigs.decode_response(&r, 1, c.allocator)
	if werr != .None {
		return werr
	}
	defer alterconfigs.response_destroy(&resp, c.allocator)
	for &rr in resp.responses {
		if rr.error_code != 0 {
			return Error(rr.error_code)
		}
	}
	return nil
}

// conn_create_partitions issues a CreatePartitions v1 request adding
// new partitions to the supplied topics. The first failing topic's
// error code wins; per-topic outcomes can be inspected through the
// returned response.
conn_create_partitions :: proc(
	c: ^Conn,
	topics: []createpartitions.Request_Topic,
	timeout_ms: i32 = 5000,
	allocator := context.allocator,
) -> (
	resp: createpartitions.Response,
	err: Conn_Error,
) {
	req := createpartitions.Request{topics = topics, timeout_ms = timeout_ms}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := createpartitions.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Create_Partitions, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = createpartitions.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_delete_groups issues a DeleteGroups v1 request removing the
// named consumer groups. The first failing per-group error code wins.
conn_delete_groups :: proc(c: ^Conn, group_ids: []string) -> Conn_Error {
	req := deletegroups.Request{group_ids = group_ids}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := deletegroups.encode_request(&body_writer, &req, 1); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Delete_Groups, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := deletegroups.decode_response(&r, 1, c.allocator)
	if werr != .None {
		return werr
	}
	defer deletegroups.response_destroy(&resp, c.allocator)
	for &g in resp.responses {
		if g.error_code != 0 {
			return Error(g.error_code)
		}
	}
	return nil
}

// conn_create_acls issues a CreateAcls v1 request adding ACL entries.
// The first failing per-ACL error code wins.
conn_create_acls :: proc(c: ^Conn, creations: []createacls.Request_ACL) -> Conn_Error {
	req := createacls.Request{creations = creations}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := createacls.encode_request(&body_writer, &req, 1); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Create_Acls, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := createacls.decode_response(&r, 1, c.allocator)
	if werr != .None {
		return werr
	}
	defer createacls.response_destroy(&resp, c.allocator)
	for &a in resp.results {
		if a.error_code != 0 {
			return Error(a.error_code)
		}
	}
	return nil
}

// conn_describe_acls issues a DescribeAcls v1 request enumerating the
// ACL entries matching the supplied filter. The caller owns the
// resulting response and must call describeacls.response_destroy.
conn_describe_acls :: proc(
	c: ^Conn,
	filter: describeacls.ACL_Filter,
	allocator := context.allocator,
) -> (
	resp: describeacls.Response,
	err: Conn_Error,
) {
	req := describeacls.Request{filter = filter}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := describeacls.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Describe_Acls, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = describeacls.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		describeacls.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// conn_delete_acls issues a DeleteAcls v1 request, dropping every ACL
// matching at least one of the supplied filters. The caller owns the
// returned filter-results slice and must call deleteacls.response_destroy.
conn_delete_acls :: proc(
	c: ^Conn,
	filters: []deleteacls.Request_Filter,
	allocator := context.allocator,
) -> (
	resp: deleteacls.Response,
	err: Conn_Error,
) {
	req := deleteacls.Request{filters = filters}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := deleteacls.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Delete_Acls, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = deleteacls.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}

// conn_elect_leaders issues an ElectLeaders v1 request triggering a
// preferred-replica or unclean election on the named partitions.
conn_elect_leaders :: proc(
	c: ^Conn,
	election_type: i8,
	topic_partitions: []electleaders.Request_Topic_Partitions,
	timeout_ms: i32 = 5000,
	allocator := context.allocator,
) -> (
	resp: electleaders.Response,
	err: Conn_Error,
) {
	req := electleaders.Request {
		election_type    = election_type,
		topic_partitions = topic_partitions,
		timeout_ms       = timeout_ms,
	}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := electleaders.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Elect_Leaders, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = electleaders.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		electleaders.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}

// conn_offset_delete issues an OffsetDelete v0 request, dropping the
// committed offset entries the group holds for the named
// (topic, partition) pairs.
conn_offset_delete :: proc(c: ^Conn, group_id: string, topics: []offsetdelete.Request_Topic) -> Conn_Error {
	req := offsetdelete.Request{group_id = group_id, topics = topics}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := offsetdelete.encode_request(&body_writer, &req, 0); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Offset_Delete, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := offsetdelete.decode_response(&r, 0, c.allocator)
	if werr != .None {
		return werr
	}
	defer offsetdelete.response_destroy(&resp, c.allocator)
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}
	for &t in resp.topics {
		for &p in t.partitions {
			if p.error_code != 0 {
				return Error(p.error_code)
			}
		}
	}
	return nil
}

// conn_describe_cluster issues a DescribeCluster v1 request and
// returns the broker list, controller id, and cluster id. Leaner
// than conn_metadata when the caller does not need topic data; only
// works against Kafka 2.8+ brokers (the API was introduced in
// KIP-700).
conn_describe_cluster :: proc(
	c: ^Conn,
	endpoint_type: i8 = describecluster.ENDPOINT_TYPE_BROKERS,
	allocator := context.allocator,
) -> (
	resp: describecluster.Response,
	err: Conn_Error,
) {
	req := describecluster.Request{endpoint_type = endpoint_type}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := describecluster.encode_request(&body_writer, &req, 1); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Describe_Cluster, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	werr: proto.Wire_Error
	resp, werr = describecluster.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	if resp.error_code != 0 {
		code := resp.error_code
		describecluster.response_destroy(&resp, allocator)
		resp = {}
		err = Error(code)
		return
	}
	return
}
