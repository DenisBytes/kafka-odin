package kafka

import proto "../protocol"
import "../protocol/createtopics"
import "../protocol/deletetopics"
import "../protocol/listgroups"
import "../protocol/describegroups"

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
		listgroups.response_destroy(&resp, allocator)
		resp = {}
		err = Error(resp.error_code)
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
