package kafka

import proto "../protocol"
import "../protocol/metadata"

// Metadata_Response re-exports the per-API response type so callers do
// not have to import the protocol/metadata sub-package directly. The
// rest of the Metadata-shaped types (Broker, Topic, Partition) are also
// re-exported below.
Metadata_Response  :: metadata.Response
Metadata_Broker    :: metadata.Response_Broker
Metadata_Topic     :: metadata.Response_Topic
Metadata_Partition :: metadata.Response_Partition

// metadata_response_destroy releases every slice and string owned by a
// Metadata_Response previously populated by conn_metadata. It is safe to
// call on a partially-populated response.
metadata_response_destroy :: metadata.response_destroy

// conn_metadata issues a Metadata v1 request and returns the cluster
// topology together with per-topic partition layout for the named topics.
//
// A nil topics slice (or an empty one) asks the broker to return metadata
// for every topic in the cluster, mirroring upstream's
// Conn.ReadPartitions() with no arguments.
//
// The returned Metadata_Response owns every string and slice it
// references; release them with metadata_response_destroy. On any
// non-nil error the partial allocations are released and the returned
// response is reset to its zero value.
conn_metadata :: proc(
	c: ^Conn,
	topics: []string,
	allocator := context.allocator,
) -> (
	resp: Metadata_Response,
	err: Conn_Error,
) {
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)

	req := metadata.Request {
		topic_names         = topics,
		topic_names_is_null = len(topics) == 0,
	}
	if eerr := metadata.encode_request(&body_writer, &req, 1); eerr != .None {
		err = eerr
		return
	}

	response, nerr := conn_round_trip(c, proto.Api_Key.Metadata, 1, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(response, c.allocator)

	r := proto.wire_reader_make(response)
	werr: proto.Wire_Error
	resp, werr = metadata.decode_response(&r, 1, allocator)
	if werr != .None {
		err = werr
		return
	}
	return
}
