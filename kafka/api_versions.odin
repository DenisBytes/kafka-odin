package kafka

import proto "../protocol"
import "../protocol/apiversions"

// Conn_Error is the union of failure modes a high-level Conn helper may
// report. A net error indicates a transport-level problem (timeout, closed
// socket, etc.); a wire error indicates the response payload was malformed;
// a kafka.Error carries an error code returned by the broker itself; a
// Reader_Error covers consume-side signals such as "no messages available"
// that are not failures but still terminate a call.
//
// Callers dispatch on the variant to decide whether to reconnect, retry,
// or surface to the user.
Conn_Error :: union {
	Net_Error,
	proto.Wire_Error,
	Error,
	Reader_Error,
}

// Reader_Error enumerates signals that flow out of consume-side helpers
// such as reader_read_message. None of these are transport failures;
// they describe the steady-state outcome of a fetch attempt.
Reader_Error :: enum {
	None,
	No_Messages,
	Offset_Out_Of_Range,
}

// Api_Version_Range captures the (min, max) request versions a broker
// supports for a given API. Returned by conn_api_versions.
Api_Version_Range :: struct {
	api_key:     proto.Api_Key,
	min_version: i16,
	max_version: i16,
}

// conn_api_versions issues an ApiVersions v0 request to the broker and
// returns the list of API ranges the broker reports. The returned slice
// is allocated using the supplied allocator and owned by the caller;
// release it with delete(...).
//
// ApiVersions is always sent at v0 because the client cannot yet know which
// versions of any API the broker supports. The broker is required to reply
// to a v0 request even when negotiating a newer wire format.
conn_api_versions :: proc(
	c: ^Conn,
	allocator := context.allocator,
) -> (
	versions: []Api_Version_Range,
	err: Conn_Error,
) {
	response, nerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(response, c.allocator)

	r := proto.wire_reader_make(response)
	resp, werr := apiversions.decode_response(&r, 0, c.allocator)
	if werr != .None {
		err = werr
		return
	}
	defer apiversions.response_destroy(&resp, c.allocator)

	if resp.error_code != 0 {
		err = Error(resp.error_code)
		return
	}

	versions = make([]Api_Version_Range, len(resp.api_keys), allocator)
	for entry, i in resp.api_keys {
		versions[i] = Api_Version_Range {
			api_key     = proto.Api_Key(entry.api_key),
			min_version = entry.min_version,
			max_version = entry.max_version,
		}
	}
	return
}
