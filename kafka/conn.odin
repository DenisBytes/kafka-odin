package kafka

import "core:mem"
import "core:net"
import "core:sync"
import "core:time"

import proto "../protocol"

// DEFAULT_CLIENT_ID is the client-id string Conn advertises when the caller
// does not supply one. Brokers log this value for every connection.
DEFAULT_CLIENT_ID :: "kafka-odin"

// DEFAULT_READ_TIMEOUT is the deadline a Conn applies to a single response
// read when the caller has not set one explicitly. It matches upstream's
// default of ten seconds.
DEFAULT_READ_TIMEOUT :: 10 * time.Second

// DEFAULT_WRITE_TIMEOUT is the deadline a Conn applies to a single request
// write when the caller has not set one explicitly.
DEFAULT_WRITE_TIMEOUT :: 10 * time.Second

// Net_Error enumerates the transport-level failure modes a Conn may report.
// These are distinct from broker-side protocol error codes (Error) and from
// wire-format errors (proto.Wire_Error), so callers can dispatch on the
// source of a failure.
Net_Error :: enum {
	None,
	Dial_Failed,
	Send_Failed,
	Recv_Failed,
	Closed,
	Timeout,
	Short_Read,
	Invalid_Response,
	Correlation_Mismatch,
}

// Conn represents a single TCP connection to a Kafka broker.
//
// Conn implements the wire-level request/response framing used by every
// Kafka API: each request is prefixed with its length and tagged with a
// correlation id that the broker echoes back on the response, allowing the
// reader to match a response to the request that produced it.
//
// Conn is safe to use from multiple goroutines but does not multiplex
// in-flight requests: a single mutex (mu) is held across each full
// round-trip, so concurrent callers are serialized. A future revision can
// split the lock and add upstream's mismatch-retry path once we need to
// pipeline requests on one connection.
Conn :: struct {
	socket: net.TCP_Socket,

	mu:             sync.Mutex,
	correlation_id: i32,

	client_id: string,

	// Deadlines applied to the underlying socket as Receive_Timeout /
	// Send_Timeout. Zero means "use DEFAULT_*_TIMEOUT".
	read_deadline:  time.Duration,
	write_deadline: time.Duration,

	closed: bool,

	allocator: mem.Allocator,
}

// conn_make wraps an already-connected TCP socket in a Conn. Use dial when
// you have an address; conn_make exists so callers in tests can drive the
// connection over a non-Kafka listener.
conn_make :: proc(
	socket: net.TCP_Socket,
	client_id := DEFAULT_CLIENT_ID,
	allocator := context.allocator,
) -> ^Conn {
	c := new(Conn, allocator)
	c.socket = socket
	c.client_id = client_id
	c.read_deadline = DEFAULT_READ_TIMEOUT
	c.write_deadline = DEFAULT_WRITE_TIMEOUT
	c.allocator = allocator
	conn_apply_socket_timeouts(c)
	return c
}

// conn_close releases the underlying socket and any resources owned by the
// connection. The Conn must not be used afterwards.
conn_close :: proc(c: ^Conn) {
	if c == nil {
		return
	}
	conn_close_socket(c)
	free(c, c.allocator)
}

// conn_close_socket shuts the socket down without freeing the surrounding
// Conn. Internal callers use it on an unrecoverable wire-protocol error
// so the public conn_round_trip path can leave the Conn pointer usable for
// the caller's final conn_close.
@(private)
conn_close_socket :: proc(c: ^Conn) {
	if c.closed {
		return
	}
	c.closed = true
	net.close(c.socket)
}

// conn_set_read_deadline sets the maximum wall-clock duration a single
// response read may take before failing with .Timeout. A zero duration
// restores DEFAULT_READ_TIMEOUT.
conn_set_read_deadline :: proc(c: ^Conn, d: time.Duration) {
	c.read_deadline = d
	conn_apply_socket_timeouts(c)
}

// conn_set_write_deadline sets the maximum wall-clock duration a single
// request write may take before failing with .Timeout. A zero duration
// restores DEFAULT_WRITE_TIMEOUT.
conn_set_write_deadline :: proc(c: ^Conn, d: time.Duration) {
	c.write_deadline = d
	conn_apply_socket_timeouts(c)
}

// conn_round_trip writes a request to the broker and reads back the matching
// response payload. The body argument must already contain the API-specific
// request body (everything after the request header); conn_round_trip
// prepends the standard request header and the wire-level length prefix.
//
// The returned slice is allocated using c.allocator and owned by the
// caller; it does not include the four leading bytes of size or the
// correlation id, both of which are validated and stripped before the
// caller sees the payload. A zero-length payload returns an empty (non-nil)
// slice rather than nil so callers can rely on response != nil after a
// .None error.
//
// On any non-.None error the underlying socket is closed: any of timeout,
// short read, or correlation mismatch leaves the stream in an indeterminate
// state from which a single Conn cannot recover, so we fail closed rather
// than poisoning subsequent requests.
conn_round_trip :: proc(
	c: ^Conn,
	key: proto.Api_Key,
	version: i16,
	body: []u8,
) -> (
	response: []u8,
	err: Net_Error,
) {
	sync.lock(&c.mu)
	defer sync.unlock(&c.mu)

	if c.closed {
		err = .Closed
		return
	}

	id := c.correlation_id
	c.correlation_id += 1

	if err = conn_write_request(c, key, version, id, body); err != .None {
		conn_close_socket(c)
		return
	}
	response, err = conn_read_response(c, id)
	if err != .None {
		conn_close_socket(c)
	}
	return
}

// conn_write_request frames body as a Kafka request and sends it on c.
// The Kafka request header is:
//
//	int16  api_key
//	int16  api_version
//	int32  correlation_id
//	string client_id
//
// preceded by an int32 length covering the header plus body. wlock must be
// held by the caller.
@(private)
conn_write_request :: proc(
	c: ^Conn,
	key: proto.Api_Key,
	version: i16,
	correlation_id: i32,
	body: []u8,
) -> Net_Error {
	w := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&w)

	proto.write_i32(&w, 0) // length placeholder
	proto.write_i16(&w, i16(key))
	proto.write_i16(&w, version)
	proto.write_i32(&w, correlation_id)
	if perr := proto.write_string(&w, c.client_id); perr != .None {
		return .Send_Failed
	}
	append(&w.buf, ..body)

	total := proto.wire_writer_len(&w)
	proto.write_i32_at(&w, 0, i32(total - 4))

	return conn_send_all(c, proto.wire_writer_bytes(&w))
}

// conn_send_all writes buf to the socket, looping until every byte is sent
// or the socket reports an error. core:net.send_tcp may return short on a
// partial write; the kafka wire format does not tolerate truncation. EINTR
// is retried transparently; EAGAIN on a blocking socket indicates that
// SO_SNDTIMEO expired and is surfaced as .Timeout.
@(private)
conn_send_all :: proc(c: ^Conn, buf: []u8) -> Net_Error {
	sent := 0
	for sent < len(buf) {
		n, serr := net.send_tcp(c.socket, buf[sent:])
		#partial switch serr {
		case .None:        // fall through
		case .Interrupted: continue
		case:
			return conn_classify_send_error(serr)
		}
		if n == 0 {
			return .Closed
		}
		sent += n
	}
	return .None
}

// conn_read_response reads a single Kafka response from the socket and
// returns its payload. The response wire format is:
//
//	int32 size           -- size of the remainder
//	int32 correlation_id -- echoed from the request
//	bytes payload        -- API-specific body
//
// c.mu must be held by the caller. The returned slice is owned by the
// caller and allocated using c.allocator; an empty payload returns a
// zero-length non-nil slice.
@(private)
conn_read_response :: proc(c: ^Conn, expected_correlation: i32) -> (payload: []u8, err: Net_Error) {
	hdr: [8]u8
	if err = conn_recv_all(c, hdr[:]); err != .None {
		return
	}

	r := proto.wire_reader_make(hdr[:])
	size, _ := proto.read_i32(&r)
	correlation, _ := proto.read_i32(&r)

	if size < 4 {
		err = .Invalid_Response
		return
	}
	if correlation != expected_correlation {
		err = .Correlation_Mismatch
		return
	}

	body_len := int(size) - 4
	payload = make([]u8, body_len, c.allocator)
	if body_len == 0 {
		return
	}
	if err = conn_recv_all(c, payload); err != .None {
		delete(payload, c.allocator)
		payload = nil
		return
	}
	return
}

// conn_recv_all reads exactly len(buf) bytes from the socket, looping as
// needed across short reads. EINTR is retried transparently; EAGAIN on a
// blocking socket indicates that SO_RCVTIMEO expired and is surfaced as
// .Timeout.
@(private)
conn_recv_all :: proc(c: ^Conn, buf: []u8) -> Net_Error {
	got := 0
	for got < len(buf) {
		n, rerr := net.recv_tcp(c.socket, buf[got:])
		#partial switch rerr {
		case .None:        // fall through
		case .Interrupted: continue
		case:
			return conn_classify_recv_error(rerr)
		}
		if n == 0 {
			return .Closed
		}
		got += n
	}
	return .None
}

@(private)
conn_apply_socket_timeouts :: proc(c: ^Conn) {
	rd := c.read_deadline
	if rd == 0 {
		rd = DEFAULT_READ_TIMEOUT
	}
	wd := c.write_deadline
	if wd == 0 {
		wd = DEFAULT_WRITE_TIMEOUT
	}
	_ = net.set_option(c.socket, .Receive_Timeout, rd)
	_ = net.set_option(c.socket, .Send_Timeout, wd)
}

@(private)
conn_classify_send_error :: proc(e: net.TCP_Send_Error) -> Net_Error {
	#partial switch e {
	case .Timeout, .Would_Block: return .Timeout
	case .Connection_Closed:     return .Closed
	case .Not_Connected:         return .Closed
	}
	return .Send_Failed
}

@(private)
conn_classify_recv_error :: proc(e: net.TCP_Recv_Error) -> Net_Error {
	#partial switch e {
	case .Timeout, .Would_Block: return .Timeout
	case .Connection_Closed:     return .Closed
	case .Not_Connected:         return .Closed
	}
	return .Recv_Failed
}
