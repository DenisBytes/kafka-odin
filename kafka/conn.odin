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

// Conn_IO is the I/O vtable Conn calls into for send / recv / close /
// set-timeout. The default vtable funnels straight through to
// core:net.send_tcp / recv_tcp; the kafka/tls package provides an
// alternative vtable that wraps SSL_read / SSL_write so a Conn can run
// over a TLS-encrypted socket transparently.
//
// user_data is passed back into each procedure so concrete I/O
// implementations can stash whatever state they need (a TCP socket,
// an SSL handle, a Tls_Stream pointer, etc.). All four procs must be
// non-nil; conn_make populates them with the plain-TCP defaults.
Conn_IO :: struct {
	user_data:   rawptr,
	send:        proc(user_data: rawptr, buf: []u8) -> (n: int, err: Net_Error),
	recv:        proc(user_data: rawptr, buf: []u8) -> (n: int, err: Net_Error),
	close:       proc(user_data: rawptr),
	set_timeout: proc(user_data: rawptr, read_d, write_d: time.Duration),
}

// Conn represents a single connection to a Kafka broker.
//
// Conn implements the wire-level request/response framing used by every
// Kafka API: each request is prefixed with its length and tagged with a
// correlation id that the broker echoes back on the response, allowing the
// reader to match a response to the request that produced it.
//
// The underlying I/O channel is abstracted behind the Conn_IO vtable: by
// default it wraps a raw TCP socket via core:net, but the kafka/tls
// package can swap in an SSL-aware vtable so the same framing code drives
// a TLS-encrypted stream.
//
// Conn is safe to use from multiple goroutines but does not multiplex
// in-flight requests: a single mutex (mu) is held across each full
// round-trip, so concurrent callers are serialized. A future revision can
// split the lock and add upstream's mismatch-retry path once we need to
// pipeline requests on one connection.
Conn :: struct {
	// socket holds the raw TCP_Socket when the default Conn_IO is in
	// use. TLS-backed Conns leave socket = 0 and stash the SSL handle
	// inside io.user_data instead.
	socket: net.TCP_Socket,
	io:     Conn_IO,

	mu:             sync.Mutex,
	correlation_id: i32,

	client_id: string,

	// Deadlines applied via io.set_timeout when populated. Zero means
	// "use DEFAULT_*_TIMEOUT".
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
	c.io = Conn_IO {
		user_data   = rawptr(&c.socket),
		send        = conn_plain_io_send,
		recv        = conn_plain_io_recv,
		close       = conn_plain_io_close,
		set_timeout = conn_plain_io_set_timeout,
	}
	c.client_id = client_id
	c.read_deadline = DEFAULT_READ_TIMEOUT
	c.write_deadline = DEFAULT_WRITE_TIMEOUT
	c.allocator = allocator
	conn_apply_socket_timeouts(c)
	return c
}

// conn_make_with_io wraps an arbitrary Conn_IO in a Conn. Callers that
// own a TLS-encrypted stream (or any other custom transport) populate
// the vtable themselves and pass it here; the framing layer routes
// every request through io.send / io.recv exactly the same way it
// drives a plain TCP socket.
conn_make_with_io :: proc(
	io: Conn_IO,
	client_id := DEFAULT_CLIENT_ID,
	allocator := context.allocator,
) -> ^Conn {
	c := new(Conn, allocator)
	c.io = io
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

// conn_close_socket shuts the I/O channel down without freeing the
// surrounding Conn. Internal callers use it on an unrecoverable
// wire-protocol error so the public conn_round_trip path can leave the
// Conn pointer usable for the caller's final conn_close.
@(private)
conn_close_socket :: proc(c: ^Conn) {
	if c.closed {
		return
	}
	c.closed = true
	if c.io.close != nil {
		c.io.close(c.io.user_data)
	}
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
	// Flexible-encoded APIs use response header v1, which inserts a
	// tagged-fields trailer between the correlation id and the body.
	// ApiVersions is the special case: per the Kafka spec, even on
	// flexible request versions the response header stays v0 (no
	// trailer) so a client that picked an unsupported request version
	// can still read the header to learn the error.
	header_has_tagged_fields := proto.api_is_flexible(key, version) && key != .Api_Versions
	response, err = conn_read_response(c, id, header_has_tagged_fields)
	if err != .None {
		conn_close_socket(c)
	}
	return
}

// conn_write_request frames body as a Kafka request and sends it on c.
// The Kafka request header is either v1 (pre-KIP-482 APIs):
//
//	int16  api_key
//	int16  api_version
//	int32  correlation_id
//	string client_id          (regular i16-length nullable string)
//
// or v2 (flexible APIs):
//
//	int16  api_key
//	int16  api_version
//	int32  correlation_id
//	string client_id          (still i16-length, NOT compact, per spec)
//	tagged_fields trailer
//
// preceded by an int32 length covering the header plus body. The choice
// between v1 and v2 is per-API and looked up via proto.api_is_flexible
// so a future API does not need to update conn_write_request directly.
// c.mu must be held by the caller.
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
	if proto.api_is_flexible(key, version) {
		proto.write_empty_tagged_fields(&w)
	}
	append(&w.buf, ..body)

	total := proto.wire_writer_len(&w)
	proto.write_i32_at(&w, 0, i32(total - 4))

	return conn_send_all(c, proto.wire_writer_bytes(&w))
}

// conn_send_all writes buf through c.io.send, looping until every byte
// is sent or the io returns an error. The kafka wire format does not
// tolerate truncation, so short writes loop transparently.
@(private)
conn_send_all :: proc(c: ^Conn, buf: []u8) -> Net_Error {
	sent := 0
	for sent < len(buf) {
		n, err := c.io.send(c.io.user_data, buf[sent:])
		if err != .None {
			return err
		}
		if n == 0 {
			return .Closed
		}
		sent += n
	}
	return .None
}

// conn_read_response reads a single Kafka response from the socket and
// returns its body. The response wire format is one of:
//
// Header v0 (pre-KIP-482):
//	int32 size           -- size of the remainder
//	int32 correlation_id -- echoed from the request
//	bytes body           -- API-specific
//
// Header v1 (flexible APIs except ApiVersions):
//	int32 size
//	int32 correlation_id
//	tagged_fields trailer (silently discarded)
//	bytes body
//
// header_has_tagged_fields tells the reader whether to consume the
// trailer between correlation_id and body. c.mu must be held by the
// caller; the returned slice is owned by the caller and allocated
// using c.allocator. An empty body returns a zero-length non-nil slice.
@(private)
conn_read_response :: proc(c: ^Conn, expected_correlation: i32, header_has_tagged_fields: bool) -> (payload: []u8, err: Net_Error) {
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

	remainder := make([]u8, int(size) - 4, c.allocator)
	if len(remainder) == 0 {
		payload = remainder
		return
	}
	if err = conn_recv_all(c, remainder); err != .None {
		delete(remainder, c.allocator)
		return
	}

	if !header_has_tagged_fields {
		payload = remainder
		return
	}

	// Header v1: a tagged-fields trailer sits between the correlation
	// id and the body. Decode it from the start of remainder, then
	// hand the caller a slice into the bytes that follow.
	tail_reader := proto.wire_reader_make(remainder)
	if terr := proto.read_tagged_fields(&tail_reader); terr != .None {
		delete(remainder, c.allocator)
		err = .Invalid_Response
		return
	}
	consumed := tail_reader.offset
	body_len := len(remainder) - consumed
	payload = make([]u8, body_len, c.allocator)
	copy(payload, remainder[consumed:])
	delete(remainder, c.allocator)
	return
}

// conn_recv_all reads exactly len(buf) bytes from c.io.recv, looping as
// needed across short reads. The kafka wire format requires every
// requested byte before the caller can decode further.
@(private)
conn_recv_all :: proc(c: ^Conn, buf: []u8) -> Net_Error {
	got := 0
	for got < len(buf) {
		n, err := c.io.recv(c.io.user_data, buf[got:])
		if err != .None {
			return err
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
	if c.io.set_timeout == nil {
		return
	}
	rd := c.read_deadline
	if rd == 0 {
		rd = DEFAULT_READ_TIMEOUT
	}
	wd := c.write_deadline
	if wd == 0 {
		wd = DEFAULT_WRITE_TIMEOUT
	}
	c.io.set_timeout(c.io.user_data, rd, wd)
}

// conn_plain_io_* are the default Conn_IO procs that drive a raw
// TCP socket through core:net. They look up the socket from
// user_data (a ^net.TCP_Socket) so the same Conn struct can host
// either this implementation or a TLS-backed one without conditional
// branches in the framing layer.
@(private)
conn_plain_io_send :: proc(user_data: rawptr, buf: []u8) -> (int, Net_Error) {
	socket := (^net.TCP_Socket)(user_data)^
	for {
		n, serr := net.send_tcp(socket, buf)
		#partial switch serr {
		case .None:        return n, .None
		case .Interrupted: continue
		case:              return n, conn_classify_send_error(serr)
		}
	}
}

@(private)
conn_plain_io_recv :: proc(user_data: rawptr, buf: []u8) -> (int, Net_Error) {
	socket := (^net.TCP_Socket)(user_data)^
	for {
		n, rerr := net.recv_tcp(socket, buf)
		#partial switch rerr {
		case .None:        return n, .None
		case .Interrupted: continue
		case:              return n, conn_classify_recv_error(rerr)
		}
	}
}

@(private)
conn_plain_io_close :: proc(user_data: rawptr) {
	socket := (^net.TCP_Socket)(user_data)^
	net.close(socket)
}

@(private)
conn_plain_io_set_timeout :: proc(user_data: rawptr, read_d, write_d: time.Duration) {
	socket := (^net.TCP_Socket)(user_data)^
	_ = net.set_option(socket, .Receive_Timeout, read_d)
	_ = net.set_option(socket, .Send_Timeout, write_d)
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
