package kafka

import "core:bytes"
import "core:net"
import "core:testing"
import "core:thread"
import "core:time"

import proto "../protocol"

// Server_Mode controls how loopback_listener_proc responds to the client.
@(private="file")
Server_Mode :: enum {
	Echo,                  // echo the request's correlation id back with response_body
	Hang,                  // accept then sleep without responding
	Drop_After_Header,     // send only the 8-byte header, then close
	Wrong_Correlation_Id,  // respond with correlation_id + 1
}

// Loopback_Listener wraps a TCP listener bound to a random loopback port.
// The server side handles exactly one client connection on a single thread
// per listener instance. All fields are produced before the thread starts
// (endpoint) or read only after thread.join (received, correlation_id).
@(private="file")
Loopback_Listener :: struct {
	listener: net.TCP_Socket,
	endpoint: net.Endpoint,
	thread:   ^thread.Thread,

	mode:          Server_Mode,
	response_body: []u8,

	received:       [dynamic]u8,
	correlation_id: i32,
}

@(private="file")
loopback_listener_make :: proc(response_body: []u8, mode := Server_Mode.Echo) -> ^Loopback_Listener {
	l := new(Loopback_Listener)
	l.response_body = response_body
	l.mode = mode

	socket, err := net.listen_tcp(net.Endpoint{address = net.IP4_Loopback, port = 0})
	if err != nil {
		free(l)
		return nil
	}
	l.listener = socket

	ep, eperr := net.bound_endpoint(socket)
	if eperr != nil {
		net.close(socket)
		free(l)
		return nil
	}
	l.endpoint = ep
	return l
}

@(private="file")
loopback_listener_destroy :: proc(l: ^Loopback_Listener) {
	if l == nil {
		return
	}
	if l.thread != nil {
		thread.join(l.thread)
		thread.destroy(l.thread)
	}
	net.close(l.listener)
	delete(l.received)
	free(l)
}

@(private="file")
loopback_listener_serve :: proc(l: ^Loopback_Listener) {
	l.thread = thread.create_and_start_with_poly_data(l, loopback_listener_proc)
}

@(private="file")
loopback_listener_proc :: proc(l: ^Loopback_Listener) {
	client, _, aerr := net.accept_tcp(l.listener)
	if aerr != nil {
		return
	}
	defer net.close(client)

	hdr: [4]u8
	got := 0
	for got < 4 {
		n, rerr := net.recv_tcp(client, hdr[got:])
		if rerr != .None || n == 0 {
			return
		}
		got += n
	}
	size := int(hdr[0]) << 24 | int(hdr[1]) << 16 | int(hdr[2]) << 8 | int(hdr[3])
	if size <= 0 {
		return
	}

	body := make([]u8, size)
	defer delete(body)
	got = 0
	for got < size {
		n, rerr := net.recv_tcp(client, body[got:])
		if rerr != .None || n == 0 {
			return
		}
		got += n
	}

	append(&l.received, ..hdr[:])
	append(&l.received, ..body)

	// The Kafka request header begins with api_key (i16), api_version (i16),
	// correlation_id (i32). The correlation id therefore lives at offset 4
	// within the body following the length prefix.
	l.correlation_id =
		i32(body[4]) << 24 |
		i32(body[5]) << 16 |
		i32(body[6]) << 8  |
		i32(body[7])

	switch l.mode {
	case .Hang:
		time.sleep(500 * time.Millisecond)
		return
	case .Drop_After_Header:
		// Send only the size + correlation prefix, then close.
		hdr_only: [8]u8
		hdr_only[0] = 0; hdr_only[1] = 0; hdr_only[2] = 0; hdr_only[3] = 16 // claim a 12-byte payload
		copy(hdr_only[4:8], body[4:8])
		_, _ = net.send_tcp(client, hdr_only[:])
		return
	case .Wrong_Correlation_Id, .Echo:
		correlation := l.correlation_id
		if l.mode == .Wrong_Correlation_Id {
			correlation += 1
		}
		resp_size := i32(4 + len(l.response_body))
		resp := make([]u8, 4 + 4 + len(l.response_body))
		defer delete(resp)
		resp[0] = u8(resp_size >> 24)
		resp[1] = u8(resp_size >> 16)
		resp[2] = u8(resp_size >> 8)
		resp[3] = u8(resp_size)
		resp[4] = u8(u32(correlation) >> 24)
		resp[5] = u8(u32(correlation) >> 16)
		resp[6] = u8(u32(correlation) >> 8)
		resp[7] = u8(u32(correlation))
		copy(resp[8:], l.response_body)

		sent := 0
		for sent < len(resp) {
			n, serr := net.send_tcp(client, resp[sent:])
			if serr != .None || n == 0 {
				return
			}
			sent += n
		}
	}
}

@(test)
test_conn_round_trip :: proc(t: ^testing.T) {
	payload := []u8{0xCA, 0xFE, 0xBA, 0xBE, 0xDE, 0xAD}
	l := loopback_listener_make(payload)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)
	defer conn_close(c)

	body := []u8{1, 2, 3}
	response, rerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, body)
	defer delete(response)
	testing.expectf(t, rerr == .None, "round_trip returned %v", rerr)
	testing.expect(t, bytes.equal(response, payload), "response payload mismatch")
}

@(test)
test_conn_round_trip_advances_correlation_id :: proc(t: ^testing.T) {
	payload := []u8{0x00}
	l := loopback_listener_make(payload)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)
	defer conn_close(c)

	response, rerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	defer delete(response)
	testing.expectf(t, rerr == .None, "round_trip returned %v", rerr)
	testing.expectf(t, c.correlation_id == 1, "correlation_id: got %d, want 1", c.correlation_id)
}

@(test)
test_conn_request_framing :: proc(t: ^testing.T) {
	payload := []u8{}
	l := loopback_listener_make(payload)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)

	body := []u8{0x11, 0x22}
	resp, _ := conn_round_trip(c, proto.Api_Key.Metadata, 5, body)
	delete(resp)
	conn_close(c)

	// Close the listener before reading captured state so the server thread
	// has joined and writes to l.received are happens-before our reads.
	listener := l.listener
	thread.join(l.thread)
	thread.destroy(l.thread)
	l.thread = nil
	_ = listener

	testing.expectf(t, len(l.received) > 0, "server received no bytes")
	if len(l.received) < 8 do return
	got_size := i32(l.received[0]) << 24 | i32(l.received[1]) << 16 | i32(l.received[2]) << 8 | i32(l.received[3])
	testing.expectf(t, int(got_size) == len(l.received) - 4, "length prefix mismatch: header says %d, total %d", got_size, len(l.received))

	api_key_wire := i16(l.received[4]) << 8 | i16(l.received[5])
	api_version_wire := i16(l.received[6]) << 8 | i16(l.received[7])
	testing.expectf(t, api_key_wire == i16(proto.Api_Key.Metadata), "api_key: got %d", api_key_wire)
	testing.expectf(t, api_version_wire == 5, "api_version: got %d", api_version_wire)
	testing.expectf(t, l.correlation_id == 0, "captured correlation_id: got %d, want 0", l.correlation_id)
}

@(test)
test_conn_round_trip_timeout_closes_socket :: proc(t: ^testing.T) {
	l := loopback_listener_make(nil, .Hang)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)
	defer conn_close(c)

	conn_set_read_deadline(c, 50 * time.Millisecond)

	resp, rerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	delete(resp)
	testing.expectf(t, rerr == .Timeout, "expected .Timeout, got %v", rerr)
	testing.expect(t, c.closed, "Conn should be closed after timeout")

	// A second call must short-circuit without touching the socket.
	resp2, rerr2 := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	delete(resp2)
	testing.expectf(t, rerr2 == .Closed, "expected .Closed on second call, got %v", rerr2)
}

@(test)
test_conn_round_trip_correlation_mismatch_closes :: proc(t: ^testing.T) {
	l := loopback_listener_make([]u8{0x00}, .Wrong_Correlation_Id)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)
	defer conn_close(c)

	resp, rerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	delete(resp)
	testing.expectf(t, rerr == .Correlation_Mismatch, "expected .Correlation_Mismatch, got %v", rerr)
	testing.expect(t, c.closed, "Conn should be closed after correlation mismatch")
}

@(test)
test_conn_round_trip_short_payload_closes :: proc(t: ^testing.T) {
	l := loopback_listener_make(nil, .Drop_After_Header)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)

	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial failed: %v", derr)
	defer conn_close(c)

	conn_set_read_deadline(c, 200 * time.Millisecond)

	resp, rerr := conn_round_trip(c, proto.Api_Key.Api_Versions, 0, nil)
	delete(resp)
	// The server promises 12 bytes after the header but closes the socket.
	// We expect either .Closed (graceful) or .Timeout (kernel buffered no
	// FIN inside the deadline); both indicate a poisoned stream.
	testing.expectf(t, rerr == .Closed || rerr == .Timeout, "expected .Closed/.Timeout, got %v", rerr)
	testing.expect(t, c.closed, "Conn should be closed after short payload")
}
