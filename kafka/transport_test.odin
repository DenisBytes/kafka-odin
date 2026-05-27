package kafka

import "core:net"
import "core:testing"

import proto "../protocol"

@(test)
test_transport_dials_on_demand :: proc(t: ^testing.T) {
	l := loopback_listener_make([]u8{0x00})
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	addr := net.endpoint_to_string(l.endpoint, context.temp_allocator)

	tr := transport_make()
	defer transport_destroy(tr)

	c1, err := transport_conn(tr, addr)
	testing.expectf(t, err == .None, "transport_conn: %v", err)
	testing.expect(t, c1 != nil, "transport_conn returned nil")

	// A second call must return the same Conn.
	c2, err2 := transport_conn(tr, addr)
	testing.expectf(t, err2 == .None, "second transport_conn: %v", err2)
	testing.expect(t, c1 == c2, "transport_conn returned a different Conn the second time")

	// A round-trip through the cached conn must still work.
	resp, rerr := conn_round_trip(c1, proto.Api_Key.Api_Versions, 0, nil)
	defer delete(resp)
	testing.expectf(t, rerr == .None, "round_trip: %v", rerr)
}

@(test)
test_transport_dial_failure_propagates :: proc(t: ^testing.T) {
	tr := transport_make()
	defer transport_destroy(tr)

	// 127.0.0.1:1 is a reserved port that nothing should be listening
	// on; expect a Dial_Failed.
	_, err := transport_conn(tr, "127.0.0.1:1")
	testing.expectf(t, err == .Dial_Failed, "expected .Dial_Failed, got %v", err)
}

@(test)
test_transport_evict_dials_fresh_socket :: proc(t: ^testing.T) {
	l := loopback_listener_make([]u8{0x00})
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	addr := net.endpoint_to_string(l.endpoint, context.temp_allocator)

	tr := transport_make()
	defer transport_destroy(tr)

	c1, err := transport_conn(tr, addr)
	testing.expectf(t, err == .None, "transport_conn: %v", err)

	transport_evict(tr, addr)

	// After evict the cached Conn is gone; a new transport_conn call to
	// the same address would need a fresh listener since the previous
	// one only accepts one connection. We verify by checking that the
	// pooled entry was removed.
	testing.expect(t, len(tr.conns) == 0, "evict did not drop the cached conn")

	// c1 has been closed via evict.
	testing.expect(t, c1.closed, "evicted Conn should be closed")
}
