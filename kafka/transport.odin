package kafka

import "core:mem"
import "core:sync"

// Transport is a thread-safe pool of Conns keyed by broker address. It
// dials new connections on demand and reuses existing ones, freeing the
// caller from tracking per-broker Conn lifecycles.
//
// The Phase 2 Transport is intentionally minimal: no DNS rebalancing, no
// idle eviction, no per-connection deadlines beyond Dialer defaults, and
// no transparent reconnect on a closed Conn (a caller that sees .Closed
// must call transport_evict and re-dial). These features land in
// follow-up commits as their need is demonstrated by Writer/Reader use.
Transport :: struct {
	mu:    sync.Mutex,
	conns: map[string]^Conn,

	dialer:    Dialer,
	allocator: mem.Allocator,
}

// transport_make constructs an empty Transport that will use dialer for
// every Conn it opens. Pass DEFAULT_DIALER to accept the library defaults.
transport_make :: proc(dialer := DEFAULT_DIALER, allocator := context.allocator) -> ^Transport {
	t := new(Transport, allocator)
	t.dialer = dialer
	t.allocator = allocator
	t.conns = make(map[string]^Conn, 0, allocator)
	return t
}

// transport_destroy closes every Conn the Transport owns and releases
// the Transport itself. Callers must not hold any ^Conn returned from
// transport_conn after this call.
transport_destroy :: proc(t: ^Transport) {
	if t == nil {
		return
	}
	for k, conn in t.conns {
		conn_close(conn)
		delete(k, t.allocator)
	}
	delete(t.conns)
	free(t, t.allocator)
}

// transport_conn returns a Conn for addr, dialing one if no entry is
// pooled or the pooled Conn has been closed. The returned ^Conn is
// owned by the Transport and remains valid until the next call to
// transport_evict for the same address or transport_destroy.
transport_conn :: proc(t: ^Transport, addr: string) -> (^Conn, Net_Error) {
	sync.lock(&t.mu)
	defer sync.unlock(&t.mu)

	for k, existing in t.conns {
		if k != addr {
			continue
		}
		if !existing.closed {
			return existing, .None
		}
		conn_close(existing)
		delete_key(&t.conns, k)
		delete(k, t.allocator)
		break
	}

	conn, err := dialer_dial(&t.dialer, addr, t.allocator)
	if err != .None {
		return nil, err
	}
	stable_addr := transport_intern_address(t, addr)
	t.conns[stable_addr] = conn
	return conn, .None
}

// transport_evict drops the cached connection for addr after closing it.
// Callers should evict on any error that signals an unrecoverable wire
// state (.Closed, .Correlation_Mismatch, .Invalid_Response) so the next
// transport_conn call dials a fresh socket.
transport_evict :: proc(t: ^Transport, addr: string) {
	sync.lock(&t.mu)
	defer sync.unlock(&t.mu)

	for k, conn in t.conns {
		if k == addr {
			conn_close(conn)
			delete_key(&t.conns, k)
			delete(k, t.allocator)
			return
		}
	}
}

@(private)
transport_intern_address :: proc(t: ^Transport, addr: string) -> string {
	// Copy the address bytes into the Transport's allocator so the map
	// key is stable across the caller's lifetime.
	buf := make([]u8, len(addr), t.allocator)
	copy(buf, transmute([]u8)addr)
	return string(buf)
}
