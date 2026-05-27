package kafka

import "core:net"
import "core:strings"
import "core:time"

// Dialer captures the parameters used to open new Conn instances. It mirrors
// the Dialer type in upstream's dialer.go: callers configure a Dialer once
// and then call dialer_dial to open as many connections as they need.
//
// Phase 1 supports PLAINTEXT only. TLS and SASL are introduced in later
// phases via new fields and an authenticated dial path.
Dialer :: struct {
	// Client_ID is sent in every request header. Defaults to
	// DEFAULT_CLIENT_ID when empty.
	client_id: string,

	// Read_Timeout and write_timeout are applied to each Conn returned by
	// dialer_dial. Zero values fall through to DEFAULT_READ_TIMEOUT and
	// DEFAULT_WRITE_TIMEOUT.
	read_timeout:  time.Duration,
	write_timeout: time.Duration,
}

// DEFAULT_DIALER is a Dialer configured with reasonable defaults: the
// library default client id and the default per-Conn read/write timeouts.
// Most callers will not need to override it.
DEFAULT_DIALER :: Dialer {
	client_id     = DEFAULT_CLIENT_ID,
	read_timeout  = DEFAULT_READ_TIMEOUT,
	write_timeout = DEFAULT_WRITE_TIMEOUT,
}

// dialer_dial opens a new PLAINTEXT connection to addr. Addr accepts the
// usual host:port form ("kafka.local:9092") or a bare IPv4/IPv6 host (in
// which case the default Kafka port 9092 is assumed).
//
// On success the returned Conn owns the underlying socket; release it with
// conn_close. On failure no socket is left open.
dialer_dial :: proc(
	d: ^Dialer,
	addr: string,
	allocator := context.allocator,
) -> (
	c: ^Conn,
	err: Net_Error,
) {
	address := addr
	if !strings.contains(addr, ":") {
		address = strings.concatenate({addr, ":9092"}, context.temp_allocator)
	}

	socket, derr := net.dial_tcp_from_hostname_and_port_string(address)
	if derr != nil {
		err = .Dial_Failed
		return
	}

	c = conn_make(socket, dialer_client_id(d), allocator)
	if d.read_timeout > 0 {
		c.read_deadline = d.read_timeout
	}
	if d.write_timeout > 0 {
		c.write_deadline = d.write_timeout
	}
	conn_apply_socket_timeouts(c)
	return
}

// dial is the package-level shorthand for dialer_dial with the default
// Dialer settings. It is a direct port of kafka-go's package-level Dial.
dial :: proc(addr: string, allocator := context.allocator) -> (^Conn, Net_Error) {
	d := DEFAULT_DIALER
	return dialer_dial(&d, addr, allocator)
}

@(private)
dialer_client_id :: proc(d: ^Dialer) -> string {
	if d.client_id != "" {
		return d.client_id
	}
	return DEFAULT_CLIENT_ID
}
