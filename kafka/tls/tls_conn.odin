package tls

import "core:mem"
import "core:net"
import "core:time"

import kafka "../."

// tls_dial_conn opens a TLS-encrypted Kafka connection at addr,
// performing the SSL handshake first and then returning a fully-wired
// kafka.Conn whose I/O vtable funnels through SSL_read / SSL_write.
// Release the returned Conn with kafka.conn_close as usual; the SSL
// state and TCP socket are torn down through the io.close hook.
//
// Programs link with -lssl at build time by importing this package.
tls_dial_conn :: proc(
	addr: string,
	cfg := Tls_Config{},
	client_id := kafka.DEFAULT_CLIENT_ID,
	allocator := context.allocator,
) -> (
	c: ^kafka.Conn,
	err: kafka.Net_Error,
) {
	stream, terr := tls_dial(addr, cfg)
	if terr != .None {
		err = .Dial_Failed
		return
	}
	holder := new(Tls_Stream, allocator)
	holder^ = stream

	io := kafka.Conn_IO {
		user_data   = rawptr(holder),
		send        = tls_io_send,
		recv        = tls_io_recv,
		close       = tls_io_close,
		set_timeout = tls_io_set_timeout,
	}
	c = kafka.conn_make_with_io(io, client_id, allocator)
	return
}

@(private)
tls_io_send :: proc(user_data: rawptr, buf: []u8) -> (int, kafka.Net_Error) {
	s := (^Tls_Stream)(user_data)
	n, e := tls_stream_write(s, buf)
	if e != .None {
		return n, .Send_Failed
	}
	return n, .None
}

@(private)
tls_io_recv :: proc(user_data: rawptr, buf: []u8) -> (int, kafka.Net_Error) {
	s := (^Tls_Stream)(user_data)
	n, e := tls_stream_read(s, buf)
	if e != .None {
		return n, .Recv_Failed
	}
	return n, .None
}

@(private)
tls_io_close :: proc(user_data: rawptr) {
	s := (^Tls_Stream)(user_data)
	tls_stream_destroy(s)
}

@(private)
tls_io_set_timeout :: proc(user_data: rawptr, read_d, write_d: time.Duration) {
	// The TLS stream's underlying socket honors SO_RCVTIMEO /
	// SO_SNDTIMEO just like a plain TCP socket; OpenSSL passes the
	// blocking semantics through to read()/write() at the kernel
	// boundary.
	s := (^Tls_Stream)(user_data)
	_ = net.set_option(s.socket, .Receive_Timeout, read_d)
	_ = net.set_option(s.socket, .Send_Timeout, write_d)
}

@(private)
_ :: mem.Allocator{}
