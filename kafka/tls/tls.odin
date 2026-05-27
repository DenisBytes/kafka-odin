// Package tls provides OpenSSL FFI declarations, a Tls_Stream wrapper
// around an SSL-encrypted TCP socket, and tls_dial_conn — a constructor
// that returns a fully-wired ^kafka.Conn whose I/O vtable funnels
// every send / recv through SSL_read / SSL_write.
//
// Programs that need TLS link with -lssl at build time. The main
// kafka package does not import this one, so the OpenSSL dependency
// stays opt-in: a program that never uses TLS does not pay the link
// cost.
//
// Typical use:
//
//	conn, err := tls.tls_dial_conn("broker:9093")
//	defer kafka.conn_close(conn)
//	// every kafka.conn_round_trip / Writer / Reader call now travels
//	// through SSL_read / SSL_write transparently.
package tls

import "core:net"
import "core:strings"

when ODIN_OS == .Linux || ODIN_OS == .Darwin {
	foreign import openssl_lib "system:ssl"
}

// SSL_METHOD, SSL_CTX, SSL are OpenSSL's opaque types. Treat them as
// raw pointers; the FFI never inspects their internals.
SSL_METHOD :: rawptr
SSL_CTX    :: rawptr
SSL_HANDLE :: rawptr

// SSL_VERIFY_NONE / SSL_VERIFY_PEER mirror the constants in
// openssl/ssl.h and select whether the client verifies the server's
// certificate chain during the handshake.
SSL_VERIFY_NONE :: i32(0)
SSL_VERIFY_PEER :: i32(1)

@(default_calling_convention="c")
foreign openssl_lib {
	TLS_client_method   :: proc() -> SSL_METHOD ---
	SSL_CTX_new         :: proc(method: SSL_METHOD) -> SSL_CTX ---
	SSL_CTX_free        :: proc(ctx: SSL_CTX) ---
	SSL_CTX_set_verify  :: proc(ctx: SSL_CTX, mode: i32, callback: rawptr) ---
	SSL_CTX_load_verify_locations :: proc(ctx: SSL_CTX, ca_file: cstring, ca_dir: cstring) -> i32 ---
	SSL_CTX_set_default_verify_paths :: proc(ctx: SSL_CTX) -> i32 ---

	SSL_new            :: proc(ctx: SSL_CTX) -> SSL_HANDLE ---
	SSL_free           :: proc(ssl: SSL_HANDLE) ---
	SSL_set_fd         :: proc(ssl: SSL_HANDLE, fd: i32) -> i32 ---
	SSL_set_tlsext_host_name :: proc(ssl: SSL_HANDLE, name: cstring) -> i32 ---
	SSL_connect        :: proc(ssl: SSL_HANDLE) -> i32 ---
	SSL_shutdown       :: proc(ssl: SSL_HANDLE) -> i32 ---
	SSL_read           :: proc(ssl: SSL_HANDLE, buf: rawptr, n: i32) -> i32 ---
	SSL_write          :: proc(ssl: SSL_HANDLE, buf: rawptr, n: i32) -> i32 ---
	SSL_get_error      :: proc(ssl: SSL_HANDLE, ret: i32) -> i32 ---
}

// Tls_Error enumerates the failure modes a TLS dial can report.
Tls_Error :: enum {
	None,
	Context_Init_Failed,
	Connect_Failed,
	Handshake_Failed,
	Set_Fd_Failed,
}

// Tls_Stream pairs an SSL_CTX, an SSL_HANDLE, and the underlying
// TCP socket. Created by tls_dial; released by tls_stream_destroy.
Tls_Stream :: struct {
	ctx:    SSL_CTX,
	ssl:    SSL_HANDLE,
	socket: net.TCP_Socket,
}

// Tls_Config carries the optional knobs tls_dial honors. Leaving every
// field at its zero value yields a sensible default for a typical
// SASL_SSL Kafka deployment: verify the server's certificate against
// the system trust store, and use the dial address as the SNI name.
Tls_Config :: struct {
	server_name:   string, // SNI; defaults to the dial hostname
	skip_verify:   bool,   // disable certificate verification
	ca_file:       string, // optional PEM bundle path
}

// tls_dial opens a TCP connection to addr ("host:port") and runs the
// TLS handshake. The returned Tls_Stream is ready for SSL_read /
// SSL_write; release it with tls_stream_destroy.
tls_dial :: proc(addr: string, cfg := Tls_Config{}) -> (s: Tls_Stream, err: Tls_Error) {
	method := TLS_client_method()
	ctx := SSL_CTX_new(method)
	if ctx == nil {
		err = .Context_Init_Failed
		return
	}

	if cfg.skip_verify {
		SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, nil)
	} else {
		SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nil)
		if cfg.ca_file != "" {
			cfile := strings.clone_to_cstring(cfg.ca_file, context.temp_allocator)
			SSL_CTX_load_verify_locations(ctx, cfile, nil)
		} else {
			SSL_CTX_set_default_verify_paths(ctx)
		}
	}

	socket, derr := net.dial_tcp_from_hostname_and_port_string(addr)
	if derr != nil {
		SSL_CTX_free(ctx)
		err = .Connect_Failed
		return
	}
	s.socket = socket
	s.ctx    = ctx
	s.ssl    = SSL_new(ctx)
	if s.ssl == nil {
		net.close(socket)
		SSL_CTX_free(ctx)
		err = .Context_Init_Failed
		return
	}

	if SSL_set_fd(s.ssl, i32(socket)) != 1 {
		tls_stream_destroy(&s)
		err = .Set_Fd_Failed
		return
	}

	host := cfg.server_name
	if host == "" {
		if colon := strings.index_byte(addr, ':'); colon > 0 {
			host = addr[:colon]
		} else {
			host = addr
		}
	}
	hostc := strings.clone_to_cstring(host, context.temp_allocator)
	SSL_set_tlsext_host_name(s.ssl, hostc)

	if SSL_connect(s.ssl) != 1 {
		tls_stream_destroy(&s)
		err = .Handshake_Failed
		return
	}
	return
}

// tls_stream_destroy releases every OpenSSL handle the Tls_Stream
// owns and closes the underlying socket. Safe to call on a
// partially-initialized Tls_Stream.
tls_stream_destroy :: proc(s: ^Tls_Stream) {
	if s.ssl != nil {
		SSL_shutdown(s.ssl)
		SSL_free(s.ssl)
		s.ssl = nil
	}
	if s.ctx != nil {
		SSL_CTX_free(s.ctx)
		s.ctx = nil
	}
	if s.socket != 0 {
		net.close(s.socket)
		s.socket = 0
	}
}

// tls_stream_read wraps SSL_read with a slice argument so the rest of
// the kafka package can call it through a function-pointer indirection
// indistinguishable from net.recv_tcp.
tls_stream_read :: proc(s: ^Tls_Stream, buf: []u8) -> (n: int, err: Tls_Error) {
	got := SSL_read(s.ssl, raw_data(buf), i32(len(buf)))
	if got <= 0 {
		err = .Handshake_Failed
		return
	}
	n = int(got)
	return
}

// tls_stream_write wraps SSL_write with a slice argument so the rest
// of the kafka package can call it through a function-pointer
// indirection indistinguishable from net.send_tcp.
tls_stream_write :: proc(s: ^Tls_Stream, buf: []u8) -> (n: int, err: Tls_Error) {
	sent := SSL_write(s.ssl, raw_data(buf), i32(len(buf)))
	if sent <= 0 {
		err = .Handshake_Failed
		return
	}
	n = int(sent)
	return
}
