package kafka

import "core:strings"

import proto "../protocol"
import "../protocol/saslhandshake"
import "../protocol/saslauthenticate"

// Mechanism describes a SASL authentication mechanism. The Kafka SASL
// flow is a single-shot handshake (PLAIN) or a multi-round
// challenge-response (SCRAM-*); the mechanism abstraction lets the
// Conn-side driver step through both shapes uniformly.
//
// name is the wire-level mechanism identifier ("PLAIN",
// "SCRAM-SHA-256", "SCRAM-SHA-512"). start returns the first auth-bytes
// payload to send. next is called with each broker challenge; it
// returns the next payload and a done flag. When done is true the
// driver stops sending SaslAuthenticate frames and considers
// authentication complete.
Mechanism :: struct {
	state: rawptr,
	name:  string,
	start: proc(state: rawptr, allocator := context.allocator) -> (initial: []u8, err: Conn_Error),
	next:  proc(state: rawptr, challenge: []u8, allocator := context.allocator) -> (payload: []u8, done: bool, err: Conn_Error),
}

// Sasl_Plain is the SASL PLAIN mechanism. It transmits the username
// and password in clear text inside a single frame; deploy only over
// TLS-encrypted connections.
Sasl_Plain :: struct {
	username: string,
	password: string,
}

sasl_plain_start :: proc(state: rawptr, allocator := context.allocator) -> (initial: []u8, err: Conn_Error) {
	p := (^Sasl_Plain)(state)
	// PLAIN frame is: authzid \0 authcid \0 password. We omit authzid.
	frame := strings.concatenate({"", "\x00", p.username, "\x00", p.password}, allocator)
	initial = transmute([]u8)frame
	return
}

sasl_plain_next :: proc(_: rawptr, _: []u8, _ := context.allocator) -> (payload: []u8, done: bool, err: Conn_Error) {
	// PLAIN completes after one round-trip; the broker's first response
	// either succeeds or fails. There is no further payload to send.
	done = true
	return
}

// sasl_plain_to_mechanism wraps a Sasl_Plain into the generic Mechanism.
sasl_plain_to_mechanism :: proc(p: ^Sasl_Plain) -> Mechanism {
	return Mechanism{
		state = rawptr(p),
		name  = saslhandshake.MECHANISM_PLAIN,
		start = sasl_plain_start,
		next  = sasl_plain_next,
	}
}

// conn_sasl_authenticate runs the full SASL handshake on c using
// mechanism m. It first calls SaslHandshake to register the mechanism
// with the broker, then loops through SaslAuthenticate exchanges driven
// by m.next until the mechanism reports done.
//
// Phase 1 callers should run conn_sasl_authenticate immediately after
// dial and before any other request; the broker rejects every other
// API call on a SASL-enabled listener until authentication succeeds.
conn_sasl_authenticate :: proc(c: ^Conn, m: ^Mechanism) -> Conn_Error {
	hs_req := saslhandshake.Request{mechanism = m.name}
	hs_body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&hs_body_writer)
	if werr := saslhandshake.encode_request(&hs_body_writer, &hs_req, 1); werr != .None {
		return werr
	}
	hs_resp_bytes, nerr := conn_round_trip(c, proto.Api_Key.Sasl_Handshake, 1, proto.wire_writer_bytes(&hs_body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(hs_resp_bytes, c.allocator)
	hs_r := proto.wire_reader_make(hs_resp_bytes)
	hs_resp, hs_werr := saslhandshake.decode_response(&hs_r, 1, c.allocator)
	if hs_werr != .None {
		return hs_werr
	}
	defer saslhandshake.response_destroy(&hs_resp, c.allocator)
	if hs_resp.error_code != 0 {
		return Error(hs_resp.error_code)
	}

	payload, perr := m.start(m.state, c.allocator)
	if perr != nil {
		return perr
	}
	defer if payload != nil do delete(payload, c.allocator)

	for {
		auth_req := saslauthenticate.Request{auth_bytes = payload}
		ar_writer := proto.wire_writer_make(c.allocator)
		defer proto.wire_writer_destroy(&ar_writer)
		if werr := saslauthenticate.encode_request(&ar_writer, &auth_req, 1); werr != .None {
			return werr
		}
		resp_bytes, rerr := conn_round_trip(c, proto.Api_Key.Sasl_Authenticate, 1, proto.wire_writer_bytes(&ar_writer))
		if rerr != .None {
			return rerr
		}
		defer delete(resp_bytes, c.allocator)
		ar_r := proto.wire_reader_make(resp_bytes)
		auth_resp, awerr := saslauthenticate.decode_response(&ar_r, 1, c.allocator)
		if awerr != .None {
			return awerr
		}
		defer saslauthenticate.response_destroy(&auth_resp, c.allocator)
		if auth_resp.error_code != 0 {
			return Error(auth_resp.error_code)
		}

		if payload != nil {
			delete(payload, c.allocator)
		}
		next_payload, done, nerr := m.next(m.state, auth_resp.auth_bytes, c.allocator)
		if nerr != nil {
			return nerr
		}
		payload = next_payload
		if done {
			return nil
		}
	}
}
