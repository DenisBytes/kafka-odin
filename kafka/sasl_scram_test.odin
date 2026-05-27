package kafka

import "core:strings"
import "core:testing"

import proto "../protocol"

@(test)
test_scram_start_emits_well_formed_first_message :: proc(t: ^testing.T) {
	s := sasl_scram_sha256("user", "pencil")
	defer sasl_scram_destroy(&s)
	m := sasl_scram_to_mechanism(&s)

	first, err := m.start(m.state)
	defer delete(first)
	testing.expect(t, err == nil, "start err")

	got := string(first)
	// client-first-message must start with the GS2 header "n,,"
	// and contain "n=user,r=" followed by a base64 nonce.
	testing.expect(t, strings.has_prefix(got, "n,,n=user,r="), "format mismatch")
	testing.expect(t, len(s.client_nonce) > 0, "client_nonce not stored")
	testing.expect(t, strings.has_suffix(got, s.client_nonce), "nonce not included")
}

@(test)
test_scram_parse_server_first :: proc(t: ^testing.T) {
	// Sample server-first-message from RFC 7677 §3.
	msg := "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	r, s, i, ok := sasl_scram_parse_server_first(msg)
	testing.expect(t, ok, "parse failed")
	testing.expectf(t, r == "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0", "r=%q", r)
	testing.expectf(t, s == "W22ZaJ0SNY7soEsUEjb6gQ==", "s=%q", s)
	testing.expectf(t, i == 4096, "i=%d", i)
}

@(test)
test_scram_full_exchange_against_rfc_7677 :: proc(t: ^testing.T) {
	// RFC 7677 §3 walks through the full SCRAM-SHA-256 exchange for
	// username "user", password "pencil", client nonce
	// "rOprNGfwEbeRWgbNEkqO" (after base64 framing). We override the
	// nonce by setting it directly before invoking next() so the test
	// is reproducible.
	s := sasl_scram_sha256("user", "pencil")
	// Seed the test's fixed nonce; matching the RFC requires bypassing
	// the random nonce sasl_scram_start would generate. The cloned
	// strings own their bytes so sasl_scram_destroy frees them.
	s.client_nonce = strings.clone("rOprNGfwEbeRWgbNEkqO")
	s.first_bare   = strings.clone("n=user,r=rOprNGfwEbeRWgbNEkqO")
	defer sasl_scram_destroy(&s)

	m := sasl_scram_to_mechanism(&s)

	server_first := transmute([]u8)string("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
	final, done, err := m.next(m.state, server_first)
	defer delete(final)
	testing.expect(t, err == nil, "next err")
	testing.expect(t, !done, "should not be done after server-first")

	// Expected client-final-message from the RFC.
	expected := "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	testing.expectf(t, string(final) == expected, "client-final-message mismatch\ngot:  %q\nwant: %q", string(final), expected)

	// Server-final-message returned by the broker after success.
	server_final := transmute([]u8)string("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
	_, done2, err2 := m.next(m.state, server_final)
	testing.expect(t, err2 == nil, "verify err")
	testing.expect(t, done2, "must be done after server-final")
}

@(test)
test_scram_rejects_forged_server_signature :: proc(t: ^testing.T) {
	// Run the same RFC 7677 exchange but flip a byte of server_final so
	// the verification must reject the (now-mismatched) signature.
	s := sasl_scram_sha256("user", "pencil")
	s.client_nonce = strings.clone("rOprNGfwEbeRWgbNEkqO")
	s.first_bare   = strings.clone("n=user,r=rOprNGfwEbeRWgbNEkqO")
	defer sasl_scram_destroy(&s)

	m := sasl_scram_to_mechanism(&s)
	server_first := transmute([]u8)string("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
	final, _, err := m.next(m.state, server_first)
	delete(final)
	testing.expect(t, err == nil, "build_final")

	// Forge the server-final-message by changing the last base64 char.
	bad := []u8{'v','=','6','r','r','i','T','R','B','i','2','3','W','p','R','R','/','w','t','u','p','+','m','M','h','U','Z','U','n','/','d','B','5','n','L','T','J','R','s','j','l','9','5','G','5','='}
	_, _, verr := m.next(m.state, bad)
	switch e in verr {
	case Net_Error:
		testing.expectf(t, e == .Invalid_Response, "got Net_Error.%v, want Invalid_Response", e)
	case Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Net_Error.Invalid_Response, got %v", verr)
	}
}
