package kafka

import "core:crypto"
import "core:crypto/hash"
import "core:crypto/hmac"
import "core:crypto/pbkdf2"
import "core:crypto/sha2"
import "core:encoding/base64"
import "core:strings"

import "../protocol/saslhandshake"

// Scram_Hash identifies the digest variant a SCRAM mechanism uses. The
// Kafka mechanism names SCRAM-SHA-256 and SCRAM-SHA-512 select between
// the two.
Scram_Hash :: enum {
	Sha_256,
	Sha_512,
}

// Sasl_Scram is the SCRAM-SHA-256 / SCRAM-SHA-512 mechanism. It runs
// a salted-challenge-response exchange that never transmits the
// password in the clear and is the recommended SASL mechanism for
// PLAINTEXT-only listeners. Use sasl_scram_sha256 or sasl_scram_sha512
// to construct one; do not populate the internal fields manually.
Sasl_Scram :: struct {
	hash_kind:               Scram_Hash,
	username:                string,
	password:                string,
	client_nonce:            string, // base64-encoded random, set by start
	first_bare:              string, // "n=user,r=clientNonce", set by start
	server_first:            string, // entire server-first-message captured for AuthMessage
	server_signature_b64:    string, // base64(HMAC(server_key, auth_message)); set by build_final, checked by verify
}

// sasl_scram_sha256 constructs a SCRAM-SHA-256 mechanism with the
// supplied credentials.
sasl_scram_sha256 :: proc(username, password: string) -> Sasl_Scram {
	return Sasl_Scram{hash_kind = .Sha_256, username = username, password = password}
}

// sasl_scram_sha512 constructs a SCRAM-SHA-512 mechanism with the
// supplied credentials.
sasl_scram_sha512 :: proc(username, password: string) -> Sasl_Scram {
	return Sasl_Scram{hash_kind = .Sha_512, username = username, password = password}
}

// sasl_scram_destroy releases the per-exchange strings the mechanism
// allocated during start and next (client_nonce, first_bare,
// server_first). It is safe to call on a Sasl_Scram whose exchange
// never started. Username and password are caller-owned and not
// freed here.
sasl_scram_destroy :: proc(s: ^Sasl_Scram, allocator := context.allocator) {
	if len(s.client_nonce)         > 0 do delete(s.client_nonce, allocator)
	if len(s.first_bare)           > 0 do delete(s.first_bare, allocator)
	if len(s.server_first)         > 0 do delete(s.server_first, allocator)
	if len(s.server_signature_b64) > 0 do delete(s.server_signature_b64, allocator)
	s.client_nonce = ""
	s.first_bare = ""
	s.server_first = ""
	s.server_signature_b64 = ""
}

// sasl_scram_to_mechanism wraps a Sasl_Scram into the generic Mechanism
// abstraction. The mechanism name string matches the wire constants
// SaslHandshake advertises (SCRAM-SHA-256 or SCRAM-SHA-512).
sasl_scram_to_mechanism :: proc(s: ^Sasl_Scram) -> Mechanism {
	name := saslhandshake.MECHANISM_SCRAM_SHA_256
	if s.hash_kind == .Sha_512 {
		name = saslhandshake.MECHANISM_SCRAM_SHA_512
	}
	return Mechanism{
		state = rawptr(s),
		name  = name,
		start = sasl_scram_start,
		next  = sasl_scram_next,
	}
}

@(private)
sasl_scram_start :: proc(state: rawptr, allocator := context.allocator) -> (initial: []u8, err: Conn_Error) {
	s := (^Sasl_Scram)(state)

	// Generate a 24-byte random nonce and base64-encode it.
	nonce_bytes: [24]u8
	crypto.rand_bytes(nonce_bytes[:])
	encoded, _ := base64.encode(nonce_bytes[:], allocator = allocator)
	s.client_nonce = encoded

	// client-first-bare is everything after the GS2 header: "n=<user>,r=<nonce>"
	bare := strings.concatenate({"n=", s.username, ",r=", s.client_nonce}, allocator)
	s.first_bare = bare

	// client-first-message is "n,,<bare>" (empty GS2 channel binding,
	// no authzid).
	full := strings.concatenate({"n,,", bare}, allocator)
	initial = transmute([]u8)full
	return
}

@(private)
sasl_scram_next :: proc(state: rawptr, challenge: []u8, allocator := context.allocator) -> (payload: []u8, done: bool, err: Conn_Error) {
	s := (^Sasl_Scram)(state)

	// If we have not yet sent the client-final-message, this challenge
	// is server-first-message; otherwise it is server-final-message and
	// the exchange is done after we verify it.
	if s.server_first == "" {
		payload, err = sasl_scram_build_final(s, challenge, allocator)
		return
	}
	err = sasl_scram_verify_server(s, challenge)
	if err != nil {
		return
	}
	done = true
	return
}

@(private)
sasl_scram_build_final :: proc(s: ^Sasl_Scram, server_first: []u8, allocator := context.allocator) -> (payload: []u8, err: Conn_Error) {
	// Cache the server-first-message verbatim; we need it for AuthMessage.
	sf_copy := make([]u8, len(server_first), allocator)
	copy(sf_copy, server_first)
	s.server_first = string(sf_copy)

	// Parse "r=<nonce>,s=<salt-b64>,i=<iterations>"
	r_val, s_val, i_val, ok := sasl_scram_parse_server_first(s.server_first)
	if !ok {
		err = Net_Error.Invalid_Response
		return
	}

	// The server nonce must extend the client nonce.
	if !strings.has_prefix(r_val, s.client_nonce) {
		err = Net_Error.Invalid_Response
		return
	}

	salt, b64err := base64.decode(s_val, allocator = allocator)
	if b64err != nil {
		err = Net_Error.Invalid_Response
		return
	}
	defer delete(salt, allocator)

	hash_alg := sasl_scram_hash_alg(s.hash_kind)
	digest_size := hash.DIGEST_SIZES[hash_alg]

	salted_password := make([]u8, digest_size, allocator)
	defer delete(salted_password, allocator)
	pbkdf2.derive(hash_alg, transmute([]u8)s.password, salt, u32(i_val), salted_password)

	client_key := make([]u8, digest_size, allocator)
	defer delete(client_key, allocator)
	hmac.sum(hash_alg, client_key, transmute([]u8)string("Client Key"), salted_password)

	stored_key := make([]u8, digest_size, allocator)
	defer delete(stored_key, allocator)
	sasl_scram_hash_into(s.hash_kind, stored_key, client_key)

	// client-final-without-proof = "c=biws,r=<combined-nonce>"
	// (biws is base64("n,,") — the GS2 header with no channel binding.)
	final_no_proof := strings.concatenate({"c=biws,r=", r_val}, allocator)
	defer delete(final_no_proof, allocator)

	auth_message := strings.concatenate(
		{s.first_bare, ",", s.server_first, ",", final_no_proof},
		allocator,
	)
	defer delete(auth_message, allocator)

	client_signature := make([]u8, digest_size, allocator)
	defer delete(client_signature, allocator)
	hmac.sum(hash_alg, client_signature, transmute([]u8)auth_message, stored_key)

	client_proof := make([]u8, digest_size, allocator)
	defer delete(client_proof, allocator)
	for i in 0 ..< digest_size {
		client_proof[i] = client_key[i] ~ client_signature[i]
	}
	proof_b64, _ := base64.encode(client_proof, allocator = allocator)
	defer delete(proof_b64, allocator)

	// Derive the server signature now (while we still have the salted
	// password) and stash its base64 form on s for verify_server to
	// compare against the broker's reply. ServerKey = HMAC(salted, "Server Key");
	// ServerSignature = HMAC(ServerKey, AuthMessage).
	server_key := make([]u8, digest_size, allocator)
	defer delete(server_key, allocator)
	hmac.sum(hash_alg, server_key, transmute([]u8)string("Server Key"), salted_password)

	server_signature := make([]u8, digest_size, allocator)
	defer delete(server_signature, allocator)
	hmac.sum(hash_alg, server_signature, transmute([]u8)auth_message, server_key)

	s.server_signature_b64, _ = base64.encode(server_signature, allocator = allocator)

	full := strings.concatenate({final_no_proof, ",p=", proof_b64}, allocator)
	payload = transmute([]u8)full
	return
}

@(private)
sasl_scram_verify_server :: proc(s: ^Sasl_Scram, server_final: []u8) -> Conn_Error {
	// server-final-message is either "v=<base64-server-signature>" on
	// success or "e=<error>" on failure. We re-derive the expected
	// ServerSignature in sasl_scram_build_final (while the salted
	// password is still in scope) and compare here so a MITM cannot
	// just echo back a forged "v=" frame and have the client accept it.
	if len(server_final) < 2 {
		return Net_Error.Invalid_Response
	}
	if server_final[0] != 'v' || server_final[1] != '=' {
		// "e=..." -> broker rejected our proof
		return Net_Error.Invalid_Response
	}
	got := string(server_final[2:])
	want := s.server_signature_b64
	// A length mismatch is publicly inferable from the hash variant
	// chosen during SaslHandshake (44 base64 chars for SHA-256, 88 for
	// SHA-512), so a timing-distinguishable early exit here only leaks
	// information the network observer already has.
	if len(got) != len(want) {
		return Net_Error.Invalid_Response
	}
	// Constant-time compare to avoid leaking the signature byte-by-byte
	// to a network-observable side channel. The signatures are short
	// enough that the loop overhead is negligible.
	diff: u8 = 0
	for i in 0 ..< len(got) {
		diff |= got[i] ~ want[i]
	}
	if diff != 0 {
		return Net_Error.Invalid_Response
	}
	return nil
}

@(private)
sasl_scram_hash_alg :: proc(k: Scram_Hash) -> hash.Algorithm {
	switch k {
	case .Sha_256: return .SHA256
	case .Sha_512: return .SHA512
	}
	return .Invalid
}

@(private)
sasl_scram_hash_into :: proc(k: Scram_Hash, dst, msg: []u8) {
	switch k {
	case .Sha_256:
		ctx: sha2.Context_256
		sha2.init_256(&ctx)
		sha2.update(&ctx, msg)
		sha2.final(&ctx, dst)
	case .Sha_512:
		ctx: sha2.Context_512
		sha2.init_512(&ctx)
		sha2.update(&ctx, msg)
		sha2.final(&ctx, dst)
	}
}

@(private)
sasl_scram_parse_server_first :: proc(msg: string) -> (r_val, s_val: string, i_val: int, ok: bool) {
	// Server-first-message is "r=<r>,s=<s>,i=<iters>"; parse it by
	// splitting on "," and taking the value after each "k=" prefix.
	remaining := msg
	for part in strings.split_iterator(&remaining, ",") {
		if strings.has_prefix(part, "r=") {
			r_val = part[2:]
		} else if strings.has_prefix(part, "s=") {
			s_val = part[2:]
		} else if strings.has_prefix(part, "i=") {
			n := 0
			for c in part[2:] {
				if c < '0' || c > '9' do return
				n = n * 10 + int(c - '0')
			}
			i_val = n
		}
	}
	ok = r_val != "" && s_val != "" && i_val > 0
	return
}
