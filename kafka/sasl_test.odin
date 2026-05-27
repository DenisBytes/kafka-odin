package kafka

import "core:bytes"
import "core:testing"

@(test)
test_sasl_plain_frame_format :: proc(t: ^testing.T) {
	plain := Sasl_Plain{username = "alice", password = "secret"}
	m := sasl_plain_to_mechanism(&plain)

	frame, err := m.start(m.state)
	defer delete(frame)
	testing.expect(t, err == nil, "start")
	// PLAIN frame is "\\x00user\\x00pass" with empty authzid.
	expected := []u8{0x00, 'a', 'l', 'i', 'c', 'e', 0x00, 's', 'e', 'c', 'r', 'e', 't'}
	testing.expectf(t, bytes.equal(frame, expected), "frame mismatch: got %v", frame)
}

@(test)
test_sasl_plain_next_completes_immediately :: proc(t: ^testing.T) {
	plain := Sasl_Plain{username = "u", password = "p"}
	m := sasl_plain_to_mechanism(&plain)
	_, done, err := m.next(m.state, nil)
	testing.expect(t, err == nil, "next err")
	testing.expect(t, done, "PLAIN must complete after one round")
}
