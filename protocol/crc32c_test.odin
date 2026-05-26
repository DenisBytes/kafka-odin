package protocol

import "core:testing"

@(test)
test_crc32c_known_vectors :: proc(t: ^testing.T) {
	// The "123456789" digest is the canonical check value published with
	// the CRC-32C (Castagnoli) parameters; "" and "a" are the standard
	// short reference vectors used by upstream Go's hash/crc32 tests.
	cases := []struct {
		input:    string,
		expected: u32,
	}{
		{"",          0x00000000},
		{"a",         0xc1d04330},
		{"ab",        0xe2a22936},
		{"abc",       0x364b3fb7},
		{"123456789", 0xe3069283},
	}
	for c in cases {
		got := crc32c(transmute([]u8)c.input)
		testing.expectf(t, got == c.expected, "crc32c(%q): got 0x%08x, want 0x%08x", c.input, got, c.expected)
	}
}

@(test)
test_crc32c_incremental :: proc(t: ^testing.T) {
	// Feeding the seed of a prior call into a follow-up call must equal
	// computing the checksum over the concatenated input in one shot.
	full := transmute([]u8)string("123456789")
	full_crc := crc32c(full)

	prefix := full[:4]
	suffix := full[4:]
	seed := crc32c(prefix)
	tail_crc := crc32c(suffix, seed)

	testing.expectf(t, tail_crc == full_crc, "incremental: got 0x%08x, want 0x%08x", tail_crc, full_crc)
}
