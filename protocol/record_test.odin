package protocol

import "core:testing"

@(test)
test_attributes_compression :: proc(t: ^testing.T) {
	cases := []struct {
		bits:     Attributes,
		expected: Compression,
	}{
		{Attributes(0), .None},
		{Attributes(1), .Gzip},
		{Attributes(2), .Snappy},
		{Attributes(3), .Lz4},
		{Attributes(4), .Zstd},
		// Compression bits live in the low 3 bits, so the higher
		// transactional/control bits must not influence the result.
		{Attributes(1) | ATTRIBUTES_TRANSACTIONAL, .Gzip},
		{Attributes(4) | ATTRIBUTES_CONTROL,       .Zstd},
	}
	for c in cases {
		got := attributes_compression(c.bits)
		testing.expectf(t, got == c.expected, "attributes_compression(%v): got %v, want %v", c.bits, got, c.expected)
	}
}

@(test)
test_attributes_flags :: proc(t: ^testing.T) {
	testing.expect(t, !attributes_transactional(Attributes(0)), "0 should not be transactional")
	testing.expect(t, !attributes_control(Attributes(0)),       "0 should not be control")

	testing.expect(t, attributes_transactional(ATTRIBUTES_TRANSACTIONAL), "TRANSACTIONAL bit should be reported")
	testing.expect(t, attributes_control(ATTRIBUTES_CONTROL),             "CONTROL bit should be reported")

	// A control + transactional snappy batch should report all three.
	a := ATTRIBUTES_TRANSACTIONAL | ATTRIBUTES_CONTROL | Attributes(2)
	testing.expect(t, attributes_transactional(a), "transactional bit missing")
	testing.expect(t, attributes_control(a),       "control bit missing")
	testing.expect(t, attributes_compression(a) == .Snappy, "compression should be Snappy")
}

@(test)
test_attributes_string :: proc(t: ^testing.T) {
	cases := []struct {
		bits:     Attributes,
		expected: string,
	}{
		{Attributes(0), "uncompressed"},
		{Attributes(1), "gzip"},
		{Attributes(2), "snappy"},
		{Attributes(3), "lz4"},
		{Attributes(4), "zstd"},
		{Attributes(1) | ATTRIBUTES_TRANSACTIONAL, "gzip+transactional"},
		{Attributes(2) | ATTRIBUTES_CONTROL,       "snappy+control"},
		{ATTRIBUTES_TRANSACTIONAL | ATTRIBUTES_CONTROL | Attributes(4), "zstd+transactional+control"},
	}
	for c in cases {
		got := attributes_string(c.bits, context.temp_allocator)
		testing.expectf(t, got == c.expected, "attributes_string(%v): got %q, want %q", c.bits, got, c.expected)
	}
	free_all(context.temp_allocator)
}
