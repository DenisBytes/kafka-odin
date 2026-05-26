package protocol

import "core:bytes"
import "core:testing"

@(test)
test_api_key_name :: proc(t: ^testing.T) {
	cases := []struct {
		key:      Api_Key,
		expected: string,
	}{
		{.Produce,                         "Produce"},
		{.Fetch,                           "Fetch"},
		{.List_Offsets,                    "ListOffsets"},
		{.Metadata,                        "Metadata"},
		{.Api_Versions,                    "ApiVersions"},
		{.Sasl_Handshake,                  "SaslHandshake"},
		{.Sasl_Authenticate,               "SaslAuthenticate"},
		{.Alter_User_Scram_Credentials,    "AlterUserScramCredentials"},
	}
	for c in cases {
		got := api_key_name(c.key)
		testing.expectf(t, got == c.expected, "api_key_name(%v): got %q, want %q", c.key, got, c.expected)
	}

	// Unknown keys must yield an allocated decimal string that survives the
	// caller frame and is owned by the caller; the older implementation
	// returned a sub-slice of a stack-local buffer.
	unknown := Api_Key(9999)
	name := api_key_name(unknown, context.temp_allocator)
	testing.expectf(t, name == "9999", "unknown api_key_name: got %q, want %q", name, "9999")
	free_all(context.temp_allocator)
}

@(test)
test_read_write_i8 :: proc(t: ^testing.T) {
	cases := []i8{0, 1, -1, 127, -128}
	for v in cases {
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_i8(&w, v)
		testing.expectf(t, wire_writer_len(&w) == 1, "expected 1 byte for i8, got %d", wire_writer_len(&w))

		r := wire_reader_make(wire_writer_bytes(&w))
		got, err := read_i8(&r)
		testing.expectf(t, err == .None, "read_i8 returned %v", err)
		testing.expectf(t, got == v, "round-trip i8 mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_read_write_i16 :: proc(t: ^testing.T) {
	// big-endian sanity: 0x1234 must serialise to {0x12, 0x34}
	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	write_i16(&w, 0x1234)
	expected_bytes := []u8{0x12, 0x34}
	testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected_bytes), "i16 0x1234 not big-endian")

	cases := []i16{0, 1, -1, max(i16), min(i16)}
	for v in cases {
		ww := wire_writer_make()
		defer wire_writer_destroy(&ww)
		write_i16(&ww, v)
		testing.expectf(t, wire_writer_len(&ww) == 2, "expected 2 bytes for i16, got %d", wire_writer_len(&ww))

		r := wire_reader_make(wire_writer_bytes(&ww))
		got, err := read_i16(&r)
		testing.expectf(t, err == .None, "read_i16 returned %v", err)
		testing.expectf(t, got == v, "round-trip i16 mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_read_write_i32 :: proc(t: ^testing.T) {
	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	write_i32(&w, 0x12345678)
	expected_bytes := []u8{0x12, 0x34, 0x56, 0x78}
	testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected_bytes), "i32 0x12345678 not big-endian")

	cases := []i32{0, 1, -1, max(i32), min(i32)}
	for v in cases {
		ww := wire_writer_make()
		defer wire_writer_destroy(&ww)
		write_i32(&ww, v)
		r := wire_reader_make(wire_writer_bytes(&ww))
		got, err := read_i32(&r)
		testing.expectf(t, err == .None, "read_i32 returned %v", err)
		testing.expectf(t, got == v, "round-trip i32 mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_read_write_i64 :: proc(t: ^testing.T) {
	w := wire_writer_make()
	defer wire_writer_destroy(&w)
	write_i64(&w, 0x0123456789ABCDEF)
	expected_bytes := []u8{0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF}
	testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected_bytes), "i64 not big-endian")

	cases := []i64{0, 1, -1, max(i64), min(i64)}
	for v in cases {
		ww := wire_writer_make()
		defer wire_writer_destroy(&ww)
		write_i64(&ww, v)
		r := wire_reader_make(wire_writer_bytes(&ww))
		got, err := read_i64(&r)
		testing.expectf(t, err == .None, "read_i64 returned %v", err)
		testing.expectf(t, got == v, "round-trip i64 mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_read_write_bool :: proc(t: ^testing.T) {
	for v in ([]bool{false, true}) {
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_bool(&w, v)
		r := wire_reader_make(wire_writer_bytes(&w))
		got, err := read_bool(&r)
		testing.expectf(t, err == .None, "read_bool returned %v", err)
		testing.expectf(t, got == v, "round-trip bool mismatch: got %v, want %v", got, v)
	}
}

@(test)
test_uvarint_roundtrip :: proc(t: ^testing.T) {
	cases := []u64{0, 1, 127, 128, 255, 16383, 16384, 0xFFFFFFFF, max(u64)}
	for v in cases {
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_uvarint(&w, v)
		r := wire_reader_make(wire_writer_bytes(&w))
		got, err := read_uvarint(&r)
		testing.expectf(t, err == .None, "read_uvarint returned %v", err)
		testing.expectf(t, got == v, "round-trip uvarint mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_uvarint_overflow :: proc(t: ^testing.T) {
	// 11 bytes of 0x80 cannot decode into a u64 and must report .Varint_Overflow.
	overflow := []u8{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}
	r := wire_reader_make(overflow)
	_, err := read_uvarint(&r)
	testing.expectf(t, err == .Varint_Overflow, "expected .Varint_Overflow, got %v", err)
}

@(test)
test_varint_zigzag :: proc(t: ^testing.T) {
	// Zigzag round-trip including negatives and the extreme values.
	cases := []i64{0, -1, 1, -2, 2, 63, -64, max(i64), min(i64)}
	for v in cases {
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_varint(&w, v)
		r := wire_reader_make(wire_writer_bytes(&w))
		got, err := read_varint(&r)
		testing.expectf(t, err == .None, "read_varint returned %v", err)
		testing.expectf(t, got == v, "round-trip zigzag mismatch: got %d, want %d", got, v)
	}
}

@(test)
test_read_write_string :: proc(t: ^testing.T) {
	// non-null, non-empty
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		err := write_string(&w, "hello")
		testing.expectf(t, err == .None, "write_string returned %v", err)
		expected := []u8{0x00, 0x05, 'h', 'e', 'l', 'l', 'o'}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "STRING wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		s, is_null, derr := read_string(&r)
		testing.expectf(t, derr == .None, "read_string returned %v", derr)
		testing.expect(t, !is_null, "expected is_null=false")
		testing.expectf(t, s == "hello", "got %q, want %q", s, "hello")
	}
	// null
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_string(&w, "", true)
		expected := []u8{0xFF, 0xFF}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "NULL STRING wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		s, is_null, derr := read_string(&r)
		testing.expectf(t, derr == .None, "read_string returned %v", derr)
		testing.expect(t, is_null, "expected is_null=true")
		testing.expectf(t, s == "", "got %q, want empty", s)
	}
	// empty (non-null)
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_string(&w, "")
		expected := []u8{0x00, 0x00}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "EMPTY STRING wire format mismatch")
	}
}

@(test)
test_read_write_bytes :: proc(t: ^testing.T) {
	payload := []u8{0xCA, 0xFE, 0xBA, 0xBE}
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		err := write_bytes(&w, payload)
		testing.expectf(t, err == .None, "write_bytes returned %v", err)
		expected := []u8{0x00, 0x00, 0x00, 0x04, 0xCA, 0xFE, 0xBA, 0xBE}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "BYTES wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		b, is_null, derr := read_bytes(&r)
		testing.expectf(t, derr == .None, "read_bytes returned %v", derr)
		testing.expect(t, !is_null, "expected is_null=false")
		testing.expect(t, bytes.equal(b, payload), "round-trip bytes mismatch")
	}
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_bytes(&w, nil, true)
		expected := []u8{0xFF, 0xFF, 0xFF, 0xFF}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "NULL BYTES wire format mismatch")
	}
}

@(test)
test_compact_string :: proc(t: ^testing.T) {
	// "hi" encodes as length 3 (i.e. 2+1) then the two bytes.
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_compact_string(&w, "hi")
		expected := []u8{0x03, 'h', 'i'}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "COMPACT_STRING wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		s, is_null, err := read_compact_string(&r)
		testing.expectf(t, err == .None, "read_compact_string returned %v", err)
		testing.expect(t, !is_null, "expected is_null=false")
		testing.expectf(t, s == "hi", "got %q, want %q", s, "hi")
	}
	// null encodes as a single zero byte.
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_compact_string(&w, "", true)
		expected := []u8{0x00}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "NULL COMPACT_STRING wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		s, is_null, err := read_compact_string(&r)
		testing.expectf(t, err == .None, "read_compact_string returned %v", err)
		testing.expect(t, is_null, "expected is_null=true")
		testing.expectf(t, s == "", "got %q, want empty", s)
	}
}

@(test)
test_array_len :: proc(t: ^testing.T) {
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		err := write_array_len(&w, 3)
		testing.expectf(t, err == .None, "write_array_len returned %v", err)
		expected := []u8{0x00, 0x00, 0x00, 0x03}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "ARRAY length wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		n, is_null, derr := read_array_len(&r)
		testing.expectf(t, derr == .None, "read_array_len returned %v", derr)
		testing.expect(t, !is_null, "expected is_null=false")
		testing.expectf(t, n == 3, "got %d, want 3", n)
	}
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_array_len(&w, 0, true)
		expected := []u8{0xFF, 0xFF, 0xFF, 0xFF}
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "NULL ARRAY length wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		n, is_null, derr := read_array_len(&r)
		testing.expectf(t, derr == .None, "read_array_len returned %v", derr)
		testing.expect(t, is_null, "expected is_null=true")
		testing.expectf(t, n == 0, "got %d, want 0", n)
	}
}

@(test)
test_compact_array_len :: proc(t: ^testing.T) {
	{
		w := wire_writer_make()
		defer wire_writer_destroy(&w)
		write_compact_array_len(&w, 2)
		expected := []u8{0x03} // 2 elements => wire value 3
		testing.expect(t, bytes.equal(wire_writer_bytes(&w), expected), "COMPACT_ARRAY length wire format mismatch")

		r := wire_reader_make(wire_writer_bytes(&w))
		n, is_null, err := read_compact_array_len(&r)
		testing.expectf(t, err == .None, "read_compact_array_len returned %v", err)
		testing.expect(t, !is_null, "expected is_null=false")
		testing.expectf(t, n == 2, "got %d, want 2", n)
	}
}

@(test)
test_buffer_too_small :: proc(t: ^testing.T) {
	// Every read must report Buffer_Too_Small when the underlying slice has
	// fewer bytes than the read needs.
	r := wire_reader_make([]u8{0x00})
	_, e16 := read_i16(&r)
	testing.expectf(t, e16 == .Buffer_Too_Small, "expected Buffer_Too_Small from read_i16, got %v", e16)

	r2 := wire_reader_make([]u8{0x00, 0x00, 0x00})
	_, e32 := read_i32(&r2)
	testing.expectf(t, e32 == .Buffer_Too_Small, "expected Buffer_Too_Small from read_i32, got %v", e32)
}
