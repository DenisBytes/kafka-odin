package kafka

import "core:bytes"
import "core:testing"

import proto "../protocol"

@(test)
test_codec_for_returns_known_codecs :: proc(t: ^testing.T) {
	c := codec_for(.None)
	testing.expect(t, c != nil && c.code == .None && c.name == "uncompressed", "None codec")

	g := codec_for(.Gzip)
	testing.expect(t, g != nil && g.code == .Gzip && g.name == "gzip", "Gzip codec")

	s := codec_for(.Snappy)
	testing.expect(t, s != nil && s.code == .Snappy, "Snappy codec stub")
}

@(test)
test_codec_none_roundtrips_bytes :: proc(t: ^testing.T) {
	c := codec_for(.None)
	testing.expect(t, c != nil, "None codec")

	original := transmute([]u8)string("hello world")
	enc, err1 := c.compress(original)
	defer delete(enc)
	testing.expectf(t, err1 == .None, "compress: %v", err1)
	testing.expect(t, bytes.equal(enc, original), "passthrough must be identity")

	dec, err2 := c.decompress(enc)
	defer delete(dec)
	testing.expectf(t, err2 == .None, "decompress: %v", err2)
	testing.expect(t, bytes.equal(dec, original), "passthrough decompress must be identity")
}

@(test)
test_unsupported_codec_compress :: proc(t: ^testing.T) {
	unsupported := []proto.Compression{.Snappy, .Lz4, .Zstd}
	for c in unsupported {
		codec := codec_for(c)
		testing.expect(t, codec != nil, "codec_for returned nil")
		_, err := codec.compress([]u8{1, 2, 3})
		testing.expectf(t, err == .Unsupported, "%v should be Unsupported, got %v", c, err)
	}
}

@(test)
test_gzip_codec_compress_is_not_supported :: proc(t: ^testing.T) {
	// gzip compression is not yet implemented (no deflate in Odin's stdlib);
	// the codec is still exposed so the Reader can decode gzip'd batches.
	c := codec_for(.Gzip)
	testing.expect(t, c != nil, "Gzip codec")
	_, err := c.compress([]u8{1, 2, 3})
	testing.expectf(t, err == .Unsupported, "expected Unsupported, got %v", err)
}

@(test)
test_codec_register_overrides_default :: proc(t: ^testing.T) {
	// Save the default so we can restore it for subsequent tests.
	saved := codec_for(.Snappy)^
	defer codec_register(.Snappy, saved)

	stub := Codec {
		code = .Snappy,
		name = "test-snappy",
		compress   = none_passthrough,
		decompress = none_passthrough,
	}
	codec_register(.Snappy, stub)

	got := codec_for(.Snappy)
	testing.expect(t, got != nil && got.name == "test-snappy", "register did not take effect")

	enc, err := got.compress([]u8{1, 2, 3})
	defer delete(enc)
	testing.expect(t, err == .None, "compress")
	testing.expect(t, len(enc) == 3, "stub compress should pass through")
}
