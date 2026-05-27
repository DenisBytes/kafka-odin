package kafka

import "core:bytes"
import "core:compress/gzip"

import proto "../protocol"

// Codec describes a single Kafka compression algorithm. Each codec
// exposes a compress and decompress procedure plus the wire-level
// Compression code the broker uses to identify it.
//
// A codec whose compress procedure is nil only supports the read side:
// the Reader can decode RecordBatches with that codec set, but the
// Writer cannot produce them. Phase 4 lands the missing encoders.
Codec :: struct {
	code:       proto.Compression,
	name:       string,
	compress:   proc(src: []u8, allocator := context.allocator) -> (dst: []u8, err: Codec_Error),
	decompress: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, err: Codec_Error),
}

// Codec_Error enumerates failure modes a compression codec may surface.
Codec_Error :: enum {
	None,
	Unsupported,
	Compression_Failed,
	Decompression_Failed,
}

// codec_for returns the registered Codec for c. The returned pointer is
// stable for the lifetime of the process; do not mutate it. Returns nil
// if c is unsupported.
codec_for :: proc(c: proto.Compression) -> ^Codec {
	switch c {
	case .None: return &codec_none
	case .Gzip: return &codec_gzip
	case .Snappy, .Lz4, .Zstd:
		// Stubs return Unsupported until Phase 4 FFI bindings land.
		switch c {
		case .Snappy: return &codec_snappy
		case .Lz4:    return &codec_lz4
		case .Zstd:   return &codec_zstd
		case .None, .Gzip:
			// unreachable
		}
	}
	return nil
}

@(private)
codec_none := Codec {
	code       = .None,
	name       = "uncompressed",
	compress   = none_passthrough,
	decompress = none_passthrough,
}

@(private)
codec_gzip := Codec {
	code       = .Gzip,
	name       = "gzip",
	compress   = unsupported_compress,
	decompress = gzip_decompress,
}

@(private)
codec_snappy := Codec {
	code       = .Snappy,
	name       = "snappy",
	compress   = unsupported_compress,
	decompress = unsupported_decompress,
}

@(private)
codec_lz4 := Codec {
	code       = .Lz4,
	name       = "lz4",
	compress   = unsupported_compress,
	decompress = unsupported_decompress,
}

@(private)
codec_zstd := Codec {
	code       = .Zstd,
	name       = "zstd",
	compress   = unsupported_compress,
	decompress = unsupported_decompress,
}

@(private)
none_passthrough :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, err: Codec_Error) {
	if src == nil {
		return nil, .None
	}
	dst = make([]u8, len(src), allocator)
	copy(dst, src)
	return
}

@(private)
unsupported_compress :: proc(_: []u8, _ := context.allocator) -> ([]u8, Codec_Error) {
	return nil, .Unsupported
}

@(private)
unsupported_decompress :: proc(_: []u8, _ := context.allocator) -> ([]u8, Codec_Error) {
	return nil, .Unsupported
}

@(private)
gzip_decompress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, err: Codec_Error) {
	buf: bytes.Buffer
	defer bytes.buffer_destroy(&buf)
	if gerr := gzip.load(src, &buf, allocator = allocator); gerr != nil {
		return nil, .Decompression_Failed
	}
	src_bytes := bytes.buffer_to_bytes(&buf)
	dst = make([]u8, len(src_bytes), allocator)
	copy(dst, src_bytes)
	return
}
