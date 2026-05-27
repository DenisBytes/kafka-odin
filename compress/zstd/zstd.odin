// Package zstd wraps libzstd with the Kafka codec shape. Programs that
// need zstd compression / decompression link with -lzstd at build time.
// The main kafka package does not import this one; the libzstd
// dependency stays opt-in.
package zstd

when ODIN_OS == .Linux || ODIN_OS == .Darwin {
	foreign import lib "system:zstd"
}

@(default_calling_convention="c")
foreign lib {
	ZSTD_compressBound  :: proc(src_size: uint) -> uint ---
	ZSTD_compress       :: proc(dst: rawptr, dst_capacity: uint, src: rawptr, src_size: uint, compression_level: i32) -> uint ---
	ZSTD_decompress     :: proc(dst: rawptr, dst_capacity: uint, src: rawptr, compressed_size: uint) -> uint ---
	ZSTD_isError        :: proc(code: uint) -> u32 ---
	ZSTD_getFrameContentSize :: proc(src: rawptr, src_size: uint) -> u64 ---
}

// DEFAULT_LEVEL is the zstd compression level kafka-odin uses when the
// caller does not override it. 3 is libzstd's own default.
DEFAULT_LEVEL :: i32(3)

// compress runs ZSTD_compress at DEFAULT_LEVEL into a freshly
// allocated buffer sized by ZSTD_compressBound.
compress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	max := ZSTD_compressBound(uint(len(src)))
	buf := make([]u8, max, allocator)
	n := ZSTD_compress(raw_data(buf), max, raw_data(src), uint(len(src)), DEFAULT_LEVEL)
	if ZSTD_isError(n) != 0 {
		delete(buf, allocator)
		return
	}
	dst = buf[:n]
	ok  = true
	return
}

// decompress runs ZSTD_decompress against the frame size advertised by
// ZSTD_getFrameContentSize; falls back to a doubling growth loop when
// the frame size is unknown.
decompress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	frame_size := ZSTD_getFrameContentSize(raw_data(src), uint(len(src)))
	if frame_size != 0xFFFFFFFFFFFFFFFE && frame_size != 0xFFFFFFFFFFFFFFFF {
		buf := make([]u8, frame_size, allocator)
		n := ZSTD_decompress(raw_data(buf), uint(frame_size), raw_data(src), uint(len(src)))
		if ZSTD_isError(n) != 0 {
			delete(buf, allocator)
			return
		}
		dst = buf[:n]
		ok  = true
		return
	}

	estimate := uint(len(src)) * 4
	if estimate < 256 {
		estimate = 256
	}
	for {
		buf := make([]u8, estimate, allocator)
		n := ZSTD_decompress(raw_data(buf), estimate, raw_data(src), uint(len(src)))
		if ZSTD_isError(n) == 0 {
			dst = buf[:n]
			ok = true
			return
		}
		delete(buf, allocator)
		next := estimate * 2
		if next > 64 * 1024 * 1024 {
			return
		}
		estimate = next
	}
}
