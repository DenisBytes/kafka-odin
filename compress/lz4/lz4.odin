// Package lz4 wraps liblz4 with the Kafka codec shape. Programs that
// need lz4 compression / decompression link with -llz4 at build time.
// The main kafka package does not import this one; the liblz4
// dependency stays opt-in.
package lz4

when ODIN_OS == .Linux || ODIN_OS == .Darwin {
	foreign import lib "system:lz4"
}

@(default_calling_convention="c")
foreign lib {
	LZ4_compressBound          :: proc(input_size: i32) -> i32 ---
	LZ4_compress_default       :: proc(src: rawptr, dst: rawptr, src_size: i32, dst_capacity: i32) -> i32 ---
	LZ4_decompress_safe        :: proc(src: rawptr, dst: rawptr, compressed_size: i32, dst_capacity: i32) -> i32 ---
}

// compress wraps LZ4_compress_default into the (src, allocator) ->
// (dst, ok) shape kafka.Codec expects.
compress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	max := LZ4_compressBound(i32(len(src)))
	if max <= 0 {
		return
	}
	buf := make([]u8, max, allocator)
	n := LZ4_compress_default(raw_data(src), raw_data(buf), i32(len(src)), max)
	if n <= 0 {
		delete(buf, allocator)
		return
	}
	dst = buf[:n]
	ok  = true
	return
}

// decompress wraps LZ4_decompress_safe. The caller must supply
// dst_capacity through the allocator; we estimate 8x the input as
// a starting upper bound, which is enough for the vast majority of
// Kafka-compressed batches and grows on demand.
decompress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	estimate := i32(len(src)) * 8
	if estimate < 256 {
		estimate = 256
	}
	for {
		buf := make([]u8, estimate, allocator)
		n := LZ4_decompress_safe(raw_data(src), raw_data(buf), i32(len(src)), estimate)
		if n >= 0 {
			dst = buf[:n]
			ok = true
			return
		}
		delete(buf, allocator)
		// Doubling and capping at 64 MiB matches upstream's tuning.
		next := estimate * 2
		if next > 64 * 1024 * 1024 {
			return
		}
		estimate = next
	}
}
