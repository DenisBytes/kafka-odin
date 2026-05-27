// Package snappy wraps libsnappy with the Kafka codec shape.
// Programs that need snappy compression / decompression link with
// -lsnappy at build time. The main kafka package does not import this
// one, so the libsnappy dependency stays opt-in.
package snappy

when ODIN_OS == .Linux || ODIN_OS == .Darwin {
	foreign import lib "system:snappy"
}

// SNAPPY_OK / SNAPPY_INVALID_INPUT / SNAPPY_BUFFER_TOO_SMALL mirror
// the snappy_status enum in snappy-c.h.
SNAPPY_OK                :: i32(0)
SNAPPY_INVALID_INPUT     :: i32(1)
SNAPPY_BUFFER_TOO_SMALL  :: i32(2)

@(default_calling_convention="c")
foreign lib {
	snappy_compress             :: proc(input: rawptr, input_length: uint, compressed: rawptr, compressed_length: ^uint) -> i32 ---
	snappy_uncompress           :: proc(compressed: rawptr, compressed_length: uint, uncompressed: rawptr, uncompressed_length: ^uint) -> i32 ---
	snappy_max_compressed_length :: proc(source_length: uint) -> uint ---
	snappy_uncompressed_length   :: proc(compressed: rawptr, compressed_length: uint, result: ^uint) -> i32 ---
}

// compress wraps snappy_compress in the (src, allocator) -> (dst, err)
// shape kafka.Codec expects. Returns a non-empty error string on any
// snappy_status != SNAPPY_OK.
compress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	max := snappy_max_compressed_length(uint(len(src)))
	buf := make([]u8, max, allocator)
	n   := max
	status := snappy_compress(raw_data(src), uint(len(src)), raw_data(buf), &n)
	if status != SNAPPY_OK {
		delete(buf, allocator)
		return
	}
	dst = buf[:n]
	ok  = true
	return
}

// decompress wraps snappy_uncompress, including the length-probe call
// to learn how big the output buffer must be.
decompress :: proc(src: []u8, allocator := context.allocator) -> (dst: []u8, ok: bool) {
	out_len: uint
	if snappy_uncompressed_length(raw_data(src), uint(len(src)), &out_len) != SNAPPY_OK {
		return
	}
	buf := make([]u8, out_len, allocator)
	if snappy_uncompress(raw_data(src), uint(len(src)), raw_data(buf), &out_len) != SNAPPY_OK {
		delete(buf, allocator)
		return
	}
	dst = buf[:out_len]
	ok  = true
	return
}
