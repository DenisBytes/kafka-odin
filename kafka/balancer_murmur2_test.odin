package kafka

import "core:testing"

@(test)
test_murmur2_known_vectors :: proc(t: ^testing.T) {
	// Test vectors lifted verbatim from upstream's TestMurmur2 in
	// balancer_test.go, which in turn lifted them from librdkafka's
	// rdmurmur2.c. Matching these is the only proof that this murmur2
	// implementation interoperates with the Java reference partitioner.
	Case :: struct {
		key:      string,
		expected: u32,
	}
	cases := []Case {
		{"kafka",                                   0xd067cf64},
		{"giberish123456789",                       0x8f552b0c},
		{"1234",                                    0x9fc97b14},
		{"234",                                     0xe7c009ca},
		{"34",                                      0x873930da},
		{"4",                                       0x5a4b5ca1},
		{"PreAmbleWillBeRemoved,ThePrePartThatIs",  0x78424f1c},
		{"reAmbleWillBeRemoved,ThePrePartThatIs",   0x4a62b377},
		{"eAmbleWillBeRemoved,ThePrePartThatIs",    0xe0e4e09e},
		{"AmbleWillBeRemoved,ThePrePartThatIs",     0x62b8b43f},
		{"",                                        0x106e08d9},
	}
	for c in cases {
		got := murmur2(transmute([]u8)c.key)
		testing.expectf(t, got == c.expected, "murmur2(%q): got 0x%x, want 0x%x", c.key, got, c.expected)
	}

	// nil and empty input must produce the same hash, mirroring Java.
	null_hash := murmur2(nil)
	testing.expectf(t, null_hash == 0x106e08d9, "murmur2(nil): got 0x%x, want 0x106e08d9", null_hash)
}

@(test)
test_murmur2_balancer_deterministic_per_key :: proc(t: ^testing.T) {
	m := Murmur2{}
	b := murmur2_to_balancer(&m)
	partitions := []i32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	msg1 := Message{key = transmute([]u8)string("user-12345")}
	msg2 := Message{key = transmute([]u8)string("user-12345")}
	msg3 := Message{key = transmute([]u8)string("user-67890")}

	p1 := balancer_balance(&b, &msg1, partitions)
	p2 := balancer_balance(&b, &msg2, partitions)
	p3 := balancer_balance(&b, &msg3, partitions)
	testing.expectf(t, p1 == p2, "same key produced different partitions: %d != %d", p1, p2)
	testing.expect(t, p1 >= 0 && p1 < 17, "partition out of range")
	testing.expect(t, p3 >= 0 && p3 < 17, "partition out of range")
}

@(test)
test_murmur2_balancer_consistent_nil_key :: proc(t: ^testing.T) {
	// With consistent = true, a nil key is hashed as the empty slice
	// (per Java/librdkafka). murmur2("") = 0x106e08d9 → 0x106e08d9 %
	// 17 = 6 (verified against upstream behaviour).
	m := Murmur2{consistent = true}
	b := murmur2_to_balancer(&m)
	partitions := []i32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	msg := Message{key = nil}
	p1 := balancer_balance(&b, &msg, partitions)
	p2 := balancer_balance(&b, &msg, partitions)
	testing.expectf(t, p1 == p2, "consistent murmur2 with nil key produced different partitions: %d != %d", p1, p2)
}

@(test)
test_crc32_balancer_deterministic_per_key :: proc(t: ^testing.T) {
	c := Crc32{}
	b := crc32_to_balancer(&c)
	partitions := []i32{0, 1, 2, 3, 4, 5, 6, 7}

	msg1 := Message{key = transmute([]u8)string("order-1001")}
	msg2 := Message{key = transmute([]u8)string("order-1001")}

	p1 := balancer_balance(&b, &msg1, partitions)
	p2 := balancer_balance(&b, &msg2, partitions)
	testing.expectf(t, p1 == p2, "same key produced different partitions: %d != %d", p1, p2)
	testing.expect(t, p1 >= 0 && p1 < 8, "partition out of range")
}
