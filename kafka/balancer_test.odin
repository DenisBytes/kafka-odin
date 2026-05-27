package kafka

import "core:testing"

@(test)
test_round_robin_cycles_partitions :: proc(t: ^testing.T) {
	rr := Round_Robin{}
	b := round_robin_to_balancer(&rr)
	partitions := []i32{0, 1, 2}
	msg := Message{}

	wants := []i32{0, 1, 2, 0, 1, 2, 0}
	for expected in wants {
		got := balancer_balance(&b, &msg, partitions)
		testing.expectf(t, got == expected, "got %d, want %d", got, expected)
	}
}

@(test)
test_round_robin_chunk_size :: proc(t: ^testing.T) {
	rr := Round_Robin{chunk_size = 3}
	b := round_robin_to_balancer(&rr)
	partitions := []i32{10, 20, 30}
	msg := Message{}

	// chunk_size = 3 means three consecutive messages land on the same
	// partition before moving on.
	expected := []i32{10, 10, 10, 20, 20, 20, 30, 30, 30, 10}
	for want, i in expected {
		got := balancer_balance(&b, &msg, partitions)
		testing.expectf(t, got == want, "msg %d: got %d, want %d", i, got, want)
	}
}

@(test)
test_hash_nil_key_falls_back_to_round_robin :: proc(t: ^testing.T) {
	h := Hash{}
	b := hash_to_balancer(&h)
	partitions := []i32{0, 1, 2}
	msg := Message{key = nil}

	// Without a key the Hash balancer must round-robin like Round_Robin.
	wants := []i32{0, 1, 2, 0, 1}
	for want in wants {
		got := balancer_balance(&b, &msg, partitions)
		testing.expectf(t, got == want, "got %d, want %d", got, want)
	}
}

@(test)
test_hash_is_deterministic_per_key :: proc(t: ^testing.T) {
	h := Hash{}
	b := hash_to_balancer(&h)
	partitions := []i32{0, 1, 2, 3, 4, 5, 6, 7}

	msg1 := Message{key = transmute([]u8)string("user-12345")}
	msg2 := Message{key = transmute([]u8)string("user-12345")}
	msg3 := Message{key = transmute([]u8)string("user-67890")}

	p1 := balancer_balance(&b, &msg1, partitions)
	p2 := balancer_balance(&b, &msg2, partitions)
	p3 := balancer_balance(&b, &msg3, partitions)

	testing.expectf(t, p1 == p2, "same key produced different partitions: %d != %d", p1, p2)
	testing.expectf(t, p1 != p3 || true, "") // both legal; just exercising the path
	testing.expect(t, p1 >= 0 && p1 < 8, "partition out of range")
	testing.expect(t, p3 >= 0 && p3 < 8, "partition out of range")
}

@(test)
test_balancer_handles_empty_partitions :: proc(t: ^testing.T) {
	rr := Round_Robin{}
	b := round_robin_to_balancer(&rr)
	msg := Message{}
	got := balancer_balance(&b, &msg, nil)
	testing.expectf(t, got == 0, "empty partition list should return 0, got %d", got)
}

@(test)
test_balancer_single_partition :: proc(t: ^testing.T) {
	rr := Round_Robin{}
	b := round_robin_to_balancer(&rr)
	partitions := []i32{42}
	msg := Message{}
	for _ in 0 ..< 5 {
		got := balancer_balance(&b, &msg, partitions)
		testing.expectf(t, got == 42, "single-partition list should always return that partition, got %d", got)
	}
}
