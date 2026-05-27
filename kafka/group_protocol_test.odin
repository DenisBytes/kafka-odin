package kafka

import "core:slice"
import "core:testing"

@(test)
test_subscription_roundtrip :: proc(t: ^testing.T) {
	sub := Subscription{topics = []string{"events", "alerts"}, user_data = transmute([]u8)string("extra")}
	enc, eerr := encode_subscription(&sub)
	defer delete(enc)
	testing.expect(t, eerr == .None, "encode")

	got, derr := decode_subscription(enc)
	defer subscription_destroy(&got)
	testing.expect(t, derr == .None, "decode")
	testing.expect(t, len(got.topics) == 2 && got.topics[0] == "events" && got.topics[1] == "alerts", "topics")
}

@(test)
test_assignment_roundtrip :: proc(t: ^testing.T) {
	a := Assignment {
		topics = []Assignment_Topic {
			{topic = "events", partitions = []i32{0, 1}},
			{topic = "alerts", partitions = []i32{0}},
		},
	}
	enc, eerr := encode_assignment(&a)
	defer delete(enc)
	testing.expect(t, eerr == .None, "encode")

	got, derr := decode_assignment(enc)
	defer assignment_destroy(&got)
	testing.expect(t, derr == .None, "decode")
	testing.expect(t, len(got.topics) == 2, "topics")
	if len(got.topics) == 2 {
		testing.expect(t, got.topics[0].topic == "events" && len(got.topics[0].partitions) == 2, "topic 0")
		testing.expect(t, got.topics[1].topic == "alerts" && got.topics[1].partitions[0] == 0, "topic 1")
	}
}

@(test)
test_assign_range_even_split :: proc(t: ^testing.T) {
	// 6 partitions, 3 members, all subscribed to one topic → 2 each.
	members := []Group_Member_Topics {
		{member_id = "a", topics = []string{"events"}},
		{member_id = "b", topics = []string{"events"}},
		{member_id = "c", topics = []string{"events"}},
	}
	topics := []Topic_Partitions {
		{topic = "events", partitions = []i32{0, 1, 2, 3, 4, 5}},
	}
	out := assign_range(members, topics)
	defer {
		for i in 0 ..< len(out) do assignment_destroy(&out[i])
		delete(out)
	}

	testing.expect(t, len(out) == 3, "out length")
	for i in 0 ..< 3 {
		testing.expectf(t, len(out[i].topics) == 1 && len(out[i].topics[0].partitions) == 2,
			"member %d has wrong shape: %v", i, out[i])
	}
	testing.expect(t, slice.equal(out[0].topics[0].partitions, []i32{0, 1}), "a")
	testing.expect(t, slice.equal(out[1].topics[0].partitions, []i32{2, 3}), "b")
	testing.expect(t, slice.equal(out[2].topics[0].partitions, []i32{4, 5}), "c")
}

@(test)
test_assign_range_uneven_distributes_extras :: proc(t: ^testing.T) {
	// 7 partitions, 3 members: first member gets 3, others get 2.
	members := []Group_Member_Topics {
		{member_id = "a", topics = []string{"events"}},
		{member_id = "b", topics = []string{"events"}},
		{member_id = "c", topics = []string{"events"}},
	}
	topics := []Topic_Partitions {
		{topic = "events", partitions = []i32{0, 1, 2, 3, 4, 5, 6}},
	}
	out := assign_range(members, topics)
	defer {
		for i in 0 ..< len(out) do assignment_destroy(&out[i])
		delete(out)
	}
	testing.expect(t, slice.equal(out[0].topics[0].partitions, []i32{0, 1, 2}), "extras to first")
	testing.expect(t, slice.equal(out[1].topics[0].partitions, []i32{3, 4}), "b")
	testing.expect(t, slice.equal(out[2].topics[0].partitions, []i32{5, 6}), "c")
}

@(test)
test_assign_range_partial_subscription :: proc(t: ^testing.T) {
	// Only members "a" and "c" subscribe to "events"; "b" is excluded.
	members := []Group_Member_Topics {
		{member_id = "a", topics = []string{"events"}},
		{member_id = "b", topics = []string{"alerts"}},
		{member_id = "c", topics = []string{"events"}},
	}
	topics := []Topic_Partitions {
		{topic = "events", partitions = []i32{0, 1, 2, 3}},
	}
	out := assign_range(members, topics)
	defer {
		for i in 0 ..< len(out) do assignment_destroy(&out[i])
		delete(out)
	}
	testing.expect(t, slice.equal(out[0].topics[0].partitions, []i32{0, 1}), "a gets first half")
	testing.expect(t, len(out[1].topics) == 0, "b has no assignment")
	testing.expect(t, slice.equal(out[2].topics[0].partitions, []i32{2, 3}), "c gets second half")
}

@(test)
test_assign_round_robin_distributes_evenly :: proc(t: ^testing.T) {
	// Two topics with 4 partitions each, three members all subscribed to
	// both topics. Round-robin should deal one partition at a time across
	// members so each gets roughly the same total count.
	members := []Group_Member_Topics {
		{member_id = "a", topics = []string{"t1", "t2"}},
		{member_id = "b", topics = []string{"t1", "t2"}},
		{member_id = "c", topics = []string{"t1", "t2"}},
	}
	topics := []Topic_Partitions {
		{topic = "t1", partitions = []i32{0, 1, 2, 3}},
		{topic = "t2", partitions = []i32{0, 1, 2, 3}},
	}
	out := assign_round_robin(members, topics)
	defer {
		for i in 0 ..< len(out) do assignment_destroy(&out[i])
		delete(out)
	}

	total := 0
	for &a in out {
		for &top in a.topics {
			total += len(top.partitions)
		}
	}
	testing.expectf(t, total == 8, "total partitions assigned: %d", total)

	// Two members should hold three partitions; one should hold two
	// (8 partitions / 3 members = 2 each + 2 extras).
	counts := [3]int{}
	for i in 0 ..< 3 {
		c := 0
		for &top in out[i].topics {
			c += len(top.partitions)
		}
		counts[i] = c
	}
	testing.expectf(t, counts[0] >= 2 && counts[1] >= 2 && counts[2] >= 2,
		"every member should hold >=2 partitions, got %v", counts)
}

@(test)
test_assign_round_robin_skips_non_subscribers :: proc(t: ^testing.T) {
	// Only members "a" and "c" subscribe to t1; b only to t2.
	members := []Group_Member_Topics {
		{member_id = "a", topics = []string{"t1"}},
		{member_id = "b", topics = []string{"t2"}},
		{member_id = "c", topics = []string{"t1"}},
	}
	topics := []Topic_Partitions {
		{topic = "t1", partitions = []i32{0, 1, 2, 3}},
	}
	out := assign_round_robin(members, topics)
	defer {
		for i in 0 ..< len(out) do assignment_destroy(&out[i])
		delete(out)
	}
	// b should get no partitions of t1.
	for &top in out[1].topics {
		if top.topic == "t1" {
			testing.expectf(t, false, "b should not receive t1 partitions: %v", top.partitions)
		}
	}
}
