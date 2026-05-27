package kafka

import "core:slice"
import "core:strings"

// Group_Member_Topics is the input to a group-level partition assigner:
// for one group member, the topics it has subscribed to. The leader
// passes a slice of these (one per member, sorted by member_id) and
// gets back a per-member Assignment.
Group_Member_Topics :: struct {
	member_id: string,
	topics:    []string,
}

// Topic_Partitions is the discovered partition layout the rebalance
// leader uses as the second input to a group assigner.
Topic_Partitions :: struct {
	topic:      string,
	partitions: []i32,
}

// assign_range computes a range-style partition assignment: for each
// topic, members that subscribed to it receive contiguous partition
// ranges sorted by partition id, in member-id-sorted order. This is
// the default assigner Apache Kafka brokers expect when a group
// negotiates the "range" protocol via JoinGroup.
//
// The returned slice is indexed in the same order as members; each
// entry's topics slice is allocated in the supplied allocator. Call
// assignment_destroy on every entry before discarding the result.
assign_range :: proc(
	members: []Group_Member_Topics,
	topics: []Topic_Partitions,
	allocator := context.allocator,
) -> []Assignment {
	out := make([]Assignment, len(members), allocator)
	if len(members) == 0 || len(topics) == 0 {
		return out
	}

	// Track per-member topic builders so we can populate each Assignment
	// in a single pass over the (topic × subscribed-member) cross.
	builders := make([][dynamic]Assignment_Topic, len(members), context.temp_allocator)
	for i in 0 ..< len(members) {
		builders[i] = make([dynamic]Assignment_Topic, context.temp_allocator)
	}

	for &tp in topics {
		// Subscribers of this topic, in the order they appear in members
		// (callers pass members sorted by member_id).
		subscribers := make([dynamic]int, context.temp_allocator)
		defer delete(subscribers)
		for &m, idx in members {
			if slice.contains(m.topics, tp.topic) {
				append(&subscribers, idx)
			}
		}
		if len(subscribers) == 0 {
			continue
		}
		// Range split.
		parts := tp.partitions
		num   := len(parts)
		nm    := len(subscribers)
		base  := num / nm
		extra := num % nm
		cursor := 0
		for sub_pos in 0 ..< nm {
			count := base
			if sub_pos < extra {
				count += 1
			}
			if count == 0 {
				continue
			}
			slice_copy := make([]i32, count, allocator)
			copy(slice_copy, parts[cursor:cursor + count])
			cursor += count

			topic_copy := make([]u8, len(tp.topic), allocator)
			copy(topic_copy, transmute([]u8)tp.topic)

			append(&builders[subscribers[sub_pos]], Assignment_Topic {
				topic      = string(topic_copy),
				partitions = slice_copy,
			})
		}
	}

	for i in 0 ..< len(members) {
		topics_slice := make([]Assignment_Topic, len(builders[i]), allocator)
		copy(topics_slice, builders[i][:])
		out[i].topics = topics_slice
	}
	return out
}

// assign_round_robin computes a round-robin partition assignment: every
// (topic, partition) pair across the cluster is sorted in
// (topic, partition_id) order, then dealt one at a time to members in
// sorted member-id order. A member that has not subscribed to a topic
// is skipped when partitions of that topic come up.
//
// Round-robin is the right default when members all subscribe to the
// same set of topics and operators want even partition counts per
// member; range concentrates each topic's partitions on a few members,
// which is preferable when consumers care about co-location within a
// single topic.
assign_round_robin :: proc(
	members: []Group_Member_Topics,
	topics: []Topic_Partitions,
	allocator := context.allocator,
) -> []Assignment {
	out := make([]Assignment, len(members), allocator)
	if len(members) == 0 || len(topics) == 0 {
		return out
	}

	// Per-member builders so we can populate each Assignment in one pass.
	builders := make([]map[string][dynamic]i32, len(members), context.temp_allocator)
	for i in 0 ..< len(members) {
		builders[i] = make(map[string][dynamic]i32, 0, context.temp_allocator)
	}

	cursor := 0
	for &tp in topics {
		// Subscribers of this topic (in input order).
		subscribers := make([dynamic]int, context.temp_allocator)
		defer delete(subscribers)
		for &m, idx in members {
			if slice.contains(m.topics, tp.topic) {
				append(&subscribers, idx)
			}
		}
		if len(subscribers) == 0 {
			continue
		}
		// Deal partitions to subscribers in round-robin order, advancing
		// cursor across topics so the same member does not always pick
		// up the first partition of every topic.
		for p in tp.partitions {
			subscriber_idx := subscribers[cursor % len(subscribers)]
			cursor += 1
			topic_buf, ok := builders[subscriber_idx][tp.topic]
			if !ok {
				topic_buf = make([dynamic]i32, context.temp_allocator)
			}
			append(&topic_buf, p)
			builders[subscriber_idx][tp.topic] = topic_buf
		}
	}

	for i in 0 ..< len(members) {
		topics_dyn := make([dynamic]Assignment_Topic, context.temp_allocator)
		for topic_name, parts in builders[i] {
			topic_copy := strings.clone(topic_name, allocator)
			parts_copy := make([]i32, len(parts), allocator)
			copy(parts_copy, parts[:])
			append(&topics_dyn, Assignment_Topic{topic = topic_copy, partitions = parts_copy})
		}
		out[i].topics = make([]Assignment_Topic, len(topics_dyn), allocator)
		copy(out[i].topics, topics_dyn[:])
	}
	return out
}
