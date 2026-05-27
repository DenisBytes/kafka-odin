package kafka

import proto "../protocol"

// CONSUMER_PROTOCOL_TYPE is the protocol_type string a Kafka consumer
// group advertises to its coordinator. Members of a "consumer" group
// exchange Subscription/Assignment payloads in the format encoded by
// the helpers below; alternative protocol types (e.g. "connect" for
// Kafka Connect) use their own payload formats.
CONSUMER_PROTOCOL_TYPE :: "consumer"

// CONSUMER_PROTOCOL_RANGE is the wire name of the range partition
// assigner: partitions are assigned in contiguous ranges, sorted by
// partition id.
CONSUMER_PROTOCOL_RANGE :: "range"

// CONSUMER_PROTOCOL_ROUND_ROBIN is the wire name of the round-robin
// partition assigner: partitions are distributed one at a time across
// members in sorted member-id order.
CONSUMER_PROTOCOL_ROUND_ROBIN :: "roundrobin"

// CONSUMER_PROTOCOL_VERSION is the version field encoded into every
// Subscription and Assignment payload. v0 is the format every broker
// supports; v1 adds a per-member owned-partitions list used by the
// sticky and cooperative-sticky assigners. We only emit v0 for now.
CONSUMER_PROTOCOL_VERSION :: i16(0)

// Subscription is the consumer-side payload submitted as the metadata
// field of each JoinGroup.Request_Protocol. The rebalance leader sees
// every member's Subscription and uses them to compute an Assignment.
Subscription :: struct {
	topics:    []string,
	user_data: []u8,
}

// encode_subscription serializes sub into a fresh byte slice using the
// supplied allocator. The returned slice is owned by the caller and
// becomes the metadata field of a JoinGroup Request_Protocol entry.
encode_subscription :: proc(sub: ^Subscription, allocator := context.allocator) -> (encoded: []u8, err: proto.Wire_Error) {
	w := proto.wire_writer_make(allocator)
	defer proto.wire_writer_destroy(&w)

	proto.write_i16(&w, CONSUMER_PROTOCOL_VERSION)
	proto.write_array_len(&w, len(sub.topics)) or_return
	for s in sub.topics {
		proto.write_string(&w, s) or_return
	}
	proto.write_bytes(&w, sub.user_data, sub.user_data == nil) or_return

	src := proto.wire_writer_bytes(&w)
	encoded = make([]u8, len(src), allocator)
	copy(encoded, src)
	return
}

// decode_subscription reads a Subscription payload from raw bytes.
// The returned Subscription owns its topics slice and the strings it
// references; call subscription_destroy to release them.
decode_subscription :: proc(buf: []u8, allocator := context.allocator) -> (sub: Subscription, err: proto.Wire_Error) {
	sub, err = decode_subscription_internal(buf, allocator)
	if err != .None {
		subscription_destroy(&sub, allocator)
		sub = {}
	}
	return
}

@(private)
decode_subscription_internal :: proc(buf: []u8, allocator := context.allocator) -> (sub: Subscription, err: proto.Wire_Error) {
	r := proto.wire_reader_make(buf)
	_ = proto.read_i16(&r) or_return // version
	n, _ := proto.read_array_len(&r) or_return
	if n > 0 {
		sub.topics = make([]string, int(n), allocator)
		for i in 0 ..< int(n) {
			s, _ := proto.read_string_clone(&r, allocator) or_return
			sub.topics[i] = s
		}
	}
	ud, _ := proto.read_bytes_clone(&r, allocator) or_return
	sub.user_data = ud
	return
}

// subscription_destroy releases every string and slice the
// Subscription owns. Safe to call on a partially-populated struct.
subscription_destroy :: proc(sub: ^Subscription, allocator := context.allocator) {
	for s in sub.topics {
		if len(s) > 0 do delete(s, allocator)
	}
	delete(sub.topics, allocator)
	sub.topics = nil
	if sub.user_data != nil do delete(sub.user_data, allocator)
	sub.user_data = nil
}

// Assignment_Topic carries the partitions of one topic the
// coordinator has handed to a member through SyncGroup.
Assignment_Topic :: struct {
	topic:      string,
	partitions: []i32,
}

// Assignment is the broker-routed payload SyncGroup delivers to each
// member: the topic-partitions the member is responsible for fetching.
Assignment :: struct {
	topics:    []Assignment_Topic,
	user_data: []u8,
}

// encode_assignment serializes a into a fresh byte slice using the
// supplied allocator. The rebalance leader computes one Assignment per
// member and submits them as SyncGroup Request_Assignment entries.
encode_assignment :: proc(a: ^Assignment, allocator := context.allocator) -> (encoded: []u8, err: proto.Wire_Error) {
	w := proto.wire_writer_make(allocator)
	defer proto.wire_writer_destroy(&w)

	proto.write_i16(&w, CONSUMER_PROTOCOL_VERSION)
	proto.write_array_len(&w, len(a.topics)) or_return
	for &t in a.topics {
		proto.write_string(&w, t.topic) or_return
		proto.write_array_len(&w, len(t.partitions)) or_return
		for p in t.partitions {
			proto.write_i32(&w, p)
		}
	}
	proto.write_bytes(&w, a.user_data, a.user_data == nil) or_return

	src := proto.wire_writer_bytes(&w)
	encoded = make([]u8, len(src), allocator)
	copy(encoded, src)
	return
}

// decode_assignment reads an Assignment payload. The returned struct
// owns its strings and slices; release with assignment_destroy.
decode_assignment :: proc(buf: []u8, allocator := context.allocator) -> (a: Assignment, err: proto.Wire_Error) {
	a, err = decode_assignment_internal(buf, allocator)
	if err != .None {
		assignment_destroy(&a, allocator)
		a = {}
	}
	return
}

@(private)
decode_assignment_internal :: proc(buf: []u8, allocator := context.allocator) -> (a: Assignment, err: proto.Wire_Error) {
	r := proto.wire_reader_make(buf)
	_ = proto.read_i16(&r) or_return
	n, _ := proto.read_array_len(&r) or_return
	if n > 0 {
		a.topics = make([]Assignment_Topic, int(n), allocator)
		for i in 0 ..< int(n) {
			name, _ := proto.read_string_clone(&r, allocator) or_return
			a.topics[i].topic = name
			pn, _ := proto.read_array_len(&r) or_return
			if pn > 0 {
				a.topics[i].partitions = make([]i32, int(pn), allocator)
				for j in 0 ..< int(pn) {
					a.topics[i].partitions[j] = proto.read_i32(&r) or_return
				}
			}
		}
	}
	ud, _ := proto.read_bytes_clone(&r, allocator) or_return
	a.user_data = ud
	return
}

assignment_destroy :: proc(a: ^Assignment, allocator := context.allocator) {
	for &t in a.topics {
		if len(t.topic) > 0 do delete(t.topic, allocator)
		delete(t.partitions, allocator)
	}
	delete(a.topics, allocator)
	a.topics = nil
	if a.user_data != nil do delete(a.user_data, allocator)
	a.user_data = nil
}
