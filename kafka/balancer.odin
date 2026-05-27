package kafka

import "core:hash"
import "core:sync"

// Balancer is the interface used by Writer to choose a partition for each
// message it produces. A Balancer carries its own state (for example a
// round-robin counter) and exposes a single procedure that, given a message
// and the set of currently available partitions, returns the partition the
// message should be sent to.
//
// Implementations must be safe for concurrent use; a Writer may call
// balance from multiple goroutines.
Balancer :: struct {
	state:   rawptr,
	balance: proc(state: rawptr, msg: ^Message, partitions: []i32) -> i32,
}

// balancer_balance invokes the balancer's balance procedure. It exists as
// a thin convenience so call sites do not have to spell out the state
// argument every time.
balancer_balance :: proc(b: ^Balancer, msg: ^Message, partitions: []i32) -> i32 {
	if len(partitions) == 0 {
		return 0
	}
	return b.balance(b.state, msg, partitions)
}

// Round_Robin distributes messages across partitions in order, advancing
// by one partition per call. When Chunk_Size is greater than one, the same
// partition is selected for that many consecutive messages before moving
// on, mirroring upstream's batching mode.
Round_Robin :: struct {
	mu:         sync.Mutex,
	counter:    u32,
	chunk_size: int,
}

// round_robin_balance picks the next partition in the round. Counter
// advances by one each call; partitions[counter % len(partitions)] is
// returned, with chunk_size acting as a divisor so the same partition
// stays selected for chunk_size successive calls when set.
round_robin_balance :: proc(state: rawptr, _: ^Message, partitions: []i32) -> i32 {
	rr := (^Round_Robin)(state)
	sync.lock(&rr.mu)
	defer sync.unlock(&rr.mu)
	cs := rr.chunk_size
	if cs <= 0 {
		cs = 1
	}
	idx := int(rr.counter / u32(cs)) % len(partitions)
	rr.counter += 1
	return partitions[idx]
}

// round_robin_to_balancer wraps a Round_Robin into the generic Balancer
// interface so it can be handed to a Writer.
round_robin_to_balancer :: proc(rr: ^Round_Robin) -> Balancer {
	return Balancer{state = rawptr(rr), balance = round_robin_balance}
}

// Hash is a partition-by-key balancer. It hashes the message key with
// FNV-1a and returns partitions[hash % len(partitions)]; messages with a
// nil key fall through to an embedded Round_Robin so the writer still
// makes progress when keys are missing.
//
// Hash is the default balancer in upstream's kafka-go writer because it
// gives "same key always lands on the same partition" semantics required
// by stateful consumers.
Hash :: struct {
	rr: Round_Robin,
}

// hash_balance hashes msg.key with FNV-1a and picks the partition at
// (hash % len(partitions)). When msg.key is nil the Hash balancer falls
// back to its embedded Round_Robin so the writer still makes progress.
hash_balance :: proc(state: rawptr, msg: ^Message, partitions: []i32) -> i32 {
	h := (^Hash)(state)
	if msg.key == nil {
		return round_robin_balance(rawptr(&h.rr), msg, partitions)
	}
	sum := hash.fnv32a(msg.key)
	idx := int(sum) % len(partitions)
	if idx < 0 {
		idx += len(partitions)
	}
	return partitions[idx]
}

// hash_to_balancer wraps a Hash into the generic Balancer interface.
hash_to_balancer :: proc(h: ^Hash) -> Balancer {
	return Balancer{state = rawptr(h), balance = hash_balance}
}
