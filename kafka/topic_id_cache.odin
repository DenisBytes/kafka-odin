package kafka

import "core:mem"
import "core:sync"

// Topic_Id_Cache maps topic names to their broker-assigned UUIDs
// (KIP-516). The cache is populated from Metadata responses; the
// Reader consults it when picking a Fetch wire version, switching to
// Fetch v13+ (which sends the request keyed on topic_id rather than
// topic name) once a UUID is known.
//
// The cache is safe for concurrent reads and writes; it is meant to
// be shared across every Conn / Writer / Reader / Consumer a single
// process owns.
Topic_Id_Cache :: struct {
	mu:        sync.Mutex,
	by_name:   map[string][16]u8,
	allocator: mem.Allocator,
}

// topic_id_cache_make constructs an empty cache.
topic_id_cache_make :: proc(allocator := context.allocator) -> ^Topic_Id_Cache {
	c := new(Topic_Id_Cache, allocator)
	c.allocator = allocator
	c.by_name = make(map[string][16]u8, 0, allocator)
	return c
}

// topic_id_cache_destroy releases every owned key string and the
// backing map.
topic_id_cache_destroy :: proc(c: ^Topic_Id_Cache) {
	if c == nil {
		return
	}
	for k, _ in c.by_name {
		delete(k, c.allocator)
	}
	delete(c.by_name)
	free(c, c.allocator)
}

// topic_id_cache_put records the (name, id) pair. The id is ignored
// when zero-valued (the protocol's "unset" sentinel) so calls with a
// pre-v10 Metadata response do not pollute the cache.
topic_id_cache_put :: proc(c: ^Topic_Id_Cache, name: string, id: [16]u8) {
	if c == nil {
		return
	}
	zero: [16]u8
	if id == zero {
		return
	}
	sync.lock(&c.mu)
	defer sync.unlock(&c.mu)
	for existing_name in c.by_name {
		if existing_name == name {
			c.by_name[existing_name] = id
			return
		}
	}
	owned := make([]u8, len(name), c.allocator)
	copy(owned, transmute([]u8)name)
	c.by_name[string(owned)] = id
}

// topic_id_cache_get looks up the topic's UUID. The second return is
// false when the cache has no entry for name; callers that need a
// stable id should issue a Metadata round-trip first to populate it.
topic_id_cache_get :: proc(c: ^Topic_Id_Cache, name: string) -> (id: [16]u8, ok: bool) {
	if c == nil {
		return
	}
	sync.lock(&c.mu)
	defer sync.unlock(&c.mu)
	for k, v in c.by_name {
		if k == name {
			return v, true
		}
	}
	return
}

// topic_id_cache_absorb iterates a Metadata_Response and records every
// (name, id) pair it carries. Convenience wrapper for callers that
// already have a decoded response and want to populate the cache in
// one call.
topic_id_cache_absorb :: proc(c: ^Topic_Id_Cache, resp: ^Metadata_Response) {
	if c == nil || resp == nil {
		return
	}
	for &t in resp.topics {
		topic_id_cache_put(c, t.name, t.topic_id)
	}
}
