package kafka

import "core:testing"

@(test)
test_topic_id_cache_roundtrip :: proc(t: ^testing.T) {
	c := topic_id_cache_make()
	defer topic_id_cache_destroy(c)

	id := [16]u8{0x01, 0x02, 0x03, 0x04, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xCA, 0xFE}
	topic_id_cache_put(c, "events", id)

	got, ok := topic_id_cache_get(c, "events")
	testing.expect(t, ok, "should find events")
	testing.expectf(t, got == id, "got %v, want %v", got, id)

	_, missing_ok := topic_id_cache_get(c, "ghost")
	testing.expect(t, !missing_ok, "ghost should miss")
}

@(test)
test_topic_id_cache_ignores_zero_id :: proc(t: ^testing.T) {
	// A zero UUID is the protocol's "unset" sentinel; the cache must
	// not record it so a stale absorb of a pre-v10 Metadata response
	// does not poison subsequent lookups.
	c := topic_id_cache_make()
	defer topic_id_cache_destroy(c)

	topic_id_cache_put(c, "events", [16]u8{})
	_, ok := topic_id_cache_get(c, "events")
	testing.expect(t, !ok, "zero id should not have been recorded")
}

@(test)
test_topic_id_cache_absorb :: proc(t: ^testing.T) {
	c := topic_id_cache_make()
	defer topic_id_cache_destroy(c)

	resp := Metadata_Response {
		topics = []Metadata_Topic {
			{name = "events", topic_id = [16]u8{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
			{name = "alerts", topic_id = [16]u8{}},   // zero, should be skipped
		},
	}
	topic_id_cache_absorb(c, &resp)

	_, ev_ok := topic_id_cache_get(c, "events")
	testing.expect(t, ev_ok, "events should be cached")
	_, al_ok := topic_id_cache_get(c, "alerts")
	testing.expect(t, !al_ok, "alerts (zero id) should not be cached")
}
