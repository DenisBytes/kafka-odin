package kafka

import "core:testing"

import proto "../protocol"

@(test)
test_consumer_read_message_no_readers :: proc(t: ^testing.T) {
	// A Consumer that never called consumer_start has no Readers and
	// must report No_Messages, never panic.
	cg := consumer_group_make(nil, "g", []string{"events"})
	c := new(Consumer)
	defer free(c)
	c.cg = cg
	c.allocator = context.allocator
	defer consumer_group_destroy(cg)

	_, err := consumer_read_message(c)
	switch e in err {
	case Reader_Error:
		testing.expect(t, e == .No_Messages, "expected No_Messages")
	case Error, Net_Error, proto.Wire_Error:
		testing.expectf(t, false, "got %v", err)
	}
}
