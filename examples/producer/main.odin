// producer publishes a handful of messages to a topic.
// Usage: producer [broker-address] [topic] [partition-count]
// (defaults: localhost:9092, events, 1)
package main

import "core:fmt"
import "core:os"
import "core:strconv"

import kafka "../../kafka"

main :: proc() {
	addr   := "localhost:9092"
	topic  := "events"
	pcount := i32(1)
	if len(os.args) > 1 do addr = os.args[1]
	if len(os.args) > 2 do topic = os.args[2]
	if len(os.args) > 3 {
		if n, ok := strconv.parse_int(os.args[3]); ok {
			pcount = i32(n)
		}
	}

	conn, derr := kafka.dial(addr)
	if derr != .None {
		fmt.eprintfln("dial: %v", derr)
		os.exit(1)
	}
	defer kafka.conn_close(conn)

	w := kafka.writer_make(conn, topic, pcount)
	defer kafka.writer_destroy(w)

	msgs := []kafka.Message {
		{key = transmute([]u8)string("k1"), value = transmute([]u8)string("hello")},
		{key = transmute([]u8)string("k2"), value = transmute([]u8)string("world")},
		{key = transmute([]u8)string("k3"), value = transmute([]u8)string("from kafka-odin")},
	}
	if err := kafka.writer_write_messages(w, msgs); err != nil {
		fmt.eprintfln("writer_write_messages: %v", err)
		os.exit(1)
	}
	fmt.printfln("produced %d messages to topic %q", len(msgs), topic)
}
