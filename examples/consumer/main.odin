// consumer reads up to 50 messages from a single (topic, partition)
// starting at offset 0.
// Usage: consumer [broker-address] [topic] [partition]
package main

import "core:fmt"
import "core:os"
import "core:strconv"

import kafka "../../kafka"

main :: proc() {
	addr      := "localhost:9092"
	topic     := "events"
	partition := i32(0)
	if len(os.args) > 1 do addr = os.args[1]
	if len(os.args) > 2 do topic = os.args[2]
	if len(os.args) > 3 {
		if n, ok := strconv.parse_int(os.args[3]); ok {
			partition = i32(n)
		}
	}

	conn, derr := kafka.dial(addr)
	if derr != .None {
		fmt.eprintfln("dial: %v", derr)
		os.exit(1)
	}
	defer kafka.conn_close(conn)

	r := kafka.reader_make(conn, topic, partition, 0)
	defer kafka.reader_destroy(r)

	for i in 0 ..< 50 {
		msg, err := kafka.reader_read_message(r)
		if err != nil {
			if e, ok := err.(kafka.Reader_Error); ok && e == .No_Messages {
				break
			}
			fmt.eprintfln("reader_read_message: %v", err)
			os.exit(1)
		}
		fmt.printfln("%d/%d  offset=%d  key=%s  value=%s", i + 1, 50, msg.offset, msg.key, msg.value)
	}
}
