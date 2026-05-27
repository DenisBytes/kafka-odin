// api-versions prints the request versions a Kafka broker supports.
// Usage: api-versions [broker-address]    (default localhost:9092)
package main

import "core:fmt"
import "core:os"

import kafka "../../kafka"
import proto "../../protocol"

main :: proc() {
	addr := "localhost:9092"
	if len(os.args) > 1 {
		addr = os.args[1]
	}

	conn, derr := kafka.dial(addr)
	if derr != .None {
		fmt.eprintfln("dial %s: %v", addr, derr)
		os.exit(1)
	}
	defer kafka.conn_close(conn)

	versions, err := kafka.conn_api_versions(conn)
	defer delete(versions)
	if err != nil {
		fmt.eprintfln("conn_api_versions: %v", err)
		os.exit(1)
	}

	fmt.printfln("broker %s supports %d APIs:", addr, len(versions))
	for v in versions {
		name := proto.api_key_name(v.api_key, context.temp_allocator)
		fmt.printfln("  %-25s min=v%d max=v%d", name, v.min_version, v.max_version)
	}
}
