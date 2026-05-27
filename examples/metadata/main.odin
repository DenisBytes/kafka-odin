// metadata prints the cluster topology and the partition layout of any
// topics passed on the command line.
// Usage: metadata [broker-address] [topic ...]
package main

import "core:fmt"
import "core:os"

import kafka "../../kafka"

main :: proc() {
	addr := "localhost:9092"
	topics: []string
	if len(os.args) > 1 {
		addr = os.args[1]
	}
	if len(os.args) > 2 {
		topics = os.args[2:]
	}

	conn, derr := kafka.dial(addr)
	if derr != .None {
		fmt.eprintfln("dial %s: %v", addr, derr)
		os.exit(1)
	}
	defer kafka.conn_close(conn)

	resp, err := kafka.conn_metadata(conn, topics)
	defer kafka.metadata_response_destroy(&resp)
	if err != nil {
		fmt.eprintfln("conn_metadata: %v", err)
		os.exit(1)
	}

	fmt.printfln("brokers (%d):", len(resp.brokers))
	for b in resp.brokers {
		fmt.printfln("  %4d  %s:%d  rack=%s", b.node_id, b.host, b.port, b.rack)
	}

	fmt.printfln("controller: %d", resp.controller_id)

	for t in resp.topics {
		fmt.printfln("topic %q  (%d partitions, error=%d):", t.name, len(t.partitions), t.error_code)
		for p in t.partitions {
			fmt.printfln("  p%-3d  leader=%-3d  replicas=%v  isr=%v", p.partition_index, p.leader_id, p.replica_nodes, p.isr_nodes)
		}
	}
}
