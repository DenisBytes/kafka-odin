// consumer-group joins a Kafka consumer group, accepts whatever
// partition assignment the coordinator (or our own range assigner if
// we end up as leader) hands back, and prints it.
// Usage: consumer-group [broker-address] [group-id] [topic ...]
package main

import "core:fmt"
import "core:os"

import kafka "../../kafka"

main :: proc() {
	addr     := "localhost:9092"
	group_id := "kafka-odin-example"
	topics: []string = []string{"events"}
	if len(os.args) > 1 do addr     = os.args[1]
	if len(os.args) > 2 do group_id = os.args[2]
	if len(os.args) > 3 do topics   = os.args[3:]

	conn, derr := kafka.dial(addr)
	if derr != .None {
		fmt.eprintfln("dial %s: %v", addr, derr)
		os.exit(1)
	}
	defer kafka.conn_close(conn)

	// Resolve and reconnect to the group coordinator. For most brokers
	// any node will accept the group-protocol RPCs but the broker the
	// FindCoordinator response names is the strictly correct one.
	coord, ferr := kafka.conn_find_coordinator(conn, group_id)
	defer kafka.coordinator_destroy(&coord)
	if ferr != nil {
		fmt.eprintfln("find_coordinator: %v", ferr)
		os.exit(1)
	}
	fmt.printfln("coordinator: node=%d %s:%d", coord.node_id, coord.host, coord.port)

	cg := kafka.consumer_group_make(conn, group_id, topics)
	defer kafka.consumer_group_destroy(cg)

	if err := kafka.consumer_group_join(cg); err != nil {
		fmt.eprintfln("join: %v", err)
		os.exit(1)
	}
	fmt.printfln("joined: member_id=%s generation=%d leader=%s",
		cg.member_id, cg.generation_id, cg.leader_id)

	if cg.member_id == cg.leader_id {
		if err := kafka.consumer_group_lead(cg); err != nil {
			fmt.eprintfln("lead: %v", err)
			os.exit(1)
		}
	} else {
		if err := kafka.consumer_group_sync(cg); err != nil {
			fmt.eprintfln("sync: %v", err)
			os.exit(1)
		}
	}

	fmt.printfln("assignment (%d topics):", len(cg.assignment.topics))
	for &t in cg.assignment.topics {
		fmt.printfln("  %s -> partitions=%v", t.topic, t.partitions)
	}

	// Tell the broker we're going away cleanly so it can rebalance
	// without waiting for the session timeout.
	if err := kafka.consumer_group_leave(cg); err != nil {
		fmt.eprintfln("leave: %v", err)
	}
}
