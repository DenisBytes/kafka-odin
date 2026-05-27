package kafka

import "core:hash"
import "core:math/rand"

// MURMUR2_SEED is the seed Apache Kafka's Java client passes to murmur2
// when partitioning. Mirroring this value is what gives kafka-odin's
// Murmur2 balancer wire-compatible behavior with messages produced by
// the Java client.
MURMUR2_SEED :: u32(0x9747b28c)

// murmur2 is a port of Apache Kafka's Java implementation of MurmurHash2.
// It mirrors upstream's murmur2() in balancer.go, which in turn mirrors
// https://github.com/apache/kafka/blob/1.0/clients/src/main/java/org/apache/kafka/common/utils/Utils.java#L353
// The fixed seed is what lets a kafka-odin producer and a Java producer
// agree on which partition holds a given key.
murmur2 :: proc(data: []u8) -> u32 {
	M :: u32(0x5bd1e995)
	R :: u32(24)

	length := len(data)
	h := MURMUR2_SEED ~ u32(length)
	length4 := length / 4

	for i in 0 ..< length4 {
		i4 := i * 4
		k := u32(data[i4 + 0]) & 0xff
		k |= (u32(data[i4 + 1]) & 0xff) << 8
		k |= (u32(data[i4 + 2]) & 0xff) << 16
		k |= (u32(data[i4 + 3]) & 0xff) << 24
		k *= M
		k ~= k >> R
		k *= M
		h *= M
		h ~= k
	}

	extra := length % 4
	base := length & (~int(3))
	if extra >= 3 {
		h ~= (u32(data[base + 2]) & 0xff) << 16
	}
	if extra >= 2 {
		h ~= (u32(data[base + 1]) & 0xff) << 8
	}
	if extra >= 1 {
		h ~= u32(data[base]) & 0xff
		h *= M
	}

	h ~= h >> 13
	h *= M
	h ~= h >> 15

	return h
}

// Murmur2 is the Apache-Kafka-compatible hash partitioner. It hashes the
// message key with murmur2 and routes to partitions[(hash & 0x7fffffff) %
// len(partitions)]. Messages with a nil key are routed at random when
// consistent is false; when consistent is true, a nil key is hashed as an
// empty byte slice and lands deterministically on a fixed partition.
//
// The high-bit mask matches the Java implementation, which interprets the
// hash as a signed 32-bit value and takes its absolute value. Mirroring
// the mask is what lets a kafka-odin producer interoperate with a Java
// consumer that expects the same partition assignment.
Murmur2 :: struct {
	consistent: bool,
}

// murmur2_balance hashes msg.key with murmur2 and picks the partition
// at (hash & 0x7fffffff) % len(partitions). A nil key falls back to a
// random partition unless m.consistent is true.
murmur2_balance :: proc(state: rawptr, msg: ^Message, partitions: []i32) -> i32 {
	m := (^Murmur2)(state)
	if msg.key == nil && !m.consistent {
		return partitions[rand.int_max(len(partitions))]
	}
	idx := int((murmur2(msg.key) & 0x7fffffff)) % len(partitions)
	return partitions[idx]
}

// murmur2_to_balancer wraps a Murmur2 into the generic Balancer interface.
murmur2_to_balancer :: proc(m: ^Murmur2) -> Balancer {
	return Balancer{state = rawptr(m), balance = murmur2_balance}
}

// Crc32 is the CRC32-IEEE hash partitioner. It mirrors upstream's
// CRC32Balancer and was the historical default for Sarama producers.
// Messages with a nil key are routed at random when consistent is false.
Crc32 :: struct {
	consistent: bool,
}

// crc32_balance hashes msg.key with CRC32-IEEE and picks the partition at
// (hash) % len(partitions). A nil or empty key falls back to a random
// partition unless c.consistent is true.
crc32_balance :: proc(state: rawptr, msg: ^Message, partitions: []i32) -> i32 {
	c := (^Crc32)(state)
	if len(msg.key) == 0 && !c.consistent {
		return partitions[rand.int_max(len(partitions))]
	}
	idx := int(hash.crc32(msg.key)) % len(partitions)
	if idx < 0 {
		idx += len(partitions)
	}
	return partitions[idx]
}

// crc32_to_balancer wraps a Crc32 into the generic Balancer interface.
crc32_to_balancer :: proc(c: ^Crc32) -> Balancer {
	return Balancer{state = rawptr(c), balance = crc32_balance}
}
