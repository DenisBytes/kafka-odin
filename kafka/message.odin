package kafka

import "core:time"

import proto "../protocol"

// Header is a key/value pair representing a single Kafka record header.
Header :: proto.Header

// Message is a data structure representing a Kafka message.
//
// On a Reader, Topic, Partition, Offset, HighWaterMark, Key, Value, Headers
// and Time are all populated by the underlying fetch response.
//
// On a Writer, Topic may be left empty when the writer itself is configured
// with a topic; otherwise it must be set on every Message. Partition is
// read-only and MUST NOT be set when writing messages: the writer's
// balancer assigns it. Time is auto-populated to the current wall clock
// time at write if left zero.
Message :: struct {
	// Topic indicates which topic this message was consumed from via Reader.
	//
	// When being used with Writer, this can be used to configure the topic
	// if not already specified on the writer itself.
	topic: string,

	// Partition is read-only and MUST NOT be set when writing messages.
	partition: int,

	// Offset is the message's position in the partition. Populated on read.
	offset: i64,

	// HighWaterMark is the offset of the last committed message in the
	// partition at the time of the fetch. Populated on read.
	high_water_mark: i64,

	// Key is the optional partitioning key.
	key: []u8,

	// Value is the message payload.
	value: []u8,

	// Headers is the list of arbitrary user-defined headers attached to the
	// message.
	headers: []Header,

	// Time is the message timestamp. If left zero at write time it is
	// populated to the current wall clock; on read it carries the broker's
	// stored timestamp.
	time: time.Time,
}
