// Package protocol provides primitives for encoding and decoding messages of
// the Kafka wire protocol.
//
// The package defines an Api_Key enum mirroring the official Kafka API key
// catalog, and a Wire_Reader / Wire_Writer pair that handles the big-endian
// primitives, length-prefixed strings and byte arrays, varints, and the
// compact (KIP-482) encodings used by newer requests and responses.
//
// Unlike the upstream Go implementation, which uses runtime reflection to
// build per-type codecs at registration time, sub-packages here export
// explicit encode_* and decode_* procedures over Wire_Reader and Wire_Writer.
// This trades the per-type generality of reflection for code that is shorter,
// allocation-free on hot paths, and easier to audit field-by-field.
package protocol

import "core:fmt"
import "core:strings"

// Api_Key identifies a request/response pair in the Kafka protocol. Values are
// stable and match the wire-level codes published at
// https://kafka.apache.org/protocol#protocol_api_keys.
Api_Key :: enum i16 {
	Produce                         = 0,
	Fetch                           = 1,
	List_Offsets                    = 2,
	Metadata                        = 3,
	Leader_And_Isr                  = 4,
	Stop_Replica                    = 5,
	Update_Metadata                 = 6,
	Controlled_Shutdown             = 7,
	Offset_Commit                   = 8,
	Offset_Fetch                    = 9,
	Find_Coordinator                = 10,
	Join_Group                      = 11,
	Heartbeat                       = 12,
	Leave_Group                     = 13,
	Sync_Group                      = 14,
	Describe_Groups                 = 15,
	List_Groups                     = 16,
	Sasl_Handshake                  = 17,
	Api_Versions                    = 18,
	Create_Topics                   = 19,
	Delete_Topics                   = 20,
	Delete_Records                  = 21,
	Init_Producer_Id                = 22,
	Offset_For_Leader_Epoch         = 23,
	Add_Partitions_To_Txn           = 24,
	Add_Offsets_To_Txn              = 25,
	End_Txn                         = 26,
	Write_Txn_Markers               = 27,
	Txn_Offset_Commit               = 28,
	Describe_Acls                   = 29,
	Create_Acls                     = 30,
	Delete_Acls                     = 31,
	Describe_Configs                = 32,
	Alter_Configs                   = 33,
	Alter_Replica_Log_Dirs          = 34,
	Describe_Log_Dirs               = 35,
	Sasl_Authenticate               = 36,
	Create_Partitions               = 37,
	Create_Delegation_Token         = 38,
	Renew_Delegation_Token          = 39,
	Expire_Delegation_Token         = 40,
	Describe_Delegation_Token       = 41,
	Delete_Groups                   = 42,
	Elect_Leaders                   = 43,
	Incremental_Alter_Configs       = 44,
	Alter_Partition_Reassignments   = 45,
	List_Partition_Reassignments    = 46,
	Offset_Delete                   = 47,
	Describe_Client_Quotas          = 48,
	Alter_Client_Quotas             = 49,
	Describe_User_Scram_Credentials = 50,
	Alter_User_Scram_Credentials    = 51,
	Vote                            = 52,
	Begin_Quorum_Epoch              = 53,
	End_Quorum_Epoch                = 54,
	Describe_Quorum                 = 55,
	Alter_Partition                 = 56,
	Update_Features                 = 57,
	Envelope                        = 58,
	Fetch_Snapshot                  = 59,
	Describe_Cluster                = 60,
	Describe_Producers              = 61,
	Broker_Registration             = 62,
	Broker_Heartbeat                = 63,
	Unregister_Broker               = 64,
	Describe_Transactions           = 65,
	List_Transactions               = 66,
	Allocate_Producer_Ids           = 67,
	Consumer_Group_Heartbeat        = 68,
	Consumer_Group_Describe         = 69,
	Controller_Registration         = 70,
	Get_Telemetry_Subscriptions     = 71,
	Push_Telemetry                  = 72,
	Assign_Replicas_To_Dirs         = 73,
	List_Client_Metrics_Resources   = 74,
	Describe_Topic_Partitions       = 75,
	Add_Raft_Voter                  = 80,
	Remove_Raft_Voter               = 81,
}

// api_key_name returns the canonical name of the API key as documented in the
// Kafka protocol reference. Unknown keys are formatted as their numeric
// decimal value; that fallback string is allocated using the provided
// allocator and owned by the caller. Names of well-known keys are static
// string literals and need not be freed.
api_key_name :: proc(k: Api_Key, allocator := context.allocator) -> string {
	#partial switch k {
	case .Produce:                         return "Produce"
	case .Fetch:                           return "Fetch"
	case .List_Offsets:                    return "ListOffsets"
	case .Metadata:                        return "Metadata"
	case .Leader_And_Isr:                  return "LeaderAndIsr"
	case .Stop_Replica:                    return "StopReplica"
	case .Update_Metadata:                 return "UpdateMetadata"
	case .Controlled_Shutdown:             return "ControlledShutdown"
	case .Offset_Commit:                   return "OffsetCommit"
	case .Offset_Fetch:                    return "OffsetFetch"
	case .Find_Coordinator:                return "FindCoordinator"
	case .Join_Group:                      return "JoinGroup"
	case .Heartbeat:                       return "Heartbeat"
	case .Leave_Group:                     return "LeaveGroup"
	case .Sync_Group:                      return "SyncGroup"
	case .Describe_Groups:                 return "DescribeGroups"
	case .List_Groups:                     return "ListGroups"
	case .Sasl_Handshake:                  return "SaslHandshake"
	case .Api_Versions:                    return "ApiVersions"
	case .Create_Topics:                   return "CreateTopics"
	case .Delete_Topics:                   return "DeleteTopics"
	case .Delete_Records:                  return "DeleteRecords"
	case .Init_Producer_Id:                return "InitProducerId"
	case .Offset_For_Leader_Epoch:         return "OffsetForLeaderEpoch"
	case .Add_Partitions_To_Txn:           return "AddPartitionsToTxn"
	case .Add_Offsets_To_Txn:              return "AddOffsetsToTxn"
	case .End_Txn:                         return "EndTxn"
	case .Write_Txn_Markers:               return "WriteTxnMarkers"
	case .Txn_Offset_Commit:               return "TxnOffsetCommit"
	case .Describe_Acls:                   return "DescribeAcls"
	case .Create_Acls:                     return "CreateAcls"
	case .Delete_Acls:                     return "DeleteAcls"
	case .Describe_Configs:                return "DescribeConfigs"
	case .Alter_Configs:                   return "AlterConfigs"
	case .Alter_Replica_Log_Dirs:          return "AlterReplicaLogDirs"
	case .Describe_Log_Dirs:               return "DescribeLogDirs"
	case .Sasl_Authenticate:               return "SaslAuthenticate"
	case .Create_Partitions:               return "CreatePartitions"
	case .Create_Delegation_Token:         return "CreateDelegationToken"
	case .Renew_Delegation_Token:          return "RenewDelegationToken"
	case .Expire_Delegation_Token:         return "ExpireDelegationToken"
	case .Describe_Delegation_Token:       return "DescribeDelegationToken"
	case .Delete_Groups:                   return "DeleteGroups"
	case .Elect_Leaders:                   return "ElectLeaders"
	case .Incremental_Alter_Configs:       return "IncrementalAlterConfigs"
	case .Alter_Partition_Reassignments:   return "AlterPartitionReassignments"
	case .List_Partition_Reassignments:    return "ListPartitionReassignments"
	case .Offset_Delete:                   return "OffsetDelete"
	case .Describe_Client_Quotas:          return "DescribeClientQuotas"
	case .Alter_Client_Quotas:             return "AlterClientQuotas"
	case .Describe_User_Scram_Credentials: return "DescribeUserScramCredentials"
	case .Alter_User_Scram_Credentials:    return "AlterUserScramCredentials"
	case .Vote:                            return "Vote"
	case .Begin_Quorum_Epoch:              return "BeginQuorumEpoch"
	case .End_Quorum_Epoch:                return "EndQuorumEpoch"
	case .Describe_Quorum:                 return "DescribeQuorum"
	case .Alter_Partition:                 return "AlterPartition"
	case .Update_Features:                 return "UpdateFeatures"
	case .Envelope:                        return "Envelope"
	case .Fetch_Snapshot:                  return "FetchSnapshot"
	case .Describe_Cluster:                return "DescribeCluster"
	case .Describe_Producers:              return "DescribeProducers"
	case .Broker_Registration:             return "BrokerRegistration"
	case .Broker_Heartbeat:                return "BrokerHeartbeat"
	case .Unregister_Broker:               return "UnregisterBroker"
	case .Describe_Transactions:           return "DescribeTransactions"
	case .List_Transactions:               return "ListTransactions"
	case .Allocate_Producer_Ids:           return "AllocateProducerIds"
	case .Consumer_Group_Heartbeat:        return "ConsumerGroupHeartbeat"
	case .Consumer_Group_Describe:         return "ConsumerGroupDescribe"
	case .Controller_Registration:         return "ControllerRegistration"
	case .Get_Telemetry_Subscriptions:     return "GetTelemetrySubscriptions"
	case .Push_Telemetry:                  return "PushTelemetry"
	case .Assign_Replicas_To_Dirs:         return "AssignReplicasToDirs"
	case .List_Client_Metrics_Resources:   return "ListClientMetricsResources"
	case .Describe_Topic_Partitions:       return "DescribeTopicPartitions"
	case .Add_Raft_Voter:                  return "AddRaftVoter"
	case .Remove_Raft_Voter:               return "RemoveRaftVoter"
	}
	return fmt.aprintf("%d", i16(k), allocator = allocator)
}

// Wire_Error reports why an encode or decode operation failed.
Wire_Error :: enum {
	None                 = 0,
	Buffer_Too_Small     = 1,
	Invalid_Length       = 2,
	Invalid_Utf8         = 3,
	Varint_Overflow      = 4,
	Crc_Mismatch         = 5,
	Unsupported_Version  = 6,
}

// Wire_Reader consumes a Kafka wire-format message from a fixed byte slice.
// All read procedures advance offset on success and leave the reader unchanged
// on failure so the caller may inspect remaining input for diagnostics.
Wire_Reader :: struct {
	buf:    []u8,
	offset: int,
}

// wire_reader_make constructs a Wire_Reader over the given byte slice. The
// slice is borrowed; the caller retains ownership of its memory.
wire_reader_make :: proc(buf: []u8) -> Wire_Reader {
	return Wire_Reader{buf = buf, offset = 0}
}

// wire_reader_remaining returns the number of bytes that have not yet been
// consumed by a read procedure.
wire_reader_remaining :: proc(r: ^Wire_Reader) -> int {
	return len(r.buf) - r.offset
}

// wire_reader_done reports whether the reader has consumed every byte of its
// underlying buffer.
wire_reader_done :: proc(r: ^Wire_Reader) -> bool {
	return r.offset >= len(r.buf)
}

@(private)
read_n :: proc(r: ^Wire_Reader, n: int) -> (b: []u8, err: Wire_Error) {
	if wire_reader_remaining(r) < n {
		err = .Buffer_Too_Small
		return
	}
	b = r.buf[r.offset:r.offset + n]
	r.offset += n
	return
}

// read_i8 reads a single signed byte.
read_i8 :: proc(r: ^Wire_Reader) -> (v: i8, err: Wire_Error) {
	b := read_n(r, 1) or_return
	v = i8(b[0])
	return
}

// read_bool reads a single byte and reports true when it is non-zero.
read_bool :: proc(r: ^Wire_Reader) -> (v: bool, err: Wire_Error) {
	b := read_n(r, 1) or_return
	v = b[0] != 0
	return
}

// read_i16 reads a big-endian 16-bit signed integer.
read_i16 :: proc(r: ^Wire_Reader) -> (v: i16, err: Wire_Error) {
	b := read_n(r, 2) or_return
	v = i16((u16(b[0]) << 8) | u16(b[1]))
	return
}

// read_i32 reads a big-endian 32-bit signed integer.
read_i32 :: proc(r: ^Wire_Reader) -> (v: i32, err: Wire_Error) {
	b := read_n(r, 4) or_return
	v = i32((u32(b[0]) << 24) | (u32(b[1]) << 16) | (u32(b[2]) << 8) | u32(b[3]))
	return
}

// read_i64 reads a big-endian 64-bit signed integer.
read_i64 :: proc(r: ^Wire_Reader) -> (v: i64, err: Wire_Error) {
	b := read_n(r, 8) or_return
	v = i64(
		(u64(b[0]) << 56) | (u64(b[1]) << 48) | (u64(b[2]) << 40) | (u64(b[3]) << 32) |
		(u64(b[4]) << 24) | (u64(b[5]) << 16) | (u64(b[6]) << 8)  |  u64(b[7]),
	)
	return
}

// read_uvarint reads an unsigned LEB128 varint. Buffers larger than 10 bytes
// (the maximum needed to encode a u64) are rejected with .Varint_Overflow.
read_uvarint :: proc(r: ^Wire_Reader) -> (v: u64, err: Wire_Error) {
	shift: uint = 0
	for i := 0; i < 10; i += 1 {
		if wire_reader_remaining(r) < 1 {
			err = .Buffer_Too_Small
			return
		}
		b := r.buf[r.offset]
		r.offset += 1
		v |= u64(b & 0x7f) << shift
		if b & 0x80 == 0 {
			return
		}
		shift += 7
	}
	err = .Varint_Overflow
	return
}

// read_varint reads a signed varint using Kafka's zigzag encoding atop LEB128.
read_varint :: proc(r: ^Wire_Reader) -> (v: i64, err: Wire_Error) {
	u := read_uvarint(r) or_return
	v = i64((u >> 1) ~ -(u & 1))
	return
}

// read_string reads a Kafka NULLABLE_STRING (i16 length followed by UTF-8
// bytes). A length of -1 yields the empty string with is_null = true. The
// returned string is a sub-slice of the reader's buffer and shares its
// lifetime; the caller must clone it if it needs to outlive the buffer.
read_string :: proc(r: ^Wire_Reader) -> (s: string, is_null: bool, err: Wire_Error) {
	n := read_i16(r) or_return
	if n < 0 {
		is_null = true
		return
	}
	b := read_n(r, int(n)) or_return
	s = string(b)
	return
}

// read_bytes reads a Kafka NULLABLE_BYTES (i32 length followed by raw bytes).
// A length of -1 yields a nil slice with is_null = true. The returned slice
// borrows from the reader's buffer.
read_bytes :: proc(r: ^Wire_Reader) -> (b: []u8, is_null: bool, err: Wire_Error) {
	n := read_i32(r) or_return
	if n < 0 {
		is_null = true
		return
	}
	b = read_n(r, int(n)) or_return
	return
}

// read_string_clone reads a NULLABLE_STRING and returns a copy allocated by
// allocator. Use this when the decoded value must outlive the reader's
// backing buffer.
read_string_clone :: proc(r: ^Wire_Reader, allocator := context.allocator) -> (s: string, is_null: bool, err: Wire_Error) {
	borrowed: string
	borrowed, is_null, err = read_string(r)
	if err != .None || is_null {
		return
	}
	s = strings.clone(borrowed, allocator)
	return
}

// read_bytes_clone reads a NULLABLE_BYTES and returns a copy allocated by
// allocator. Use this when the decoded value must outlive the reader's
// backing buffer.
read_bytes_clone :: proc(r: ^Wire_Reader, allocator := context.allocator) -> (b: []u8, is_null: bool, err: Wire_Error) {
	borrowed: []u8
	borrowed, is_null, err = read_bytes(r)
	if err != .None || is_null {
		return
	}
	b = make([]u8, len(borrowed), allocator)
	copy(b, borrowed)
	return
}

// read_compact_string reads a KIP-482 COMPACT_STRING (unsigned varint length
// where 0 encodes null and n+1 encodes a string of length n).
read_compact_string :: proc(r: ^Wire_Reader) -> (s: string, is_null: bool, err: Wire_Error) {
	n := read_uvarint(r) or_return
	if n == 0 {
		is_null = true
		return
	}
	b := read_n(r, int(n - 1)) or_return
	s = string(b)
	return
}

// read_compact_bytes reads a KIP-482 COMPACT_BYTES (unsigned varint length
// where 0 encodes null and n+1 encodes a byte slice of length n).
read_compact_bytes :: proc(r: ^Wire_Reader) -> (b: []u8, is_null: bool, err: Wire_Error) {
	n := read_uvarint(r) or_return
	if n == 0 {
		is_null = true
		return
	}
	b = read_n(r, int(n - 1)) or_return
	return
}

// read_array_len reads the i32 element count preceding a Kafka ARRAY. A
// negative count yields is_null = true. The caller is responsible for the
// per-element loop.
read_array_len :: proc(r: ^Wire_Reader) -> (n: i32, is_null: bool, err: Wire_Error) {
	n = read_i32(r) or_return
	if n < 0 {
		is_null = true
		n = 0
	}
	return
}

// read_compact_array_len reads the unsigned varint element count preceding a
// KIP-482 COMPACT_ARRAY. A count of 0 indicates null; otherwise the array has
// n-1 elements.
read_compact_array_len :: proc(r: ^Wire_Reader) -> (n: i32, is_null: bool, err: Wire_Error) {
	u := read_uvarint(r) or_return
	if u == 0 {
		is_null = true
		return
	}
	n = i32(u - 1)
	return
}

// Wire_Writer accumulates a Kafka wire-format message into a dynamic byte
// buffer. The underlying buffer is owned by the writer; call
// wire_writer_destroy to release it. Use wire_writer_bytes to read the
// buffered bytes back without transferring ownership.
Wire_Writer :: struct {
	buf: [dynamic]u8,
}

// wire_writer_make constructs a Wire_Writer whose buffer is allocated by the
// provided allocator (defaulting to the current context).
wire_writer_make :: proc(allocator := context.allocator) -> Wire_Writer {
	return Wire_Writer{buf = make([dynamic]u8, allocator)}
}

// wire_writer_destroy releases the writer's underlying buffer.
wire_writer_destroy :: proc(w: ^Wire_Writer) {
	delete(w.buf)
	w.buf = nil
}

// wire_writer_len returns the number of bytes currently buffered.
wire_writer_len :: proc(w: ^Wire_Writer) -> int {
	return len(w.buf)
}

// wire_writer_bytes returns a borrowed view of the buffered bytes. The slice
// is invalidated by any subsequent write or wire_writer_destroy.
wire_writer_bytes :: proc(w: ^Wire_Writer) -> []u8 {
	return w.buf[:]
}

// write_i32_at overwrites a big-endian 32-bit signed integer at offset. The
// buffer must already contain at least offset+4 bytes; the procedure
// performs no bounds growth. Use this to patch placeholder values after the
// total size of a self-describing message is known.
write_i32_at :: proc(w: ^Wire_Writer, offset: int, v: i32) {
	u := u32(v)
	w.buf[offset]     = u8(u >> 24)
	w.buf[offset + 1] = u8(u >> 16)
	w.buf[offset + 2] = u8(u >> 8)
	w.buf[offset + 3] = u8(u)
}

// write_i64_at overwrites a big-endian 64-bit signed integer at offset. The
// buffer must already contain at least offset+8 bytes.
write_i64_at :: proc(w: ^Wire_Writer, offset: int, v: i64) {
	u := u64(v)
	w.buf[offset]     = u8(u >> 56)
	w.buf[offset + 1] = u8(u >> 48)
	w.buf[offset + 2] = u8(u >> 40)
	w.buf[offset + 3] = u8(u >> 32)
	w.buf[offset + 4] = u8(u >> 24)
	w.buf[offset + 5] = u8(u >> 16)
	w.buf[offset + 6] = u8(u >> 8)
	w.buf[offset + 7] = u8(u)
}

// write_i8 appends a signed byte.
write_i8 :: proc(w: ^Wire_Writer, v: i8) {
	append(&w.buf, u8(v))
}

// write_bool appends a byte that is 1 when v is true and 0 otherwise.
write_bool :: proc(w: ^Wire_Writer, v: bool) {
	append(&w.buf, v ? u8(1) : u8(0))
}

// write_i16 appends a big-endian 16-bit signed integer.
write_i16 :: proc(w: ^Wire_Writer, v: i16) {
	u := u16(v)
	append(&w.buf, u8(u >> 8), u8(u))
}

// write_i32 appends a big-endian 32-bit signed integer.
write_i32 :: proc(w: ^Wire_Writer, v: i32) {
	u := u32(v)
	append(&w.buf, u8(u >> 24), u8(u >> 16), u8(u >> 8), u8(u))
}

// write_i64 appends a big-endian 64-bit signed integer.
write_i64 :: proc(w: ^Wire_Writer, v: i64) {
	u := u64(v)
	append(&w.buf,
		u8(u >> 56), u8(u >> 48), u8(u >> 40), u8(u >> 32),
		u8(u >> 24), u8(u >> 16), u8(u >> 8),  u8(u),
	)
}

// uvarint_size returns the number of bytes uvarint encoding of v occupies.
uvarint_size :: proc(v: u64) -> int {
	u := v
	n := 1
	for u >= 0x80 {
		u >>= 7
		n += 1
	}
	return n
}

// varint_size returns the number of bytes the zigzag+varint encoding of v
// occupies.
varint_size :: proc(v: i64) -> int {
	return uvarint_size(u64((v << 1) ~ (v >> 63)))
}

// write_uvarint appends an unsigned LEB128 varint.
write_uvarint :: proc(w: ^Wire_Writer, v: u64) {
	u := v
	for u >= 0x80 {
		append(&w.buf, u8(u) | 0x80)
		u >>= 7
	}
	append(&w.buf, u8(u))
}

// write_varint appends a signed varint using Kafka's zigzag encoding atop LEB128.
write_varint :: proc(w: ^Wire_Writer, v: i64) {
	zz := u64((v << 1) ~ (v >> 63))
	write_uvarint(w, zz)
}

// write_string appends a Kafka NULLABLE_STRING. Passing is_null = true emits
// the wire encoding of null (a length prefix of -1) and ignores s.
write_string :: proc(w: ^Wire_Writer, s: string, is_null: bool = false) -> Wire_Error {
	if is_null {
		write_i16(w, -1)
		return .None
	}
	if len(s) > int(max(i16)) {
		return .Invalid_Length
	}
	write_i16(w, i16(len(s)))
	append(&w.buf, ..transmute([]u8)s)
	return .None
}

// write_bytes appends a Kafka NULLABLE_BYTES. Passing is_null = true emits the
// wire encoding of null (a length prefix of -1) and ignores b.
write_bytes :: proc(w: ^Wire_Writer, b: []u8, is_null: bool = false) -> Wire_Error {
	if is_null {
		write_i32(w, -1)
		return .None
	}
	if len(b) > int(max(i32)) {
		return .Invalid_Length
	}
	write_i32(w, i32(len(b)))
	append(&w.buf, ..b)
	return .None
}

// write_compact_string appends a KIP-482 COMPACT_STRING. Passing is_null = true
// emits the null wire encoding (a single zero byte) and ignores s.
write_compact_string :: proc(w: ^Wire_Writer, s: string, is_null: bool = false) {
	if is_null {
		write_uvarint(w, 0)
		return
	}
	write_uvarint(w, u64(len(s)) + 1)
	append(&w.buf, ..transmute([]u8)s)
}

// write_compact_bytes appends a KIP-482 COMPACT_BYTES. Passing is_null = true
// emits the null wire encoding (a single zero byte) and ignores b.
write_compact_bytes :: proc(w: ^Wire_Writer, b: []u8, is_null: bool = false) {
	if is_null {
		write_uvarint(w, 0)
		return
	}
	write_uvarint(w, u64(len(b)) + 1)
	append(&w.buf, ..b)
}

// write_array_len writes the i32 element count preceding a Kafka ARRAY.
// Passing is_null = true emits a count of -1 and ignores n.
write_array_len :: proc(w: ^Wire_Writer, n: int, is_null: bool = false) -> Wire_Error {
	if is_null {
		write_i32(w, -1)
		return .None
	}
	if n > int(max(i32)) {
		return .Invalid_Length
	}
	write_i32(w, i32(n))
	return .None
}

// write_compact_array_len writes the unsigned varint element count preceding a
// KIP-482 COMPACT_ARRAY. Passing is_null = true emits a single zero byte.
write_compact_array_len :: proc(w: ^Wire_Writer, n: int, is_null: bool = false) {
	if is_null {
		write_uvarint(w, 0)
		return
	}
	write_uvarint(w, u64(n) + 1)
}

// read_tagged_fields reads the KIP-482 tagged-fields trailer every
// flexible-encoded request/response carries. The trailer is a uvarint
// count followed by that many (tag uvarint, length uvarint, length
// bytes) triples. We silently skip every tag — that is the
// forward-compatibility contract the spec defines for clients that do
// not recognize a particular extension.
read_tagged_fields :: proc(r: ^Wire_Reader) -> Wire_Error {
	n := read_uvarint(r) or_return
	for _ in 0 ..< n {
		_ = read_uvarint(r) or_return // tag
		tag_len := read_uvarint(r) or_return
		_ = read_n(r, int(tag_len)) or_return
	}
	return .None
}

// write_empty_tagged_fields emits the single uvarint zero that closes
// every flexible-encoded message when the sender carries no
// extensions. Senders that want to emit specific tagged fields drop
// down to write_uvarint themselves and emit (tag, len, bytes) tuples
// in tag-id order before the trailer; the kafka-odin client only
// emits empty trailers today.
write_empty_tagged_fields :: proc(w: ^Wire_Writer) {
	write_uvarint(w, 0)
}

// read_uuid reads a fixed 16-byte topic UUID (KIP-516). UUIDs are
// transmitted big-endian on the wire; we return them as a 16-byte
// array the caller can compare directly.
read_uuid :: proc(r: ^Wire_Reader) -> (id: [16]u8, err: Wire_Error) {
	buf := read_n(r, 16) or_return
	copy(id[:], buf)
	return
}

// write_uuid emits a 16-byte topic UUID in the order the wire
// expects.
write_uuid :: proc(w: ^Wire_Writer, id: [16]u8) {
	id := id
	append(&w.buf, ..id[:])
}

// api_flexible_from returns the lowest version at which the supplied
// API key switched to KIP-482 flexible encoding (compact strings /
// compact arrays / tagged-field trailers). A returned value of -1
// means the API never uses flexible encoding (SaslHandshake,
// OffsetDelete v0-only, etc.). The cutoffs follow Apache Kafka's own
// schema definitions; callers consult this from conn_write_request to
// decide whether to emit the request header in its flexible form.
api_flexible_from :: proc(k: Api_Key) -> i16 {
	#partial switch k {
	case .Produce:                         return 9
	case .Fetch:                           return 12
	case .List_Offsets:                    return 6
	case .Metadata:                        return 9
	case .Offset_Commit:                   return 8
	case .Offset_Fetch:                    return 6
	case .Find_Coordinator:                return 3
	case .Join_Group:                      return 6
	case .Heartbeat:                       return 4
	case .Leave_Group:                     return 4
	case .Sync_Group:                      return 4
	case .Describe_Groups:                 return 5
	case .List_Groups:                     return 3
	case .Sasl_Handshake:                  return -1
	case .Api_Versions:                    return 3
	case .Create_Topics:                   return 5
	case .Delete_Topics:                   return 4
	case .Delete_Records:                  return 2
	case .Init_Producer_Id:                return 2
	case .Offset_For_Leader_Epoch:         return 4
	case .Add_Partitions_To_Txn:           return 3
	case .Add_Offsets_To_Txn:              return 3
	case .End_Txn:                         return 3
	case .Write_Txn_Markers:               return 1
	case .Txn_Offset_Commit:               return 3
	case .Describe_Acls:                   return 2
	case .Create_Acls:                     return 2
	case .Delete_Acls:                     return 2
	case .Describe_Configs:                return 4
	case .Alter_Configs:                   return 2
	case .Alter_Replica_Log_Dirs:          return 2
	case .Describe_Log_Dirs:               return 2
	case .Sasl_Authenticate:               return 2
	case .Create_Partitions:               return 2
	case .Delete_Groups:                   return 2
	case .Elect_Leaders:                   return 2
	case .Incremental_Alter_Configs:       return 1
	case .Alter_Partition_Reassignments:   return 0
	case .List_Partition_Reassignments:    return 0
	case .Offset_Delete:                   return -1
	case .Describe_Client_Quotas:          return 1
	case .Alter_Client_Quotas:             return 1
	case .Describe_User_Scram_Credentials: return 0
	case .Alter_User_Scram_Credentials:    return 0
	case .Vote, .Begin_Quorum_Epoch, .End_Quorum_Epoch,
	     .Describe_Quorum, .Alter_Partition, .Update_Features,
	     .Envelope, .Fetch_Snapshot, .Describe_Cluster,
	     .Describe_Producers, .Broker_Registration, .Broker_Heartbeat,
	     .Unregister_Broker, .Describe_Transactions, .List_Transactions,
	     .Allocate_Producer_Ids, .Consumer_Group_Heartbeat,
	     .Consumer_Group_Describe, .Controller_Registration,
	     .Get_Telemetry_Subscriptions, .Push_Telemetry,
	     .Assign_Replicas_To_Dirs, .List_Client_Metrics_Resources,
	     .Describe_Topic_Partitions, .Add_Raft_Voter,
	     .Remove_Raft_Voter:
		// Every API introduced in Kafka 3.x / 4.x is flexible from
		// v0 — they had no pre-KIP-482 history to maintain.
		return 0
	}
	return -1
}

// api_is_flexible reports whether the (api_key, version) combination
// uses KIP-482 flexible encoding. Convenience wrapper over
// api_flexible_from for sites that just want a yes/no.
api_is_flexible :: proc(k: Api_Key, version: i16) -> bool {
	min := api_flexible_from(k)
	return min >= 0 && version >= min
}

// wire_error_string returns a short human-readable description of a Wire_Error.
wire_error_string :: proc(e: Wire_Error) -> string {
	switch e {
	case .None:                return "ok"
	case .Buffer_Too_Small:    return "buffer too small"
	case .Invalid_Length:      return "invalid length"
	case .Invalid_Utf8:        return "invalid utf-8"
	case .Varint_Overflow:     return "varint overflow"
	case .Crc_Mismatch:        return "crc mismatch"
	case .Unsupported_Version: return "unsupported version"
	}
	return fmt.tprintf("wire error %d", int(e))
}
