package joingroup

import "core:bytes"
import "core:testing"
import proto ".."

@(test)
test_joingroup_request_roundtrip :: proc(t: ^testing.T) {
	req := Request {
		group_id             = "g",
		session_timeout_ms   = 30000,
		rebalance_timeout_ms = 60000,
		member_id            = "",
		protocol_type        = "consumer",
		protocols = []Request_Protocol {
			{name = "range",       metadata = transmute([]u8)string("R")},
			{name = "round-robin", metadata = transmute([]u8)string("RR")},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode v1")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode v1")
	testing.expect(t, len(got.protocols) == 2, "protocols")
	if len(got.protocols) == 2 {
		testing.expect(t, got.protocols[0].name == "range", "protocols[0]")
		testing.expect(t, bytes.equal(got.protocols[1].metadata, transmute([]u8)string("RR")), "protocols[1]")
	}
}

@(test)
test_joingroup_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response {
		generation_id = 1,
		protocol_name = "range",
		leader_id     = "c1",
		member_id     = "c1",
		members = []Response_Member {
			{member_id = "c1", metadata = transmute([]u8)string("M1")},
			{member_id = "c2", metadata = transmute([]u8)string("M2")},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 2) == .None, "encode v2")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 2)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode v2")
	testing.expect(t, got.generation_id == 1 && got.protocol_name == "range" && got.leader_id == "c1", "fields")
	testing.expect(t, len(got.members) == 2, "members")
}
