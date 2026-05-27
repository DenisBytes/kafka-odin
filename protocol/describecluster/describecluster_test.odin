package describecluster

import "core:testing"
import proto ".."

@(test)
test_describecluster_request_v1_roundtrip :: proc(t: ^testing.T) {
	req := Request{
		include_cluster_authorized_operations = true,
		endpoint_type                         = ENDPOINT_TYPE_BROKERS,
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_request(&w, &req, 1) == .None, "encode")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_request(&r, 1)
	defer request_destroy(&got)
	testing.expect(t, err == .None, "decode")
	testing.expect(t, got.include_cluster_authorized_operations, "include flag")
	testing.expect(t, got.endpoint_type == ENDPOINT_TYPE_BROKERS, "endpoint_type")
}

@(test)
test_describecluster_response_roundtrip :: proc(t: ^testing.T) {
	resp := Response{
		error_message_is_null = true,
		cluster_id            = "kafka-test-cluster",
		controller_id         = 1,
		brokers = []Response_Broker{
			{broker_id = 1, host = "broker-1.local", port = 9092, rack = "us-east-1a"},
			{broker_id = 2, host = "broker-2.local", port = 9092, rack_is_null = true},
		},
	}
	w := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&w)
	testing.expect(t, encode_response(&w, &resp, 1) == .None, "encode v1")

	r := proto.wire_reader_make(proto.wire_writer_bytes(&w))
	got, err := decode_response(&r, 1)
	defer response_destroy(&got)
	testing.expect(t, err == .None, "decode v1")
	testing.expect(t, got.cluster_id == "kafka-test-cluster", "cluster_id")
	if len(got.brokers) == 2 {
		testing.expect(t, got.brokers[0].host == "broker-1.local", "broker 0 host")
		testing.expect(t, got.brokers[1].rack_is_null, "broker 1 rack should be null")
	}
}
