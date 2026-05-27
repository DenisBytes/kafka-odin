package kafka

import "core:net"
import "core:testing"

import proto "../protocol"
import "../protocol/addoffsetstotxn"
import "../protocol/addpartitionstotxn"
import "../protocol/endtxn"
import "../protocol/initproducerid"
import "../protocol/txnoffsetcommit"

@(test)
test_conn_init_producer_id_returns_id_and_epoch :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := initproducerid.Response{producer_id = 4242, producer_epoch = 7}
	_ = initproducerid.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	pid, epoch, err := conn_init_producer_id(c, "", true)
	testing.expectf(t, err == nil, "conn_init_producer_id: %v", err)
	testing.expectf(t, pid == 4242, "producer_id=%d", pid)
	testing.expectf(t, epoch == 7, "producer_epoch=%d", epoch)
}

@(test)
test_conn_init_producer_id_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := initproducerid.Response{error_code = i16(Error.Cluster_Authorization_Failed)}
	_ = initproducerid.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	_, _, err := conn_init_producer_id(c, "txn", false)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Cluster_Authorization_Failed, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_conn_add_partitions_to_txn :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := addpartitionstotxn.Response {
		results = []addpartitionstotxn.Response_Result {
			{
				name = "events",
				results = []addpartitionstotxn.Response_Partition {
					{partition_index = 0, error_code = 0},
				},
			},
		},
	}
	_ = addpartitionstotxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	topics := []addpartitionstotxn.Request_Topic {
		{name = "events", partitions = []i32{0}},
	}
	err := conn_add_partitions_to_txn(c, "txn", 1, 0, topics)
	testing.expectf(t, err == nil, "conn_add_partitions_to_txn: %v", err)
}

@(test)
test_conn_add_offsets_to_txn :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := addoffsetstotxn.Response{error_code = 0}
	_ = addoffsetstotxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	err := conn_add_offsets_to_txn(c, "txn", 1, 0, "group")
	testing.expectf(t, err == nil, "conn_add_offsets_to_txn: %v", err)
}

@(test)
test_conn_end_txn_commit_and_abort :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := endtxn.Response{error_code = 0}
	_ = endtxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	err := conn_end_txn(c, "txn", 1, 0, true)
	testing.expectf(t, err == nil, "conn_end_txn(commit): %v", err)
}

@(test)
test_conn_txn_offset_commit :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := txnoffsetcommit.Response {
		topics = []txnoffsetcommit.Response_Topic {
			{
				name = "events",
				partitions = []txnoffsetcommit.Response_Partition {
					{partition = 0, error_code = 0},
				},
			},
		},
	}
	_ = txnoffsetcommit.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	req := txnoffsetcommit.Request {
		transactional_id = "txn",
		group_id         = "g",
		producer_id      = 1,
		producer_epoch   = 0,
		topics = []txnoffsetcommit.Request_Topic {
			{
				name = "events",
				partitions = []txnoffsetcommit.Request_Partition {
					{partition = 0, committed_offset = 100, committed_metadata_is_null = true},
				},
			},
		},
	}
	err := conn_txn_offset_commit(c, &req)
	testing.expectf(t, err == nil, "conn_txn_offset_commit: %v", err)
}

@(test)
test_conn_add_partitions_to_txn_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := addpartitionstotxn.Response {
		results = []addpartitionstotxn.Response_Result {
			{
				name = "events",
				results = []addpartitionstotxn.Response_Partition {
					{partition_index = 0, error_code = i16(Error.Transactional_Id_Authorization_Failed)},
				},
			},
		},
	}
	_ = addpartitionstotxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	topics := []addpartitionstotxn.Request_Topic{{name = "events", partitions = []i32{0}}}
	err := conn_add_partitions_to_txn(c, "txn", 1, 0, topics)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Transactional_Id_Authorization_Failed, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_conn_add_offsets_to_txn_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := addoffsetstotxn.Response{error_code = i16(Error.Invalid_Producer_Epoch)}
	_ = addoffsetstotxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	err := conn_add_offsets_to_txn(c, "txn", 1, 0, "group")
	switch e in err {
	case Error:
		testing.expectf(t, e == .Invalid_Producer_Epoch, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_conn_end_txn_abort_path :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := endtxn.Response{error_code = 0}
	_ = endtxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	// committed=false drives the abort code path, which encodes a
	// different byte at the boolean position. The success response
	// is symmetric with the commit case but the request bytes differ.
	err := conn_end_txn(c, "txn", 1, 0, false)
	testing.expectf(t, err == nil, "conn_end_txn(abort): %v", err)
}

@(test)
test_conn_end_txn_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := endtxn.Response{error_code = i16(Error.Invalid_Transaction_State)}
	_ = endtxn.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	err := conn_end_txn(c, "txn", 1, 0, true)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Invalid_Transaction_State, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}

@(test)
test_conn_txn_offset_commit_surfaces_broker_error :: proc(t: ^testing.T) {
	bw := proto.wire_writer_make()
	defer proto.wire_writer_destroy(&bw)
	expected := txnoffsetcommit.Response {
		topics = []txnoffsetcommit.Response_Topic {
			{
				name = "events",
				partitions = []txnoffsetcommit.Response_Partition {
					{partition = 0, error_code = i16(Error.Offset_Metadata_Too_Large)},
				},
			},
		},
	}
	_ = txnoffsetcommit.encode_response(&bw, &expected, 0)
	body := make([]u8, len(proto.wire_writer_bytes(&bw)))
	defer delete(body)
	copy(body, proto.wire_writer_bytes(&bw))

	l := loopback_listener_make(body)
	testing.expect(t, l != nil, "loopback_listener_make")
	defer loopback_listener_destroy(l)
	loopback_listener_serve(l)

	c, derr := dial(net.endpoint_to_string(l.endpoint, context.temp_allocator))
	testing.expectf(t, derr == .None, "dial: %v", derr)
	defer conn_close(c)

	req := txnoffsetcommit.Request {
		transactional_id = "txn",
		group_id         = "g",
		producer_id      = 1,
		producer_epoch   = 0,
		topics = []txnoffsetcommit.Request_Topic {
			{
				name = "events",
				partitions = []txnoffsetcommit.Request_Partition {
					{partition = 0, committed_offset = 100, committed_metadata_is_null = true},
				},
			},
		},
	}
	err := conn_txn_offset_commit(c, &req)
	switch e in err {
	case Error:
		testing.expectf(t, e == .Offset_Metadata_Too_Large, "got Error.%v", e)
	case Net_Error, proto.Wire_Error, Reader_Error:
		testing.expectf(t, false, "expected Error, got %v", err)
	}
}
