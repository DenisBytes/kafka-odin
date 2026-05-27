package kafka

import proto "../protocol"
import "../protocol/initproducerid"
import "../protocol/addpartitionstotxn"
import "../protocol/addoffsetstotxn"
import "../protocol/endtxn"
import "../protocol/txnoffsetcommit"

// conn_init_producer_id issues an InitProducerId v0 request and returns
// the (producer_id, producer_epoch) tuple the broker assigns. Pass an
// empty transactional_id with transactional_id_is_null = true to
// request an idempotent-only producer; supply a transactional id (and
// non-null flag) for full transactional semantics.
conn_init_producer_id :: proc(
	c: ^Conn,
	transactional_id: string,
	transactional_id_is_null: bool,
	transaction_timeout_ms: i32 = 60_000,
) -> (
	producer_id: i64,
	producer_epoch: i16,
	err: Conn_Error,
) {
	req := initproducerid.Request {
		transactional_id         = transactional_id,
		transactional_id_is_null = transactional_id_is_null,
		transaction_timeout_ms   = transaction_timeout_ms,
	}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := initproducerid.encode_request(&body_writer, &req, 0); werr != .None {
		err = werr
		return
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Init_Producer_Id, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		err = nerr
		return
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := initproducerid.decode_response(&r, 0)
	if werr != .None {
		err = werr
		return
	}
	// The InitProducerId response carries no owned allocations today,
	// but defer the destroy anyway so this site stays symmetric with the
	// other transaction helpers — a future schema bump that adds a
	// string field will not silently leak.
	defer initproducerid.response_destroy(&resp)
	if resp.error_code != 0 {
		err = Error(resp.error_code)
		return
	}
	producer_id = resp.producer_id
	producer_epoch = resp.producer_epoch
	return
}

// conn_add_partitions_to_txn issues an AddPartitionsToTxn v0 request,
// registering the supplied (topic, partition) pairs with the
// transaction coordinator. The first non-zero per-partition error code
// wins; the caller's transaction must be aborted if this returns
// anything other than nil.
conn_add_partitions_to_txn :: proc(
	c: ^Conn,
	transactional_id: string,
	producer_id: i64,
	producer_epoch: i16,
	topics: []addpartitionstotxn.Request_Topic,
) -> Conn_Error {
	req := addpartitionstotxn.Request {
		transactional_id = transactional_id,
		producer_id      = producer_id,
		producer_epoch   = producer_epoch,
		topics           = topics,
	}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := addpartitionstotxn.encode_request(&body_writer, &req, 0); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Add_Partitions_To_Txn, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := addpartitionstotxn.decode_response(&r, 0, c.allocator)
	if werr != .None {
		return werr
	}
	defer addpartitionstotxn.response_destroy(&resp, c.allocator)
	for &tr in resp.results {
		for &p in tr.results {
			if p.error_code != 0 {
				return Error(p.error_code)
			}
		}
	}
	return nil
}

// conn_add_offsets_to_txn issues an AddOffsetsToTxn v0 request,
// registering the named consumer group with the transactional producer
// so subsequent TxnOffsetCommit calls flow through the same transaction.
conn_add_offsets_to_txn :: proc(
	c: ^Conn,
	transactional_id: string,
	producer_id: i64,
	producer_epoch: i16,
	group_id: string,
) -> Conn_Error {
	req := addoffsetstotxn.Request {
		transactional_id = transactional_id,
		producer_id      = producer_id,
		producer_epoch   = producer_epoch,
		group_id         = group_id,
	}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := addoffsetstotxn.encode_request(&body_writer, &req, 0); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Add_Offsets_To_Txn, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := addoffsetstotxn.decode_response(&r, 0)
	if werr != .None {
		return werr
	}
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}
	return nil
}

// conn_end_txn issues an EndTxn v0 request closing the current
// transaction. committed = true commits and makes the records visible
// to read_committed consumers; committed = false aborts and marks them
// for filtering.
conn_end_txn :: proc(
	c: ^Conn,
	transactional_id: string,
	producer_id: i64,
	producer_epoch: i16,
	committed: bool,
) -> Conn_Error {
	req := endtxn.Request {
		transactional_id = transactional_id,
		producer_id      = producer_id,
		producer_epoch   = producer_epoch,
		committed        = committed,
	}
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := endtxn.encode_request(&body_writer, &req, 0); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.End_Txn, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := endtxn.decode_response(&r, 0)
	if werr != .None {
		return werr
	}
	if resp.error_code != 0 {
		return Error(resp.error_code)
	}
	return nil
}

// conn_txn_offset_commit issues a TxnOffsetCommit v0 request, shipping
// the consumer-group offsets through the in-flight transaction so they
// become visible only on commit. The first failing per-partition
// error code wins.
conn_txn_offset_commit :: proc(c: ^Conn, req: ^txnoffsetcommit.Request) -> Conn_Error {
	body_writer := proto.wire_writer_make(c.allocator)
	defer proto.wire_writer_destroy(&body_writer)
	if werr := txnoffsetcommit.encode_request(&body_writer, req, 0); werr != .None {
		return werr
	}
	body, nerr := conn_round_trip(c, proto.Api_Key.Txn_Offset_Commit, 0, proto.wire_writer_bytes(&body_writer))
	if nerr != .None {
		return nerr
	}
	defer delete(body, c.allocator)
	r := proto.wire_reader_make(body)
	resp, werr := txnoffsetcommit.decode_response(&r, 0, c.allocator)
	if werr != .None {
		return werr
	}
	defer txnoffsetcommit.response_destroy(&resp, c.allocator)
	for &t in resp.topics {
		for &p in t.partitions {
			if p.error_code != 0 {
				return Error(p.error_code)
			}
		}
	}
	return nil
}
