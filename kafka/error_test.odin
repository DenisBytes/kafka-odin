package kafka

import "core:fmt"
import "core:mem"
import "core:testing"

@(test)
test_error :: proc(t: ^testing.T) {
	// Mirrors upstream's TestError: every documented error code below
	// UnsupportedCompressionType must have a non-empty title, description,
	// and formatted error string.
	error_codes := []Error{
		.Unknown,
		.Offset_Out_Of_Range,
		.Invalid_Message,
		.Unknown_Topic_Or_Partition,
		.Invalid_Message_Size,
		.Leader_Not_Available,
		.Not_Leader_For_Partition,
		.Request_Timed_Out,
		.Broker_Not_Available,
		.Replica_Not_Available,
		.Message_Size_Too_Large,
		.Stale_Controller_Epoch,
		.Offset_Metadata_Too_Large,
		.Group_Load_In_Progress,
		.Group_Coordinator_Not_Available,
		.Not_Coordinator_For_Group,
		.Invalid_Topic,
		.Record_List_Too_Large,
		.Not_Enough_Replicas,
		.Not_Enough_Replicas_After_Append,
		.Invalid_Required_Acks,
		.Illegal_Generation,
		.Inconsistent_Group_Protocol,
		.Invalid_Group_Id,
		.Unknown_Member_Id,
		.Invalid_Session_Timeout,
		.Rebalance_In_Progress,
		.Invalid_Commit_Offset_Size,
		.Topic_Authorization_Failed,
		.Group_Authorization_Failed,
		.Cluster_Authorization_Failed,
		.Invalid_Timestamp,
		.Unsupported_Sasl_Mechanism,
		.Illegal_Sasl_State,
		.Unsupported_Version,
		.Topic_Already_Exists,
		.Invalid_Partition_Number,
		.Invalid_Replication_Factor,
		.Invalid_Replica_Assignment,
		.Invalid_Configuration,
		.Not_Controller,
		.Invalid_Request,
		.Unsupported_For_Message_Format,
		.Policy_Violation,
		.Out_Of_Order_Sequence_Number,
		.Duplicate_Sequence_Number,
		.Invalid_Producer_Epoch,
		.Invalid_Transaction_State,
		.Invalid_Producer_Id_Mapping,
		.Invalid_Transaction_Timeout,
		.Concurrent_Transactions,
		.Transaction_Coordinator_Fenced,
		.Transactional_Id_Authorization_Failed,
		.Security_Disabled,
		.Broker_Authorization_Failed,
		.Kafka_Storage_Error,
		.Log_Dir_Not_Found,
		.Sasl_Authentication_Failed,
		.Unknown_Producer_Id,
		.Reassignment_In_Progress,
		.Delegation_Token_Auth_Disabled,
		.Delegation_Token_Not_Found,
		.Delegation_Token_Owner_Mismatch,
		.Delegation_Token_Request_Not_Allowed,
		.Delegation_Token_Authorization_Failed,
		.Delegation_Token_Expired,
		.Invalid_Principal_Type,
		.Non_Empty_Group,
		.Group_Id_Not_Found,
		.Fetch_Session_Id_Not_Found,
		.Invalid_Fetch_Session_Epoch,
		.Listener_Not_Found,
		.Topic_Deletion_Disabled,
		.Fenced_Leader_Epoch,
		.Unknown_Leader_Epoch,
		.Unsupported_Compression_Type,
	}

	arena: mem.Dynamic_Arena
	mem.dynamic_arena_init(&arena)
	defer mem.dynamic_arena_destroy(&arena)
	arena_alloc := mem.dynamic_arena_allocator(&arena)

	for err in error_codes {
		scenario := fmt.tprintf("verify that error %d has a non-empty title, description, and error message", i16(err))

		title := error_title(err)
		testing.expectf(t, len(title) != 0, "%s: empty title", scenario)

		description := error_description(err)
		testing.expectf(t, len(description) != 0, "%s: empty description", scenario)

		formatted := error_to_string(err, arena_alloc)
		testing.expectf(t, len(formatted) != 0, "%s: empty error message", scenario)
	}

	{
		// verify that an invalid error code has an empty title and description
		err := Error(-2)
		testing.expectf(t, len(error_title(err)) == 0, "non-empty title: %s", error_title(err))
		testing.expectf(t, len(error_description(err)) == 0, "non-empty description: %s", error_description(err))
	}
}

@(test)
test_error_is_timeout :: proc(t: ^testing.T) {
	testing.expect(t, error_is_timeout(.Request_Timed_Out), "Request_Timed_Out must be reported as a timeout")
	testing.expect(t, !error_is_timeout(.Unknown), "Unknown must not be reported as a timeout")
	testing.expect(t, !error_is_timeout(.None), "None must not be reported as a timeout")
}

@(test)
test_error_is_temporary :: proc(t: ^testing.T) {
	// A representative sample of the retriable error codes documented at
	// https://kafka.apache.org/protocol#protocol_error_codes.
	temporary := []Error{
		.Invalid_Message,
		.Unknown_Topic_Or_Partition,
		.Leader_Not_Available,
		.Not_Leader_For_Partition,
		.Request_Timed_Out,
		.Network_Exception,
	}
	for e in temporary {
		testing.expectf(t, error_is_temporary(e), "%v should be temporary", e)
	}

	permanent := []Error{
		.None,
		.Unknown,
		.Topic_Authorization_Failed,
		.Cluster_Authorization_Failed,
	}
	for e in permanent {
		testing.expectf(t, !error_is_temporary(e), "%v should not be temporary", e)
	}
}

@(test)
test_make_error :: proc(t: ^testing.T) {
	arena: mem.Dynamic_Arena
	mem.dynamic_arena_init(&arena)
	defer mem.dynamic_arena_destroy(&arena)
	arena_alloc := mem.dynamic_arena_allocator(&arena)

	{
		// Code 0 yields no error and no formatted string.
		e, formatted := make_error(0, "ignored", arena_alloc)
		testing.expect(t, e == .None, "code 0 should map to .None")
		testing.expect(t, formatted == "", "code 0 should produce no formatted string")
	}
	{
		// Non-zero code with empty message returns just the code.
		e, formatted := make_error(i16(Error.Invalid_Topic), "", arena_alloc)
		testing.expect(t, e == .Invalid_Topic, "i16 17 should map to .Invalid_Topic")
		testing.expect(t, formatted == "", "empty broker message should produce no formatted string")
	}
	{
		// Non-zero code with broker message folds both into the formatted string.
		e, formatted := make_error(i16(Error.Invalid_Topic), "topic name was empty", arena_alloc)
		testing.expect(t, e == .Invalid_Topic, "i16 17 should map to .Invalid_Topic")
		testing.expectf(t, len(formatted) != 0, "expected a non-empty formatted error, got %q", formatted)
	}
}
