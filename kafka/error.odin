package kafka

import "core:fmt"

// Error represents the different error codes that may be returned by kafka.
// https://kafka.apache.org/protocol#protocol_error_codes
Error :: enum i16 {
	None                                    = 0,
	Unknown                                 = -1,
	Offset_Out_Of_Range                     = 1,
	Invalid_Message                         = 2,
	Unknown_Topic_Or_Partition              = 3,
	Invalid_Message_Size                    = 4,
	Leader_Not_Available                    = 5,
	Not_Leader_For_Partition                = 6,
	Request_Timed_Out                       = 7,
	Broker_Not_Available                    = 8,
	Replica_Not_Available                   = 9,
	Message_Size_Too_Large                  = 10,
	Stale_Controller_Epoch                  = 11,
	Offset_Metadata_Too_Large               = 12,
	Network_Exception                       = 13,
	Group_Load_In_Progress                  = 14,
	Group_Coordinator_Not_Available         = 15,
	Not_Coordinator_For_Group               = 16,
	Invalid_Topic                           = 17,
	Record_List_Too_Large                   = 18,
	Not_Enough_Replicas                     = 19,
	Not_Enough_Replicas_After_Append        = 20,
	Invalid_Required_Acks                   = 21,
	Illegal_Generation                      = 22,
	Inconsistent_Group_Protocol             = 23,
	Invalid_Group_Id                        = 24,
	Unknown_Member_Id                       = 25,
	Invalid_Session_Timeout                 = 26,
	Rebalance_In_Progress                   = 27,
	Invalid_Commit_Offset_Size              = 28,
	Topic_Authorization_Failed              = 29,
	Group_Authorization_Failed              = 30,
	Cluster_Authorization_Failed            = 31,
	Invalid_Timestamp                       = 32,
	Unsupported_Sasl_Mechanism              = 33,
	Illegal_Sasl_State                      = 34,
	Unsupported_Version                     = 35,
	Topic_Already_Exists                    = 36,
	Invalid_Partition_Number                = 37,
	Invalid_Replication_Factor              = 38,
	Invalid_Replica_Assignment              = 39,
	Invalid_Configuration                   = 40,
	Not_Controller                          = 41,
	Invalid_Request                         = 42,
	Unsupported_For_Message_Format          = 43,
	Policy_Violation                        = 44,
	Out_Of_Order_Sequence_Number            = 45,
	Duplicate_Sequence_Number               = 46,
	Invalid_Producer_Epoch                  = 47,
	Invalid_Transaction_State               = 48,
	Invalid_Producer_Id_Mapping             = 49,
	Invalid_Transaction_Timeout             = 50,
	Concurrent_Transactions                 = 51,
	Transaction_Coordinator_Fenced          = 52,
	Transactional_Id_Authorization_Failed   = 53,
	Security_Disabled                       = 54,
	Broker_Authorization_Failed             = 55,
	Kafka_Storage_Error                     = 56,
	Log_Dir_Not_Found                       = 57,
	Sasl_Authentication_Failed              = 58,
	Unknown_Producer_Id                     = 59,
	Reassignment_In_Progress                = 60,
	Delegation_Token_Auth_Disabled          = 61,
	Delegation_Token_Not_Found              = 62,
	Delegation_Token_Owner_Mismatch         = 63,
	Delegation_Token_Request_Not_Allowed    = 64,
	Delegation_Token_Authorization_Failed   = 65,
	Delegation_Token_Expired                = 66,
	Invalid_Principal_Type                  = 67,
	Non_Empty_Group                         = 68,
	Group_Id_Not_Found                      = 69,
	Fetch_Session_Id_Not_Found              = 70,
	Invalid_Fetch_Session_Epoch             = 71,
	Listener_Not_Found                      = 72,
	Topic_Deletion_Disabled                 = 73,
	Fenced_Leader_Epoch                     = 74,
	Unknown_Leader_Epoch                    = 75,
	Unsupported_Compression_Type            = 76,
	Stale_Broker_Epoch                      = 77,
	Offset_Not_Available                    = 78,
	Member_Id_Required                      = 79,
	Preferred_Leader_Not_Available          = 80,
	Group_Max_Size_Reached                  = 81,
	Fenced_Instance_Id                      = 82,
	Eligible_Leaders_Not_Available          = 83,
	Election_Not_Needed                     = 84,
	No_Reassignment_In_Progress             = 85,
	Group_Subscribed_To_Topic               = 86,
	Invalid_Record                          = 87,
	Unstable_Offset_Commit                  = 88,
	Throttling_Quota_Exceeded               = 89,
	Producer_Fenced                         = 90,
	Resource_Not_Found                      = 91,
	Duplicate_Resource                      = 92,
	Unacceptable_Credential                 = 93,
	Inconsistent_Voter_Set                  = 94,
	Invalid_Update_Version                  = 95,
	Feature_Update_Failed                   = 96,
	Principal_Deserialization_Failure       = 97,
	Snapshot_Not_Found                      = 98,
	Position_Out_Of_Range                   = 99,
	Unknown_Topic_Id                        = 100,
	Duplicate_Broker_Registration           = 101,
	Broker_Id_Not_Registered                = 102,
	Inconsistent_Topic_Id                   = 103,
	Inconsistent_Cluster_Id                 = 104,
	Transactional_Id_Not_Found              = 105,
	Fetch_Session_Topic_Id_Error            = 106,
	Ineligible_Replica                      = 107,
	New_Leader_Elected                      = 108,
	Offset_Moved_To_Tiered_Storage          = 109,
	Fenced_Member_Epoch                     = 110,
	Unreleased_Instance_Id                  = 111,
	Unsupported_Assignor                    = 112,
	Stale_Member_Epoch                      = 113,
	Mismatched_Endpoint_Type                = 114,
	Unsupported_Endpoint_Type               = 115,
	Unknown_Controller_Id                   = 116,
	Unknown_Sub_Topic_Id                    = 117,
	Share_Session_Not_Found                 = 118,
	Invalid_Share_Session_Epoch             = 119,
	Fenced_State_Epoch                      = 120,
	Invalid_Voter_Key                       = 121,
	Duplicate_Voter                         = 122,
	Voter_Not_Found                         = 123,
	Invalid_Regular_Expression              = 124,
	Reassignment_Already_In_Progress        = 125,
	Telemetry_Too_Large                     = 126,
}

// error_to_string formats the Error as "[code] Title: description". The
// returned string is allocated using the provided allocator and owned by the
// caller.
error_to_string :: proc(e: Error, allocator := context.allocator) -> string {
	return fmt.aprintf("[%d] %s: %s", i16(e), error_title(e), error_description(e), allocator = allocator)
}

// error_is_timeout returns true if the error was due to a timeout.
error_is_timeout :: proc(e: Error) -> bool {
	return e == .Request_Timed_Out
}

// error_is_temporary returns true if the operation that generated the error
// may succeed if retried at a later time. Kafka error documentation specifies
// these as "retriable".
// https://kafka.apache.org/protocol#protocol_error_codes
error_is_temporary :: proc(e: Error) -> bool {
	#partial switch e {
	case .Invalid_Message,
	     .Unknown_Topic_Or_Partition,
	     .Leader_Not_Available,
	     .Not_Leader_For_Partition,
	     .Request_Timed_Out,
	     .Network_Exception,
	     .Group_Load_In_Progress,
	     .Group_Coordinator_Not_Available,
	     .Not_Coordinator_For_Group,
	     .Not_Enough_Replicas,
	     .Not_Enough_Replicas_After_Append,
	     .Not_Controller,
	     .Kafka_Storage_Error,
	     .Fetch_Session_Id_Not_Found,
	     .Invalid_Fetch_Session_Epoch,
	     .Listener_Not_Found,
	     .Fenced_Leader_Epoch,
	     .Unknown_Leader_Epoch,
	     .Offset_Not_Available,
	     .Preferred_Leader_Not_Available,
	     .Eligible_Leaders_Not_Available,
	     .Election_Not_Needed,
	     .No_Reassignment_In_Progress,
	     .Group_Subscribed_To_Topic,
	     .Unstable_Offset_Commit,
	     .Throttling_Quota_Exceeded,
	     .Unknown_Topic_Id,
	     .Inconsistent_Topic_Id,
	     .Fetch_Session_Topic_Id_Error:
		return true
	}
	return false
}

// error_title returns a human readable title for the error.
error_title :: proc(e: Error) -> string {
	#partial switch e {
	case .Unknown:                              return "Unknown"
	case .Offset_Out_Of_Range:                  return "Offset Out Of Range"
	case .Invalid_Message:                      return "Invalid Message"
	case .Unknown_Topic_Or_Partition:           return "Unknown Topic Or Partition"
	case .Invalid_Message_Size:                 return "Invalid Message Size"
	case .Leader_Not_Available:                 return "Leader Not Available"
	case .Not_Leader_For_Partition:             return "Not Leader For Partition"
	case .Request_Timed_Out:                    return "Request Timed Out"
	case .Broker_Not_Available:                 return "Broker Not Available"
	case .Replica_Not_Available:                return "Replica Not Available"
	case .Message_Size_Too_Large:               return "Message Size Too Large"
	case .Stale_Controller_Epoch:               return "Stale Controller Epoch"
	case .Offset_Metadata_Too_Large:            return "Offset Metadata Too Large"
	case .Group_Load_In_Progress:               return "Group Load In Progress"
	case .Group_Coordinator_Not_Available:      return "Group Coordinator Not Available"
	case .Not_Coordinator_For_Group:            return "Not Coordinator For Group"
	case .Invalid_Topic:                        return "Invalid Topic"
	case .Record_List_Too_Large:                return "Record List Too Large"
	case .Not_Enough_Replicas:                  return "Not Enough Replicas"
	case .Not_Enough_Replicas_After_Append:     return "Not Enough Replicas After Append"
	case .Invalid_Required_Acks:                return "Invalid Required Acks"
	case .Illegal_Generation:                   return "Illegal Generation"
	case .Inconsistent_Group_Protocol:          return "Inconsistent Group Protocol"
	case .Invalid_Group_Id:                     return "Invalid Group ID"
	case .Unknown_Member_Id:                    return "Unknown Member ID"
	case .Invalid_Session_Timeout:              return "Invalid Session Timeout"
	case .Rebalance_In_Progress:                return "Rebalance In Progress"
	case .Invalid_Commit_Offset_Size:           return "Invalid Commit Offset Size"
	case .Topic_Authorization_Failed:           return "Topic Authorization Failed"
	case .Group_Authorization_Failed:           return "Group Authorization Failed"
	case .Cluster_Authorization_Failed:         return "Cluster Authorization Failed"
	case .Invalid_Timestamp:                    return "Invalid Timestamp"
	case .Unsupported_Sasl_Mechanism:           return "Unsupported SASL Mechanism"
	case .Illegal_Sasl_State:                   return "Illegal SASL State"
	case .Unsupported_Version:                  return "Unsupported Version"
	case .Topic_Already_Exists:                 return "Topic Already Exists"
	case .Invalid_Partition_Number:             return "Invalid Partition Number"
	case .Invalid_Replication_Factor:           return "Invalid Replication Factor"
	case .Invalid_Replica_Assignment:           return "Invalid Replica Assignment"
	case .Invalid_Configuration:                return "Invalid Configuration"
	case .Not_Controller:                       return "Not Controller"
	case .Invalid_Request:                      return "Invalid Request"
	case .Unsupported_For_Message_Format:       return "Unsupported For Message Format"
	case .Policy_Violation:                     return "Policy Violation"
	case .Out_Of_Order_Sequence_Number:         return "Out Of Order Sequence Number"
	case .Duplicate_Sequence_Number:            return "Duplicate Sequence Number"
	case .Invalid_Producer_Epoch:               return "Invalid Producer Epoch"
	case .Invalid_Transaction_State:            return "Invalid Transaction State"
	case .Invalid_Producer_Id_Mapping:          return "Invalid Producer ID Mapping"
	case .Invalid_Transaction_Timeout:          return "Invalid Transaction Timeout"
	case .Concurrent_Transactions:              return "Concurrent Transactions"
	case .Transaction_Coordinator_Fenced:       return "Transaction Coordinator Fenced"
	case .Transactional_Id_Authorization_Failed:return "Transactional ID Authorization Failed"
	case .Security_Disabled:                    return "Security Disabled"
	case .Broker_Authorization_Failed:          return "Broker Authorization Failed"
	case .Kafka_Storage_Error:                  return "Kafka Storage Error"
	case .Log_Dir_Not_Found:                    return "Log Dir Not Found"
	case .Sasl_Authentication_Failed:           return "SASL Authentication Failed"
	case .Unknown_Producer_Id:                  return "Unknown Producer ID"
	case .Reassignment_In_Progress:             return "Reassignment In Progress"
	case .Delegation_Token_Auth_Disabled:       return "Delegation Token Auth Disabled"
	case .Delegation_Token_Not_Found:           return "Delegation Token Not Found"
	case .Delegation_Token_Owner_Mismatch:      return "Delegation Token Owner Mismatch"
	case .Delegation_Token_Request_Not_Allowed: return "Delegation Token Request Not Allowed"
	case .Delegation_Token_Authorization_Failed:return "Delegation Token Authorization Failed"
	case .Delegation_Token_Expired:             return "Delegation Token Expired"
	case .Invalid_Principal_Type:               return "Invalid Principal Type"
	case .Non_Empty_Group:                      return "Non Empty Group"
	case .Group_Id_Not_Found:                   return "Group ID Not Found"
	case .Fetch_Session_Id_Not_Found:           return "Fetch Session ID Not Found"
	case .Invalid_Fetch_Session_Epoch:          return "Invalid Fetch Session Epoch"
	case .Listener_Not_Found:                   return "Listener Not Found"
	case .Topic_Deletion_Disabled:              return "Topic Deletion Disabled"
	case .Fenced_Leader_Epoch:                  return "Fenced Leader Epoch"
	case .Unknown_Leader_Epoch:                 return "Unknown Leader Epoch"
	case .Unsupported_Compression_Type:         return "Unsupported Compression Type"
	case .Member_Id_Required:                   return "Member ID Required"
	case .Fenced_Instance_Id:                   return "Fenced Instance ID"
	case .Eligible_Leaders_Not_Available:       return "Eligible Leader Not Available"
	case .Election_Not_Needed:                  return "Election Not Needed"
	case .No_Reassignment_In_Progress:          return "No Reassignment In Progress"
	case .Group_Subscribed_To_Topic:            return "Group Subscribed To Topic"
	case .Invalid_Record:                       return "Invalid Record"
	case .Unstable_Offset_Commit:               return "Unstable Offset Commit"
	case .Throttling_Quota_Exceeded:            return "Throttling Quota Exceeded"
	case .Producer_Fenced:                      return "Producer Fenced"
	case .Resource_Not_Found:                   return "Resource Not Found"
	case .Duplicate_Resource:                   return "Duplicate Resource"
	case .Unacceptable_Credential:              return "Unacceptable Credential"
	case .Inconsistent_Voter_Set:               return "Inconsistent Voter Set"
	case .Invalid_Update_Version:               return "Invalid Update Version"
	case .Feature_Update_Failed:                return "Feature Update Failed"
	case .Principal_Deserialization_Failure:    return "Principal Deserialization Failure"
	case .Snapshot_Not_Found:                   return "Snapshot Not Found"
	case .Position_Out_Of_Range:                return "Position Out Of Range"
	case .Unknown_Topic_Id:                     return "Unknown Topic ID"
	case .Duplicate_Broker_Registration:        return "Duplicate Broker Registration"
	case .Broker_Id_Not_Registered:             return "Broker ID Not Registered"
	case .Inconsistent_Topic_Id:                return "Inconsistent Topic ID"
	case .Inconsistent_Cluster_Id:              return "Inconsistent Cluster ID"
	case .Transactional_Id_Not_Found:           return "Transactional ID Not Found"
	case .Fetch_Session_Topic_Id_Error:         return "Fetch Session Topic ID Error"
	}
	return ""
}

// error_description returns a human readable description of cause of the error.
error_description :: proc(e: Error) -> string {
	#partial switch e {
	case .Unknown:
		return "an unexpected server error occurred"
	case .Offset_Out_Of_Range:
		return "the requested offset is outside the range of offsets maintained by the server for the given topic/partition"
	case .Invalid_Message:
		return "the message contents does not match its CRC"
	case .Unknown_Topic_Or_Partition:
		return "the request is for a topic or partition that does not exist on this broker"
	case .Invalid_Message_Size:
		return "the message has a negative size"
	case .Leader_Not_Available:
		return "the cluster is in the middle of a leadership election and there is currently no leader for this partition and hence it is unavailable for writes"
	case .Not_Leader_For_Partition:
		return "the client attempted to send messages to a replica that is not the leader for some partition, the client's metadata are likely out of date"
	case .Request_Timed_Out:
		return "the request exceeded the user-specified time limit in the request"
	case .Broker_Not_Available:
		return "not a client facing error and is used mostly by tools when a broker is not alive"
	case .Replica_Not_Available:
		return "a replica is expected on a broker, but is not (this can be safely ignored)"
	case .Message_Size_Too_Large:
		return "the server has a configurable maximum message size to avoid unbounded memory allocation and the client attempted to produce a message larger than this maximum"
	case .Stale_Controller_Epoch:
		return "internal error code for broker-to-broker communication"
	case .Offset_Metadata_Too_Large:
		return "the client specified a string larger than configured maximum for offset metadata"
	case .Group_Load_In_Progress:
		return "the broker returns this error code for an offset fetch request if it is still loading offsets (after a leader change for that offsets topic partition), or in response to group membership requests (such as heartbeats) when group metadata is being loaded by the coordinator"
	case .Group_Coordinator_Not_Available:
		return "the broker returns this error code for group coordinator requests, offset commits, and most group management requests if the offsets topic has not yet been created, or if the group coordinator is not active"
	case .Not_Coordinator_For_Group:
		return "the broker returns this error code if it receives an offset fetch or commit request for a group that it is not a coordinator for"
	case .Invalid_Topic:
		return "a request which attempted to access an invalid topic (e.g. one which has an illegal name), or if an attempt was made to write to an internal topic (such as the consumer offsets topic)"
	case .Record_List_Too_Large:
		return "a message batch in a produce request exceeds the maximum configured segment size"
	case .Not_Enough_Replicas:
		return "the number of in-sync replicas is lower than the configured minimum and requiredAcks is -1"
	case .Not_Enough_Replicas_After_Append:
		return "the message was written to the log, but with fewer in-sync replicas than required."
	case .Invalid_Required_Acks:
		return "the requested requiredAcks is invalid (anything other than -1, 1, or 0)"
	case .Illegal_Generation:
		return "the generation id provided in the request is not the current generation"
	case .Inconsistent_Group_Protocol:
		return "the member provided a protocol type or set of protocols which is not compatible with the current group"
	case .Invalid_Group_Id:
		return "the group id is empty or null"
	case .Unknown_Member_Id:
		return "the member id is not in the current generation"
	case .Invalid_Session_Timeout:
		return "the requested session timeout is outside of the allowed range on the broker"
	case .Rebalance_In_Progress:
		return "the coordinator has begun rebalancing the group, the client should rejoin the group"
	case .Invalid_Commit_Offset_Size:
		return "an offset commit was rejected because of oversize metadata"
	case .Topic_Authorization_Failed:
		return "the client is not authorized to access the requested topic"
	case .Group_Authorization_Failed:
		return "the client is not authorized to access a particular group id"
	case .Cluster_Authorization_Failed:
		return "the client is not authorized to use an inter-broker or administrative API"
	case .Invalid_Timestamp:
		return "the timestamp of the message is out of acceptable range"
	case .Unsupported_Sasl_Mechanism:
		return "the broker does not support the requested SASL mechanism"
	case .Illegal_Sasl_State:
		return "the request is not valid given the current SASL state"
	case .Unsupported_Version:
		return "the version of API is not supported"
	case .Topic_Already_Exists:
		return "a topic with this name already exists"
	case .Invalid_Partition_Number:
		return "the number of partitions is invalid"
	case .Invalid_Replication_Factor:
		return "the replication-factor is invalid"
	case .Invalid_Replica_Assignment:
		return "the replica assignment is invalid"
	case .Invalid_Configuration:
		return "the configuration is invalid"
	case .Not_Controller:
		return "this is not the correct controller for this cluster"
	case .Invalid_Request:
		return "this most likely occurs because of a request being malformed by the client library or the message was sent to an incompatible broker, se the broker logs for more details"
	case .Unsupported_For_Message_Format:
		return "the message format version on the broker does not support the request"
	case .Policy_Violation:
		return "the request parameters do not satisfy the configured policy"
	case .Out_Of_Order_Sequence_Number:
		return "the broker received an out of order sequence number"
	case .Duplicate_Sequence_Number:
		return "the broker received a duplicate sequence number"
	case .Invalid_Producer_Epoch:
		return "the producer attempted an operation with an old epoch, either there is a newer producer with the same transactional ID, or the producer's transaction has been expired by the broker"
	case .Invalid_Transaction_State:
		return "the producer attempted a transactional operation in an invalid state"
	case .Invalid_Producer_Id_Mapping:
		return "the producer attempted to use a producer id which is not currently assigned to its transactional ID"
	case .Invalid_Transaction_Timeout:
		return "the transaction timeout is larger than the maximum value allowed by the broker (as configured by max.transaction.timeout.ms)"
	case .Concurrent_Transactions:
		return "the producer attempted to update a transaction while another concurrent operation on the same transaction was ongoing"
	case .Transaction_Coordinator_Fenced:
		return "the transaction coordinator sending a WriteTxnMarker is no longer the current coordinator for a given producer"
	case .Transactional_Id_Authorization_Failed:
		return "the transactional ID authorization failed"
	case .Security_Disabled:
		return "the security features are disabled"
	case .Broker_Authorization_Failed:
		return "the broker authorization failed"
	case .Kafka_Storage_Error:
		return "disk error when trying to access log file on the disk"
	case .Log_Dir_Not_Found:
		return "the user-specified log directory is not found in the broker config"
	case .Sasl_Authentication_Failed:
		return "SASL Authentication failed"
	case .Unknown_Producer_Id:
		return "the broker could not locate the producer metadata associated with the producer ID"
	case .Reassignment_In_Progress:
		return "a partition reassignment is in progress"
	case .Delegation_Token_Auth_Disabled:
		return "delegation token feature is not enabled"
	case .Delegation_Token_Not_Found:
		return "delegation token is not found on server"
	case .Delegation_Token_Owner_Mismatch:
		return "specified principal is not valid owner/renewer"
	case .Delegation_Token_Request_Not_Allowed:
		return "delegation token requests are not allowed on plaintext/1-way ssl channels and on delegation token authenticated channels"
	case .Delegation_Token_Authorization_Failed:
		return "delegation token authorization failed"
	case .Delegation_Token_Expired:
		return "delegation token is expired"
	case .Invalid_Principal_Type:
		return "supplied principaltype is not supported"
	case .Non_Empty_Group:
		return "the group is not empty"
	case .Group_Id_Not_Found:
		return "the group ID does not exist"
	case .Fetch_Session_Id_Not_Found:
		return "the fetch session ID was not found"
	case .Invalid_Fetch_Session_Epoch:
		return "the fetch session epoch is invalid"
	case .Listener_Not_Found:
		return "there is no listener on the leader broker that matches the listener on which metadata request was processed"
	case .Topic_Deletion_Disabled:
		return "topic deletion is disabled"
	case .Fenced_Leader_Epoch:
		return "the leader epoch in the request is older than the epoch on the broker"
	case .Unknown_Leader_Epoch:
		return "the leader epoch in the request is newer than the epoch on the broker"
	case .Unsupported_Compression_Type:
		return "the requesting client does not support the compression type of given partition"
	case .Member_Id_Required:
		return "the group member needs to have a valid member id before actually entering a consumer group"
	case .Fenced_Instance_Id:
		return "the broker rejected this static consumer since another consumer with the same group.instance.id has registered with a different member.id"
	case .Eligible_Leaders_Not_Available:
		return "eligible topic partition leaders are not available"
	case .Election_Not_Needed:
		return "leader election not needed for topic partition"
	case .No_Reassignment_In_Progress:
		return "no partition reassignment is in progress"
	case .Group_Subscribed_To_Topic:
		return "deleting offsets of a topic is forbidden while the consumer group is actively subscribed to it"
	case .Invalid_Record:
		return "this record has failed the validation on broker and hence be rejected"
	case .Unstable_Offset_Commit:
		return "there are unstable offsets that need to be cleared"
	case .Throttling_Quota_Exceeded:
		return "The throttling quota has been exceeded"
	case .Producer_Fenced:
		return "There is a newer producer with the same transactionalId which fences the current one"
	case .Resource_Not_Found:
		return "A request illegally referred to a resource that does not exist"
	case .Duplicate_Resource:
		return "A request illegally referred to the same resource twice"
	case .Unacceptable_Credential:
		return "Requested credential would not meet criteria for acceptability"
	case .Inconsistent_Voter_Set:
		return "Indicates that the either the sender or recipient of a voter-only request is not one of the expected voters"
	case .Invalid_Update_Version:
		return "The given update version was invalid"
	case .Feature_Update_Failed:
		return "Unable to update finalized features due to an unexpected server error"
	case .Principal_Deserialization_Failure:
		return "Request principal deserialization failed during forwarding. This indicates an internal error on the broker cluster security setup"
	case .Snapshot_Not_Found:
		return "Requested snapshot was not found"
	case .Position_Out_Of_Range:
		return "Requested position is not greater than or equal to zero, and less than the size of the snapshot"
	case .Unknown_Topic_Id:
		return "This server does not host this topic ID"
	case .Duplicate_Broker_Registration:
		return "This broker ID is already in use"
	case .Broker_Id_Not_Registered:
		return "The given broker ID was not registered"
	case .Inconsistent_Topic_Id:
		return "The log's topic ID did not match the topic ID in the request"
	case .Inconsistent_Cluster_Id:
		return "The clusterId in the request does not match that found on the server"
	case .Transactional_Id_Not_Found:
		return "The transactionalId could not be found"
	case .Fetch_Session_Topic_Id_Error:
		return "The fetch session encountered inconsistent topic ID usage"
	}
	return ""
}

// make_error builds an Error from a wire-level error code and an optional
// broker-provided message. A code of 0 indicates success and yields .None.
// If a message is provided it is folded into the formatted output; the
// returned string (when non-empty) is allocated using the provided allocator
// and owned by the caller.
make_error :: proc(code: i16, message: string, allocator := context.allocator) -> (e: Error, formatted: string) {
	e = Error(code)
	if e == .None || message == "" {
		return
	}
	formatted = fmt.aprintf(
		"[%d] %s: %s: %s",
		i16(e), error_title(e), error_description(e), message,
		allocator = allocator,
	)
	return
}
