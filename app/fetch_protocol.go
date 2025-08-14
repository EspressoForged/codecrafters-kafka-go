package main

// fetch_protocol.go contains the Go structs that map to the schema of the Kafka
// Fetch API request and response objects for version 16.

// FetchRequestV16 is the request structure.
type FetchRequestV16 struct {
	MaxWaitMS       int32                             // The maximum time in milliseconds to wait for the response.
	MinBytes        int32                             // The minimum bytes to accumulate in the response.
	MaxBytes        int32                             // The maximum bytes to fetch.
	IsolationLevel  int8                              // This setting controls the visibility of transactional records.
	SessionID       int32                             // The fetch session ID.
	SessionEpoch    int32                             // The fetch session epoch, which is used for ordering requests in a session.
	Topics          []FetchRequestTopic               // The topics to fetch.
	ForgottenTopics []FetchRequestForgottenTopicsData // In an incremental fetch request, the partitions to remove.
	RackId          string                            // Rack ID of the consumer making this request.
}

// FetchRequestTopic defines the topics to fetch in a FetchRequest.
type FetchRequestTopic struct {
	TopicID    UUID                    // The unique topic ID.
	Partitions []FetchRequestPartition // The partitions to fetch.
}

// FetchRequestPartition defines the partitions to fetch within a topic.
type FetchRequestPartition struct {
	Partition          int32 // The partition index.
	CurrentLeaderEpoch int32 // The current leader epoch of the partition.
	FetchOffset        int64 // The message offset.
	LastFetchedEpoch   int32 // The epoch of the last fetched record or -1 if there is none.
	LogStartOffset     int64 // The earliest available offset of the follower replica. The field is only used when the request is sent by the follower.
	PartitionMaxBytes  int32 // The maximum bytes to fetch from this partition.
}

// FetchRequestForgottenTopicsData defines topics to remove in an incremental fetch request.
type FetchRequestForgottenTopicsData struct {
	TopicID    UUID    // The unique topic ID.
	Partitions []int32 // The partitions indexes to forget.
}

// FetchResponseV16 is the top-level response structure for a Fetch request.
type FetchResponseV16 struct {
	ThrottleTimeMS int32
	ErrorCode      int16
	SessionID      int32
	Responses      []FetchResponseTopicV16
}

// FetchResponseTopicV16 holds fetch results for a single topic.
type FetchResponseTopicV16 struct {
	TopicID    UUID
	Partitions []FetchResponsePartitionV16
}

// FetchResponsePartitionV16 holds fetch results for a single partition.
type FetchResponsePartitionV16 struct {
	PartitionIndex       int32
	ErrorCode            int16
	HighWatermark        int64
	LastStableOffset     int64
	LogStartOffset       int64
	AbortedTransactions  []FetchResponseAbortedTransaction
	PreferredReadReplica int32
	Records              []byte
}

// FetchResponseAbortedTransaction defines an aborted transaction.
type FetchResponseAbortedTransaction struct {
	ProducerID  int64
	FirstOffset int64
}
