package main

// describe_topic_partitions_protocol.go contains the Go structs that map to
// the schema of the Kafka DescribeTopicPartitions API request and response objects.

// DescribeTopicPartitionsRequestV0 is the request structure.
type DescribeTopicPartitionsRequestV0 struct {
	TopicNames []string
}

// DescribeTopicPartitionsResponseV0 is the top-level response structure.
type DescribeTopicPartitionsResponseV0 struct {
	Topics []DescribeTopicPartitionsResponseTopicV0
}

// DescribeTopicPartitionsResponseTopicV0 holds metadata for a single topic.
type DescribeTopicPartitionsResponseTopicV0 struct {
	ErrorCode  int16
	Name       string
	TopicID    UUID
	Partitions []DescribeTopicPartitionsResponsePartitionV0
}

// DescribeTopicPartitionsResponsePartitionV0 holds metadata for a single partition.
type DescribeTopicPartitionsResponsePartitionV0 struct {
	ErrorCode      int16
	PartitionIndex int32
	LeaderID       int32
	LeaderEpoch    int32
	ReplicaNodes   []int32
	IsrNodes       []int32
}
