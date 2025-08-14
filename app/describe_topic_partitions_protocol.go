package main

import (
	"encoding/binary"
	"io"
)

// describe_topic_partitions_protocol.go contains the Go structs that map to
// the schema of the Kafka DescribeTopicPartitions API request and response objects.

// DescribeTopicPartitionsRequestV0 is the request structure.
type DescribeTopicPartitionsRequestV0 struct {
	TopicNames []string
}

// ReadFrom deserializes the request from a ByteReader, implementing the Decoder interface.
func (r *DescribeTopicPartitionsRequestV0) ReadFrom(reader *ByteReader) error {
	// Flexible versions are tagged. Read and discard the tagged fields byte.
	if _, err := reader.ReadInt8(); err != nil {
		return err
	}

	topicCount, err := ReadCompactArrayLen(reader)
	if err != nil {
		return err
	}
	if topicCount >= 0 {
		r.TopicNames = make([]string, topicCount)
		for i := 0; i < topicCount; i++ {
			topicName, err := ReadCompactString(reader)
			if err != nil {
				return err
			}
			r.TopicNames[i] = topicName

			// Read and discard the tagged fields byte for the topic name.
			if _, err := reader.ReadInt8(); err != nil {
				return err
			}
		}
	}
	return nil
}

// DescribeTopicPartitionsResponseV0 is the top-level response structure.
type DescribeTopicPartitionsResponseV0 struct {
	ThrottleTimeMs int32
	Topics         []DescribeTopicPartitionsResponseTopicV0
}

// WriteTo serializes the response to a writer, implementing the standard io.WriterTo interface.
func (r *DescribeTopicPartitionsResponseV0) WriteTo(w io.Writer) (int64, error) {
	var totalBytes int64

	if err := binary.Write(w, binary.BigEndian, r.ThrottleTimeMs); err != nil {
		return totalBytes, err
	}
	totalBytes += 4

	n, err := writeCompactArrayLength(w, len(r.Topics))
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	for _, topic := range r.Topics {
		if err := binary.Write(w, binary.BigEndian, topic.ErrorCode); err != nil {
			return totalBytes, err
		}
		totalBytes += 2

		n, err := writeCompactString(w, topic.Name)
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}

		n, err = w.Write(topic.TopicID[:])
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}

		if err := binary.Write(w, binary.BigEndian, byte(0)); err != nil { // IsInternal
			return totalBytes, err
		}
		totalBytes += 1

		n, err = writeCompactArrayLength(w, len(topic.Partitions))
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}
		for _, part := range topic.Partitions {
			if err := binary.Write(w, binary.BigEndian, part.ErrorCode); err != nil {
				return totalBytes, err
			}
			totalBytes += 2
			if err := binary.Write(w, binary.BigEndian, part.PartitionIndex); err != nil {
				return totalBytes, err
			}
			totalBytes += 4
			if err := binary.Write(w, binary.BigEndian, part.LeaderID); err != nil {
				return totalBytes, err
			}
			totalBytes += 4
			if err := binary.Write(w, binary.BigEndian, part.LeaderEpoch); err != nil {
				return totalBytes, err
			}
			totalBytes += 4

			n, err = writeCompactArrayLength(w, len(part.ReplicaNodes))
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
			for _, node := range part.ReplicaNodes {
				if err := binary.Write(w, binary.BigEndian, node); err != nil {
					return totalBytes, err
				}
				totalBytes += 4
			}
			n, err = writeCompactArrayLength(w, len(part.IsrNodes))
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
			for _, node := range part.IsrNodes {
				if err := binary.Write(w, binary.BigEndian, node); err != nil {
					return totalBytes, err
				}
				totalBytes += 4
			}

			n, err = writeCompactArrayLength(w, 0) // ELR
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
			n, err = writeCompactArrayLength(w, 0) // Last Known ELR
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
			n, err = writeCompactArrayLength(w, 0) // OfflineReplicas
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
			n, err = writeUvarint(w, 0) // Partition Tagged Fields
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
		}

		var authorizedOps int32 = 0x0df8
		if topic.ErrorCode == UnknownTopicOrPartitionError {
			authorizedOps = 0
		}
		if err := binary.Write(w, binary.BigEndian, authorizedOps); err != nil {
			return totalBytes, err
		}
		totalBytes += 4

		n, err = writeUvarint(w, 0) // Topic Tagged Fields
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}
	}

	if err := binary.Write(w, binary.BigEndian, byte(0xff)); err != nil {
		return totalBytes, err
	}
	totalBytes += 1

	n, err = writeUvarint(w, 0)
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	return totalBytes, nil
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
