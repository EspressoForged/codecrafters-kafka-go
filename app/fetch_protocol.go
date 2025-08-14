package main

import (
	"encoding/binary"
	"io"
)

// fetch_protocol.go contains the Go structs that map to the schema of the Kafka
// Fetch API request and response objects for version 16.

// FetchRequestV16 is the request structure.
type FetchRequestV16 struct {
	MaxWaitMS       int32
	MinBytes        int32
	MaxBytes        int32
	IsolationLevel  int8
	SessionID       int32
	SessionEpoch    int32
	Topics          []FetchRequestTopic
	ForgottenTopics []FetchRequestForgottenTopicsData
	RackId          string
}

// ReadFrom deserializes the request from a ByteReader, implementing the Decoder interface.
func (r *FetchRequestV16) ReadFrom(reader *ByteReader) error {
	var err error
	// Tagged fields byte
	if _, err = reader.ReadInt8(); err != nil {
		return err
	}
	if r.MaxWaitMS, err = reader.ReadInt32(); err != nil {
		return err
	}
	if r.MinBytes, err = reader.ReadInt32(); err != nil {
		return err
	}
	if r.MaxBytes, err = reader.ReadInt32(); err != nil {
		return err
	}
	if r.IsolationLevel, err = reader.ReadInt8(); err != nil {
		return err
	}
	if r.SessionID, err = reader.ReadInt32(); err != nil {
		return err
	}
	if r.SessionEpoch, err = reader.ReadInt32(); err != nil {
		return err
	}

	// Read topics
	topicsCount, err := ReadCompactArrayLen(reader)
	if err != nil {
		return err
	}
	if topicsCount >= 0 {
		r.Topics = make([]FetchRequestTopic, topicsCount)
		for i := 0; i < topicsCount; i++ {
			if r.Topics[i].TopicID, err = reader.ReadUUID(); err != nil {
				return err
			}
			partitionsCount, err := ReadCompactArrayLen(reader)
			if err != nil {
				return err
			}
			if partitionsCount >= 0 {
				r.Topics[i].Partitions = make([]FetchRequestPartition, partitionsCount)
				for j := 0; j < partitionsCount; j++ {
					if r.Topics[i].Partitions[j].Partition, err = reader.ReadInt32(); err != nil {
						return err
					}
					if r.Topics[i].Partitions[j].CurrentLeaderEpoch, err = reader.ReadInt32(); err != nil {
						return err
					}
					if r.Topics[i].Partitions[j].FetchOffset, err = reader.ReadInt64(); err != nil {
						return err
					}
					if r.Topics[i].Partitions[j].LastFetchedEpoch, err = reader.ReadInt32(); err != nil {
						return err
					}
					if r.Topics[i].Partitions[j].LogStartOffset, err = reader.ReadInt64(); err != nil {
						return err
					}
					if r.Topics[i].Partitions[j].PartitionMaxBytes, err = reader.ReadInt32(); err != nil {
						return err
					}
				}
			}
		}
	}

	// Read forgotten topics
	forgottenTopicsCount, err := ReadCompactArrayLen(reader)
	if err != nil {
		return err
	}
	if forgottenTopicsCount >= 0 {
		r.ForgottenTopics = make([]FetchRequestForgottenTopicsData, forgottenTopicsCount)
		for i := 0; i < forgottenTopicsCount; i++ {
			if r.ForgottenTopics[i].TopicID, err = reader.ReadUUID(); err != nil {
				return err
			}
			partitionsToForget, err := ReadCompactArrayLen(reader)
			if err != nil {
				return err
			}
			if partitionsToForget >= 0 {
				r.ForgottenTopics[i].Partitions = make([]int32, partitionsToForget)
				for j := 0; j < partitionsToForget; j++ {
					if r.ForgottenTopics[i].Partitions[j], err = reader.ReadInt32(); err != nil {
						return err
					}
				}
			}
		}
	}

	// Read RackId
	if r.RackId, err = ReadCompactString(reader); err != nil {
		return err
	}

	return nil
}

// FetchRequestTopic defines the topics to fetch in a FetchRequest.
type FetchRequestTopic struct {
	TopicID    UUID
	Partitions []FetchRequestPartition
}

// FetchRequestPartition defines the partitions to fetch within a topic.
type FetchRequestPartition struct {
	Partition          int32
	CurrentLeaderEpoch int32
	FetchOffset        int64
	LastFetchedEpoch   int32
	LogStartOffset     int64
	PartitionMaxBytes  int32
}

// FetchRequestForgottenTopicsData defines topics to remove in an incremental fetch request.
type FetchRequestForgottenTopicsData struct {
	TopicID    UUID
	Partitions []int32
}

// FetchResponseV16 is the top-level response structure for a Fetch request.
type FetchResponseV16 struct {
	ThrottleTimeMS int32
	ErrorCode      int16
	SessionID      int32
	Responses      []FetchResponseTopicV16
}

// WriteTo serializes the response to a writer, implementing the standard io.WriterTo interface.
func (r *FetchResponseV16) WriteTo(w io.Writer) (int64, error) {
	var totalBytes int64

	if err := binary.Write(w, binary.BigEndian, r.ThrottleTimeMS); err != nil {
		return totalBytes, err
	}
	totalBytes += 4

	if err := binary.Write(w, binary.BigEndian, r.ErrorCode); err != nil {
		return totalBytes, err
	}
	totalBytes += 2

	if err := binary.Write(w, binary.BigEndian, r.SessionID); err != nil {
		return totalBytes, err
	}
	totalBytes += 4

	n, err := writeCompactArrayLength(w, len(r.Responses))
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	for _, topicResp := range r.Responses {
		n, err := w.Write(topicResp.TopicID[:])
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}

		n, err = writeCompactArrayLength(w, len(topicResp.Partitions))
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}

		for _, partResp := range topicResp.Partitions {
			if err := binary.Write(w, binary.BigEndian, partResp.PartitionIndex); err != nil {
				return totalBytes, err
			}
			totalBytes += 4
			if err := binary.Write(w, binary.BigEndian, partResp.ErrorCode); err != nil {
				return totalBytes, err
			}
			totalBytes += 2
			if err := binary.Write(w, binary.BigEndian, partResp.HighWatermark); err != nil {
				return totalBytes, err
			}
			totalBytes += 8
			if err := binary.Write(w, binary.BigEndian, partResp.LastStableOffset); err != nil {
				return totalBytes, err
			}
			totalBytes += 8
			if err := binary.Write(w, binary.BigEndian, partResp.LogStartOffset); err != nil {
				return totalBytes, err
			}
			totalBytes += 8

			// Aborted Transactions: empty array.
			n, err := writeCompactArrayLength(w, 0)
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}

			// Preferred Read Replica: default -1.
			if err := binary.Write(w, binary.BigEndian, int32(-1)); err != nil {
				return totalBytes, err
			}
			totalBytes += 4

			// Records (as CompactBytes).
			n, err = WriteCompactBytes(w, partResp.Records)
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}

			// Partition Tagged Fields.
			n, err = writeUvarint(w, 0)
			totalBytes += int64(n)
			if err != nil {
				return totalBytes, err
			}
		}

		// Topic Tagged Fields.
		n, err = writeUvarint(w, 0)
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}
	}

	// Top-level Tagged Fields.
	n, err = writeUvarint(w, 0)
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	return totalBytes, nil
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
