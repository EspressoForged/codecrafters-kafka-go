package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
)

// describe_topic_partitions_handler.go contains the handler for the
// DescribeTopicPartitions Kafka API command.

// handleDescribeTopicPartitions correctly parses a DescribeTopicPartitions request,
// queries the metadata cache, and sends a response.
func handleDescribeTopicPartitions(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// --- Deserialize the Request ---

	reqBytes, err := io.ReadAll(r)
	if err != nil {
		logger.Error("failed to read describe topic partitions request body", "error", err)
		return err
	}
	reader := NewByteReader(reqBytes)

	// Flexible versions are tagged. Read and discard the tagged fields byte.
	if _, err := reader.ReadInt8(); err != nil {
		return err
	}

	// Read the number of topics using a varint.
	topicCount, err := reader.ReadUnsignedVarInt()
	if err != nil {
		return err
	}

	actualTopicCount := 0
	if topicCount > 0 {
		actualTopicCount = int(topicCount - 1)
	}

	req := DescribeTopicPartitionsRequestV0{TopicNames: make([]string, actualTopicCount)}
	for i := 0; i < actualTopicCount; i++ {
		// Read each topic name as a compact string.
		topicName, err := readCompactString(reader)
		if err != nil {
			return err
		}
		req.TopicNames[i] = topicName

		// Read and discard the tagged fields byte for the topic name.
		if _, err := reader.ReadInt8(); err != nil {
			return err
		}
	}

	// --- Process the Request ---

	respTopics := make([]DescribeTopicPartitionsResponseTopicV0, len(req.TopicNames))
	for i, topicName := range req.TopicNames {
		topics := cache.GetTopicsByName(topicName)
		if len(topics) == 0 {
			// Topic does not exist.
			respTopics[i] = DescribeTopicPartitionsResponseTopicV0{
				ErrorCode:  UnknownTopicOrPartitionError,
				Name:       topicName,
				TopicID:    Nil,
				Partitions: []DescribeTopicPartitionsResponsePartitionV0{},
			}
		} else {
			// Topic exists.
			topic := topics[0]
			partitionsMetadata := cache.GetTopicPartitions(topic.UUID)
			partitions := make([]DescribeTopicPartitionsResponsePartitionV0, len(partitionsMetadata))
			for j, p := range partitionsMetadata {
				partitions[j] = DescribeTopicPartitionsResponsePartitionV0{
					ErrorCode:      NoError,
					PartitionIndex: p.PartitionID,
					LeaderID:       -1,
					LeaderEpoch:    -1,
					ReplicaNodes:   p.ReplicaArray,
					IsrNodes:       p.InSyncReplicaArray,
				}
			}
			respTopics[i] = DescribeTopicPartitionsResponseTopicV0{
				ErrorCode:  NoError,
				Name:       topicName,
				TopicID:    topic.UUID,
				Partitions: partitions,
			}
		}
	}

	responseBody := new(bytes.Buffer)
	// ThrottleTimeMs
	binary.Write(responseBody, binary.BigEndian, int32(0))

	// Write the topics array using the compact array helper.
	writeCompactArrayLength(responseBody, len(respTopics))
	for _, topic := range respTopics {
		binary.Write(responseBody, binary.BigEndian, topic.ErrorCode)
		writeCompactString(responseBody, topic.Name)
		responseBody.Write(topic.TopicID[:])
		responseBody.WriteByte(0) // IsInternal (false)

		writeCompactArrayLength(responseBody, len(topic.Partitions))
		for _, part := range topic.Partitions {
			binary.Write(responseBody, binary.BigEndian, part.ErrorCode)
			binary.Write(responseBody, binary.BigEndian, part.PartitionIndex)
			binary.Write(responseBody, binary.BigEndian, part.LeaderID)
			binary.Write(responseBody, binary.BigEndian, part.LeaderEpoch)

			writeCompactArrayLength(responseBody, len(part.ReplicaNodes))
			for _, node := range part.ReplicaNodes {
				binary.Write(responseBody, binary.BigEndian, node)
			}
			writeCompactArrayLength(responseBody, len(part.IsrNodes))
			for _, node := range part.IsrNodes {
				binary.Write(responseBody, binary.BigEndian, node)
			}

			writeCompactArrayLength(responseBody, 0) // ELR
			writeCompactArrayLength(responseBody, 0) // Last Known ELR
			writeCompactArrayLength(responseBody, 0) // OfflineReplicas
			writeUvarint(responseBody, 0)            // Partition Tagged Fields
		}

		// TopicAuthorizedOperations
		binary.Write(responseBody, binary.BigEndian, int32(0x0df8))

		// Topic Tagged Fields
		writeUvarint(responseBody, 0)
	}

	// NextCursor
	responseBody.WriteByte(0xff)

	// Final top-level tagged fields buffer
	writeUvarint(responseBody, 0)

	// --- Send the Response to the Client ---

	fullResponse, err := encodeResponse(header.CorrelationID, responseBody.Bytes(), 1)
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}

// Read a compact string from a ByteReader.
func readCompactString(r *ByteReader) (string, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return "", err
	}
	if lenPlusOne == 0 {
		return "", nil // Null string
	}
	length := int(lenPlusOne - 1)
	bytes, err := r.ReadBytes(length)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}
