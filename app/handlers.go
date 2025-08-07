package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
)

// handleApiVersions processes an ApiVersions request and sends a response.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
		logger.Warn("unsupported ApiVersions version requested", "version", header.ApiVersion)
		return sendUnsupportedVersionResponse(conn, header.CorrelationID)
	}
	logger.Info("sending valid ApiVersions response", "version", header.ApiVersion)
	return sendValidApiVersionsResponse(conn, header.CorrelationID)
}

// sendValidApiVersionsResponse constructs and sends a successful ApiVersions response.
func sendValidApiVersionsResponse(conn net.Conn, correlationID int32) error {
	supportedAPIs := []ApiVersion{
		{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
		{ApiKey: DescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
	}

	responseBody := new(bytes.Buffer)
	binary.Write(responseBody, binary.BigEndian, NoError)
	writeUvarint(responseBody, uint64(len(supportedAPIs)+1))

	for _, apiKey := range supportedAPIs {
		binary.Write(responseBody, binary.BigEndian, apiKey.ApiKey)
		binary.Write(responseBody, binary.BigEndian, apiKey.MinVersion)
		binary.Write(responseBody, binary.BigEndian, apiKey.MaxVersion)
		writeUvarint(responseBody, 0)
	}

	binary.Write(responseBody, binary.BigEndian, int32(0)) // ThrottleTimeMs
	writeUvarint(responseBody, 0)                          // Top-level Tagged Fields

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}

// sendUnsupportedVersionResponse constructs and sends an error response for an unsupported version.
func sendUnsupportedVersionResponse(conn net.Conn, correlationID int32) error {
	responseBody := new(bytes.Buffer)
	binary.Write(responseBody, binary.BigEndian, UnsupportedVersion)
	writeUvarint(responseBody, 1)                          // Empty array
	binary.Write(responseBody, binary.BigEndian, int32(0)) // ThrottleTimeMs
	writeUvarint(responseBody, 0)                          // Top-level Tagged Fields

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}

// handleDescribeTopicPartitions handles requests for topic and partition metadata.
func handleDescribeTopicPartitions(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// 1. Decode the request body to get topic names
	var topicCount int32
	binary.Read(r, binary.BigEndian, &topicCount)
	req := DescribeTopicPartitionsRequestV0{
		TopicNames: make([]string, topicCount),
	}
	for i := 0; i < int(topicCount); i++ {
		var nameLen int16
		binary.Read(r, binary.BigEndian, &nameLen)
		nameBytes := make([]byte, nameLen)
		r.Read(nameBytes)
		req.TopicNames[i] = string(nameBytes)
	}

	// 2. Build the response by querying the cache
	resp := DescribeTopicPartitionsResponseV0{
		Topics: make([]DescribeTopicPartitionsResponseTopicV0, len(req.TopicNames)),
	}

	for i, topicName := range req.TopicNames {
		if topicData, ok := cache.Topics[topicName]; ok {
			// Topic is known
			partitions := make([]DescribeTopicPartitionsResponsePartitionV0, 0, len(topicData.Partitions))
			for _, pData := range topicData.Partitions {
				partitions = append(partitions, DescribeTopicPartitionsResponsePartitionV0{
					ErrorCode:      NoError,
					PartitionIndex: pData.PartitionIndex,
					LeaderID:       -1, // Not specified in log, use default
					LeaderEpoch:    -1, // Not specified in log, use default
					ReplicaNodes:   pData.Replicas,
					IsrNodes:       pData.Isr,
				})
			}

			resp.Topics[i] = DescribeTopicPartitionsResponseTopicV0{
				ErrorCode:  NoError,
				Name:       topicName,
				TopicID:    topicData.TopicID,
				Partitions: partitions,
			}
		} else {
			// Topic is unknown
			resp.Topics[i] = DescribeTopicPartitionsResponseTopicV0{
				ErrorCode:  UnknownTopicOrPartitionError,
				Name:       topicName,
				TopicID:    UUID{}, // Zero UUID
				Partitions: []DescribeTopicPartitionsResponsePartitionV0{},
			}
		}
	}

	// 3. Serialize and send the response
	responseBody := new(bytes.Buffer)
	// Write the array of topics
	binary.Write(responseBody, binary.BigEndian, int32(len(resp.Topics)))
	for _, topic := range resp.Topics {
		binary.Write(responseBody, binary.BigEndian, topic.ErrorCode)
		binary.Write(responseBody, binary.BigEndian, int16(len(topic.Name)))
		responseBody.WriteString(topic.Name)
		responseBody.Write(topic.TopicID[:])
		// Write the array of partitions for this topic
		binary.Write(responseBody, binary.BigEndian, int32(len(topic.Partitions)))
		for _, part := range topic.Partitions {
			binary.Write(responseBody, binary.BigEndian, part.ErrorCode)
			binary.Write(responseBody, binary.BigEndian, part.PartitionIndex)
			binary.Write(responseBody, binary.BigEndian, part.LeaderID)
			binary.Write(responseBody, binary.BigEndian, part.LeaderEpoch)
			// ReplicaNodes array
			binary.Write(responseBody, binary.BigEndian, int32(len(part.ReplicaNodes)))
			for _, node := range part.ReplicaNodes {
				binary.Write(responseBody, binary.BigEndian, node)
			}
			// IsrNodes array
			binary.Write(responseBody, binary.BigEndian, int32(len(part.IsrNodes)))
			for _, node := range part.IsrNodes {
				binary.Write(responseBody, binary.BigEndian, node)
			}
		}
	}

	fullResponse, err := encodeResponse(header.CorrelationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}
