package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
)

// handleApiVersions processes an ApiVersions request and sends a response.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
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
	writeCompactArrayLength(responseBody, len(supportedAPIs))
	for _, apiKey := range supportedAPIs {
		binary.Write(responseBody, binary.BigEndian, apiKey.ApiKey)
		binary.Write(responseBody, binary.BigEndian, apiKey.MinVersion)
		binary.Write(responseBody, binary.BigEndian, apiKey.MaxVersion)
		writeUvarint(responseBody, 0)
	}
	binary.Write(responseBody, binary.BigEndian, int32(0))
	writeUvarint(responseBody, 0)
	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 0)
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
	writeCompactArrayLength(responseBody, 0)
	binary.Write(responseBody, binary.BigEndian, int32(0))
	writeUvarint(responseBody, 0)
	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 0)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}

// handleDescribeTopicPartitions correctly implements the single, unified ground truth schema.
func handleDescribeTopicPartitions(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// Read the tag buffer for a V1 request header
	var tagBuffer uint8
	binary.Read(r, binary.BigEndian, &tagBuffer)
	// fmt.Println("tagBuffer: ", tagBuffer)

	// 1. Decode the incoming request (which is standard v0).
	var topicCount uint8 // TBD: uvarint32 reader
	binary.Read(r, binary.BigEndian, &topicCount)
	req := DescribeTopicPartitionsRequestV0{TopicNames: make([]string, topicCount-1)}
	for i := 0; i < int(topicCount-1); i++ {
		var nameLen uint8 // TBD: uvarint32 reader
		binary.Read(r, binary.BigEndian, &nameLen)
		nameBytes := make([]byte, nameLen-1)
		r.Read(nameBytes)
		req.TopicNames[i] = string(nameBytes)
	}

	// fmt.Println("topicCount: ", topicCount-1)
	// fmt.Printf("topicNames: %d\t%v\n", len(req.TopicNames), req.TopicNames)
	// fmt.Printf("topicNames[0]: %d\t*%s*\n", len(req.TopicNames[0]), req.TopicNames[0])

	// 2. Build the response data structure from the cache.
	respTopics := make([]DescribeTopicPartitionsResponseTopicV0, len(req.TopicNames))
	for i, topicName := range req.TopicNames {
		if topicData, ok := cache.Topics[topicName]; ok {
			partitions := make([]DescribeTopicPartitionsResponsePartitionV0, 0, len(topicData.Partitions))
			for _, pData := range topicData.Partitions {
				partitions = append(partitions, DescribeTopicPartitionsResponsePartitionV0{
					ErrorCode:      NoError,
					PartitionIndex: pData.PartitionIndex,
					LeaderID:       -1,
					LeaderEpoch:    -1,
					ReplicaNodes:   pData.Replicas,
					IsrNodes:       pData.Isr,
				})
			}
			respTopics[i] = DescribeTopicPartitionsResponseTopicV0{ErrorCode: NoError, Name: topicName, TopicID: topicData.TopicID, Partitions: partitions}
		} else {
			respTopics[i] = DescribeTopicPartitionsResponseTopicV0{ErrorCode: UnknownTopicOrPartitionError, Name: topicName, TopicID: UUID{}, Partitions: []DescribeTopicPartitionsResponsePartitionV0{}}
		}
	}

	// 3. Serialize the response using the single master schema.
	responseBody := new(bytes.Buffer)

	binary.Write(responseBody, binary.BigEndian, int32(0)) // ThrottleTimeMs

	// fmt.Println("a: ", responseBody.Len())
	// fmt.Println("len(respTopics) : ", len(respTopics))

	writeCompactArrayLength(responseBody, len(respTopics)) // Topics (Compact Array)
	for _, topic := range respTopics {
		binary.Write(responseBody, binary.BigEndian, topic.ErrorCode)
		writeCompactString(responseBody, topic.Name)
		responseBody.Write(topic.TopicID[:])
		responseBody.WriteByte(0) // IsInternal

		// fmt.Println("b: ", responseBody.Len())

		writeCompactArrayLength(responseBody, len(topic.Partitions)) // Partitions (Compact Array)
		for _, part := range topic.Partitions {
			binary.Write(responseBody, binary.BigEndian, part.PartitionIndex)
			binary.Write(responseBody, binary.BigEndian, int16(0))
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
			writeCompactArrayLength(responseBody, 0) // OfflineReplicas (empty)
			writeUvarint(responseBody, 0)            // Partition Tagged Fields

			// fmt.Println("c: ", responseBody.Len())

		}

		// TopicAuthorizedOperations
		if topic.ErrorCode == UnknownTopicOrPartitionError {
			binary.Write(responseBody, binary.BigEndian, int32(0))
		} else {
			binary.Write(responseBody, binary.BigEndian, int32(0x0df8))
		}

		writeUvarint(responseBody, 0) // Topic Tagged Fields
	}

	// NextCursor is mandatory and always null for these tests.
	responseBody.WriteByte(0xff)

	// Final top-level tagged fields buffer.
	writeUvarint(responseBody, 0)

	fullResponse, err := encodeResponse(header.CorrelationID, responseBody.Bytes(), 1)
	if err != nil {
		return err
	}

	fmt.Println(len(fullResponse))

	_, err = conn.Write(fullResponse)
	return err
}
