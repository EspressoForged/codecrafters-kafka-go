package main

import (
	"bytes"
	"io"
	"log/slog"
	"net"
)

// describe_topic_partitions_handler.go contains the handler for the
// DescribeTopicPartitions Kafka API command.

// handleDescribeTopicPartitions now uses the Encoder/Decoder pattern for a clean
// separation of concerns. It parses the request, builds the response struct,
// and delegates serialization to the response object itself.
func handleDescribeTopicPartitions(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// --- Deserialize the Request using the Decoder interface ---
	reqBytes, err := io.ReadAll(r)
	if err != nil {
		logger.Error("failed to read describe topic partitions request body", "error", err)
		return err
	}

	var req DescribeTopicPartitionsRequestV0
	if err := req.ReadFrom(NewByteReader(reqBytes)); err != nil {
		logger.Error("failed to deserialize describe topic partitions request", "error", err)
		return err
	}

	// --- Process the Request ---
	respTopics := make([]DescribeTopicPartitionsResponseTopicV0, len(req.TopicNames))
	for i, topicName := range req.TopicNames {
		topics := cache.GetTopicsByName(topicName)
		if len(topics) == 0 {
			respTopics[i] = DescribeTopicPartitionsResponseTopicV0{
				ErrorCode:  UnknownTopicOrPartitionError,
				Name:       topicName,
				TopicID:    Nil,
				Partitions: []DescribeTopicPartitionsResponsePartitionV0{},
			}
		} else {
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

	response := &DescribeTopicPartitionsResponseV0{
		ThrottleTimeMs: 0,
		Topics:         respTopics,
	}

	// --- Serialize and Send the Response using the Encoder interface ---
	return sendDescribeTopicPartitionsResponse(conn, header.CorrelationID, response)
}

func sendDescribeTopicPartitionsResponse(conn net.Conn, correlationID int32, resp *DescribeTopicPartitionsResponseV0) error {
	responseBody := new(bytes.Buffer)
	if _, err := resp.WriteTo(responseBody); err != nil {
		return err
	}

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 1)
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}
