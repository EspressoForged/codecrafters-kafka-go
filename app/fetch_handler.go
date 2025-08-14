package main

import (
	"bytes"
	"io"
	"log/slog"
	"net"
)

// fetch_handler.go contains the handler for the Kafka Fetch API command.

// handleFetch processes a Fetch request. It uses the Decoder interface to parse
// the request, then processes the fetch logic against the metadata cache and log
// files, and finally uses the Encoder interface to serialize and send the response.
func handleFetch(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// --- Deserialize the Request using the Decoder interface ---
	reqBytes, err := io.ReadAll(r)
	if err != nil {
		logger.Error("failed to read request body", "error", err)
		return err
	}

	var request FetchRequestV16
	if err := request.ReadFrom(NewByteReader(reqBytes)); err != nil {
		logger.Error("failed to deserialize fetch request", "error", err)
		return err
	}

	// --- Process the Request (Business Logic) ---

	if len(request.Topics) == 0 {
		emptyResponse := FetchResponseV16{
			ThrottleTimeMS: 0,
			ErrorCode:      NoError,
			SessionID:      0,
			Responses:      []FetchResponseTopicV16{},
		}
		return sendFetchResponse(conn, header.CorrelationID, &emptyResponse)
	}

	fetchResponse := FetchResponseV16{
		ThrottleTimeMS: 0,
		ErrorCode:      NoError,
		SessionID:      request.SessionID,
		Responses:      make([]FetchResponseTopicV16, len(request.Topics)),
	}

	for i, fetchTopic := range request.Topics {
		responseTopic := FetchResponseTopicV16{
			TopicID:    fetchTopic.TopicID,
			Partitions: make([]FetchResponsePartitionV16, len(fetchTopic.Partitions)),
		}

		topicMetadata := cache.GetTopicsByID(fetchTopic.TopicID)

		if len(topicMetadata) == 0 {
			for j, p := range fetchTopic.Partitions {
				responseTopic.Partitions[j] = FetchResponsePartitionV16{
					PartitionIndex: p.Partition,
					ErrorCode:      UnknownTopic,
				}
			}
		} else {
			topicName := topicMetadata[0].TopicName
			for j, fetchPartition := range fetchTopic.Partitions {
				logData, err := ReadPartitionMetadataAsBytes(topicName, fetchPartition.Partition)

				responsePartition := FetchResponsePartitionV16{
					PartitionIndex: fetchPartition.Partition,
					ErrorCode:      NoError,
				}

				if err != nil || len(logData) == 0 {
					responsePartition.HighWatermark = 0
					responsePartition.Records = []byte{}
				} else {
					partitionCache := &MetadataCache{}
					if err := partitionCache.FromKafkaBytes(logData); err != nil {
						return err
					}

					if len(partitionCache.RecordBatches) == 0 {
						responsePartition.HighWatermark = 0
						responsePartition.Records = []byte{}
					} else {
						lastBatch := partitionCache.RecordBatches[len(partitionCache.RecordBatches)-1]
						responsePartition.HighWatermark = lastBatch.BaseOffset + int64(lastBatch.LastOffsetDelta) + 1

						bytePosition := 0
						foundOffset := false
						for _, batch := range partitionCache.RecordBatches {
							if batch.BaseOffset >= fetchPartition.FetchOffset {
								responsePartition.Records = logData[bytePosition:]
								foundOffset = true
								break
							}
							bytePosition += int(batch.BatchLength) + 12
						}
						if !foundOffset {
							responsePartition.Records = []byte{}
						}
					}
				}
				responseTopic.Partitions[j] = responsePartition
			}
		}
		fetchResponse.Responses[i] = responseTopic
	}

	// --- Serialize and Send the Response using the Encoder interface ---
	return sendFetchResponse(conn, header.CorrelationID, &fetchResponse)
}

// sendFetchResponse serializes and sends a FetchResponseV16 to the client.
func sendFetchResponse(conn net.Conn, correlationID int32, resp *FetchResponseV16) error {
	responseBody := new(bytes.Buffer)
	if err := resp.WriteTo(responseBody); err != nil {
		return err
	}

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 1)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}
