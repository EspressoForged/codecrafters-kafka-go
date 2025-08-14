package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
)

// handleFetch processes a Fetch request and sends a response.
func handleFetch(conn net.Conn, logger *slog.Logger, header *RequestHeader, r io.Reader, cache *MetadataCache) error {
	// Read the entire request body to use the ByteReader for robust parsing.
	reqBytes, err := io.ReadAll(r)
	if err != nil {
		logger.Error("failed to read request body", "error", err)
		return err
	}
	reader := NewByteReader(reqBytes)

	// In a Fetch v16 request, the first byte is a tagged fields buffer from the request header.
	// TBD Implement a true V2 Request Header
	if _, err := reader.ReadInt8(); err != nil {
		return err
	}

	// Deserialize the FetchRequestV16 from the client.
	var request FetchRequestV16
	if request.MaxWaitMS, err = reader.ReadInt32(); err != nil {
		return err
	}
	if request.MinBytes, err = reader.ReadInt32(); err != nil {
		return err
	}
	if request.MaxBytes, err = reader.ReadInt32(); err != nil {
		return err
	}
	if request.IsolationLevel, err = reader.ReadInt8(); err != nil {
		return err
	}
	if request.SessionID, err = reader.ReadInt32(); err != nil {
		return err
	}
	if request.SessionEpoch, err = reader.ReadInt32(); err != nil {
		return err
	}

	// Read topics to fetch.
	topicsCount, err := reader.ReadUnsignedVarInt()
	if err != nil {
		return err
	}
	if topicsCount > 0 {
		request.Topics = make([]FetchRequestTopic, topicsCount-1)
		for i := 0; i < int(topicsCount-1); i++ {
			var topic FetchRequestTopic
			if topic.TopicID, err = reader.ReadUUID(); err != nil {
				return err
			}

			partitionsCount, err := reader.ReadUnsignedVarInt()
			if err != nil {
				return err
			}
			if partitionsCount > 0 {
				topic.Partitions = make([]FetchRequestPartition, partitionsCount-1)
				for j := 0; j < int(partitionsCount-1); j++ {
					var partition FetchRequestPartition
					if partition.Partition, err = reader.ReadInt32(); err != nil {
						return err
					}
					if partition.CurrentLeaderEpoch, err = reader.ReadInt32(); err != nil {
						return err
					}
					if partition.FetchOffset, err = reader.ReadInt64(); err != nil {
						return err
					}
					if partition.LastFetchedEpoch, err = reader.ReadInt32(); err != nil {
						return err
					}
					if partition.LogStartOffset, err = reader.ReadInt64(); err != nil {
						return err
					}
					if partition.PartitionMaxBytes, err = reader.ReadInt32(); err != nil {
						return err
					}
					topic.Partitions[j] = partition
				}
			}
			request.Topics[i] = topic
		}
	}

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

				// Handle case where log file doesn't exist or is empty.
				if err != nil || len(logData) == 0 {
					responsePartition.HighWatermark = 0
					responsePartition.Records = []byte{}
				} else {
					// Parse log data to get record batch info.
					partitionCache := &MetadataCache{}
					if err := partitionCache.FromKafkaBytes(logData); err != nil {
						return err
					}

					if len(partitionCache.RecordBatches) == 0 {
						responsePartition.HighWatermark = 0
						responsePartition.Records = []byte{}
					} else {
						// Calculate HighWatermark.
						lastBatch := partitionCache.RecordBatches[len(partitionCache.RecordBatches)-1]
						responsePartition.HighWatermark = lastBatch.BaseOffset + int64(lastBatch.LastOffsetDelta) + 1

						// Find the starting byte offset for the given FetchOffset.
						bytePosition := 0
						foundOffset := false
						for _, batch := range partitionCache.RecordBatches {
							if batch.BaseOffset >= fetchPartition.FetchOffset {
								responsePartition.Records = logData[bytePosition:]
								foundOffset = true
								break
							}
							// A record batch's on-disk size is 12 bytes of header + its stated length.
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

	return sendFetchResponse(conn, header.CorrelationID, &fetchResponse)
}

// sendFetchResponse serializes and sends a FetchResponseV16 to the client.
func sendFetchResponse(conn net.Conn, correlationID int32, resp *FetchResponseV16) error {
	responseBody := new(bytes.Buffer)
	binary.Write(responseBody, binary.BigEndian, resp.ThrottleTimeMS)
	binary.Write(responseBody, binary.BigEndian, resp.ErrorCode)
	binary.Write(responseBody, binary.BigEndian, resp.SessionID)

	writeCompactArrayLength(responseBody, len(resp.Responses))
	for _, topicResp := range resp.Responses {
		responseBody.Write(topicResp.TopicID[:])
		writeCompactArrayLength(responseBody, len(topicResp.Partitions))
		for _, partResp := range topicResp.Partitions {
			binary.Write(responseBody, binary.BigEndian, partResp.PartitionIndex)
			binary.Write(responseBody, binary.BigEndian, partResp.ErrorCode)
			binary.Write(responseBody, binary.BigEndian, partResp.HighWatermark)
			binary.Write(responseBody, binary.BigEndian, partResp.LastStableOffset)
			binary.Write(responseBody, binary.BigEndian, partResp.LogStartOffset)

			// Aborted Transactions: empty array.
			writeCompactArrayLength(responseBody, 0)

			// Preferred Read Replica: default -1.
			binary.Write(responseBody, binary.BigEndian, int32(-1))

			// Records (as CompactBytes).
			writeCompactBytes(responseBody, partResp.Records)

			// Partition Tagged Fields.
			writeUvarint(responseBody, 0)
		}
		// Topic Tagged Fields.
		writeUvarint(responseBody, 0)
	}
	// Top-level Tagged Fields.
	writeUvarint(responseBody, 0)

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 1)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}

// writeCompactBytes encodes and writes a byte slice in the compact format.
func writeCompactBytes(w io.Writer, b []byte) error {
	if err := writeCompactArrayLength(w, len(b)); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}
