package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
)

// MetadataCache holds the parsed topic and partition data.
type MetadataCache struct {
	Topics map[string]TopicMetadata // Keyed by topic name
}

// TopicMetadata holds data for a single topic.
type TopicMetadata struct {
	TopicID    UUID
	Partitions map[int32]PartitionMetadata // Keyed by partition index
}

// PartitionMetadata holds data for a single partition.
type PartitionMetadata struct {
	PartitionIndex int32
	Replicas       []int32
	Isr            []int32
}

// Structs for unmarshalling JSON from log records.
type topicRecordValue struct {
	Fields struct {
		Name string `json:"name"`
		UUID string `json:"uuid"`
	} `json:"fields"`
}

type partitionRecordValue struct {
	Fields struct {
		Partition int32   `json:"partition"`
		TopicUUID string  `json:"topicUuid"`
		Replicas  []int32 `json:"replicas"`
		Isr       []int32 `json:"isr"`
	} `json:"fields"`
}

// LoadMetadata parses the Kafka metadata log file into an in-memory cache.
func LoadMetadata(path string, logger *slog.Logger) (*MetadataCache, error) {
	file, err := os.Open(path)
	if err != nil {
		// If the file doesn't exist, we can't load any topics.
		// Return an empty cache, which is valid. The server will just treat all topics as unknown.
		if os.IsNotExist(err) {
			logger.Warn("metadata log file not found, starting with empty topic cache", "path", path)
			return &MetadataCache{Topics: make(map[string]TopicMetadata)}, nil
		}
		return nil, fmt.Errorf("could not open metadata file: %w", err)
	}
	defer file.Close()

	r := bytes.NewReader([]byte{})
	fileBytes, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("could not read metadata file: %w", err)
	}
	r.Reset(fileBytes)

	cache := &MetadataCache{Topics: make(map[string]TopicMetadata)}
	topicsByUUID := make(map[string]string) // Map UUID string to topic name

	for r.Len() > 0 {
		if err := parseRecordBatch(r, logger, cache, topicsByUUID); err != nil {
			// An EOF here means we've cleanly finished the file.
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return nil, fmt.Errorf("error parsing record batch: %w", err)
		}
	}

	return cache, nil
}

func parseRecordBatch(r *bytes.Reader, logger *slog.Logger, cache *MetadataCache, topicsByUUID map[string]string) error {
	// Skip BaseOffset (8), read BatchLength (4)
	r.Seek(8, io.SeekCurrent)
	var batchLength int32
	binary.Read(r, binary.BigEndian, &batchLength)

	// Read the rest of the batch header to get to the record count
	// PartitionLeaderEpoch(4), Magic(1), CRC(4), Attrs(2), LastOffsetDelta(4),
	// FirstTimestamp(8), MaxTimestamp(8), ProducerId(8), ProducerEpoch(2), BaseSequence(4)
	r.Seek(4+1+4+2+4+8+8+8+2+4, io.SeekCurrent)

	var recordsCount int32
	binary.Read(r, binary.BigEndian, &recordsCount)

	for i := 0; i < int(recordsCount); i++ {
		key, value, err := parseRecord(r)
		if err != nil {
			return err
		}

		if string(key) == "topic_name" {
			var record topicRecordValue
			if err := json.Unmarshal(value, &record); err != nil {
				logger.Warn("failed to unmarshal topic record", "error", err)
				continue
			}
			topicName := record.Fields.Name
			topicUUID, _ := hex.DecodeString(record.Fields.UUID)

			var parsedUUID UUID
			copy(parsedUUID[:], topicUUID)

			cache.Topics[topicName] = TopicMetadata{
				TopicID:    parsedUUID,
				Partitions: make(map[int32]PartitionMetadata),
			}
			topicsByUUID[record.Fields.UUID] = topicName

		} else if string(key) == "partition" {
			var record partitionRecordValue
			if err := json.Unmarshal(value, &record); err != nil {
				logger.Warn("failed to unmarshal partition record", "error", err)
				continue
			}

			topicName, ok := topicsByUUID[record.Fields.TopicUUID]
			if !ok {
				logger.Warn("found partition for unknown topic uuid", "uuid", record.Fields.TopicUUID)
				continue
			}

			topicData := cache.Topics[topicName]
			topicData.Partitions[record.Fields.Partition] = PartitionMetadata{
				PartitionIndex: record.Fields.Partition,
				Replicas:       record.Fields.Replicas,
				Isr:            record.Fields.Isr,
			}
			cache.Topics[topicName] = topicData
		}
	}
	return nil
}

func parseRecord(r *bytes.Reader) (key, value []byte, err error) {
	// Length (Varint), Attributes (1), TimestampDelta (Varlong), OffsetDelta (Varint)
	binary.ReadUvarint(r)
	r.Seek(1, io.SeekCurrent)
	binary.ReadUvarint(r)
	binary.ReadUvarint(r)

	// Key
	keyLen, _ := binary.ReadUvarint(r)
	key = make([]byte, keyLen)
	r.Read(key)

	// Value
	valLen, _ := binary.ReadUvarint(r)
	value = make([]byte, valLen)
	r.Read(value)

	// Headers
	headerCount, _ := binary.ReadUvarint(r)
	for i := 0; i < int(headerCount); i++ {
		headerKeyLen, _ := binary.ReadUvarint(r)
		r.Seek(int64(headerKeyLen), io.SeekCurrent)
		headerValLen, _ := binary.ReadUvarint(r)
		r.Seek(int64(headerValLen), io.SeekCurrent)
	}
	return key, value, nil
}
