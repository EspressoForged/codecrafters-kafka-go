package main

import (
	"fmt"
	"io"
	"os"
)

// metadata.go provides a high-level service for accessing the cluster's
// metadata. It manages an in-memory cache of topic and partition information
// and abstracts away the underlying file I/O and log parsing.

// MetadataCache represents an in-memory cache of Kafka metadata, typically
// loaded from a log file.
type MetadataCache struct {
	RecordBatches []RecordBatch
}

// --- High-Level File I/O Functions ---

// readMetadataBytes is a helper to read the raw bytes of a file.
func readMetadataBytes(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, NewPrimitiveErrorWithCause("failed to open file", err)
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	if err != nil {
		return nil, NewPrimitiveErrorWithCause("failed to read file", err)
	}

	return data, nil
}

// ReadPartitionMetadata reads and parses a partition log file.
// NOTE: The hardcoded path should be removed in a future refactoring task.
func ReadPartitionMetadata(topicName string, partitionID int32) (*MetadataCache, error) {
	path := fmt.Sprintf("/tmp/kraft-combined-logs/%s-%d/00000000000000000000.log", topicName, partitionID)
	data, err := readMetadataBytes(path)
	if err != nil {
		return nil, err
	}

	mf := &MetadataCache{}
	// This now calls the EXPORTED method defined in logformat.go
	err = mf.FromKafkaBytes(data)
	if err != nil {
		return nil, err
	}

	return mf, nil
}

// ReadPartitionMetadataAsBytes reads partition log file as raw bytes without parsing.
// NOTE: The hardcoded path should be removed in a future refactoring task.
func ReadPartitionMetadataAsBytes(topicName string, partitionID int32) ([]byte, error) {
	path := fmt.Sprintf("/tmp/kraft-combined-logs/%s-%d/00000000000000000000.log", topicName, partitionID)
	return readMetadataBytes(path)
}

// ReadClusterMetadata reads and parses the cluster metadata log file.
// NOTE: The hardcoded path should be removed in a future refactoring task.
func ReadClusterMetadata() (*MetadataCache, error) {
	path := "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"
	data, err := readMetadataBytes(path)
	if err != nil {
		return nil, err
	}

	mf := &MetadataCache{}
	// This now calls the EXPORTED method defined in logformat.go
	err = mf.FromKafkaBytes(data)
	if err != nil {
		return nil, err
	}

	return mf, nil
}

// --- MetadataCache Query Methods ---

// GetTopics returns all topic records from the cache.
func (mf *MetadataCache) GetTopics() []*TopicRecord {
	var topics []*TopicRecord
	for _, batch := range mf.RecordBatches {
		for _, record := range batch.Records {
			if topic := record.Value.TryGetTopic(); topic != nil {
				topics = append(topics, topic)
			}
		}
	}
	return topics
}

// GetTopicsByName returns all topic records that match a given name.
func (mf *MetadataCache) GetTopicsByName(topicName string) []*TopicRecord {
	var topics []*TopicRecord
	for _, batch := range mf.RecordBatches {
		for _, record := range batch.Records {
			if topic := record.Value.TryGetTopic(); topic != nil {
				if topic.TopicName == topicName {
					topics = append(topics, topic)
				}
			}
		}
	}
	return topics
}

// GetTopicsByID returns all topic records that match a given UUID.
func (mf *MetadataCache) GetTopicsByID(topicID UUID) []*TopicRecord {
	var topics []*TopicRecord
	for _, batch := range mf.RecordBatches {
		for _, record := range batch.Records {
			if topic := record.Value.TryGetTopic(); topic != nil {
				if topic.UUID == topicID {
					topics = append(topics, topic)
				}
			}
		}
	}
	return topics
}

// GetTopicPartitions returns all partition records for a specific topic UUID.
func (mf *MetadataCache) GetTopicPartitions(topicUUID UUID) []*PartitionRecord {
	var partitions []*PartitionRecord
	for _, batch := range mf.RecordBatches {
		for _, record := range batch.Records {
			if partition := record.Value.TryGetTopicPartition(topicUUID); partition != nil {
				partitions = append(partitions, partition)
			}
		}
	}
	return partitions
}
