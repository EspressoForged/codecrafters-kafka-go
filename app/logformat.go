package main

// logformat.go defines the physical structure of data as it appears in the
// on-disk log files (e.g., 00000000000000000000.log). It contains the structs
// for record batches and records, and the logic to parse them from raw bytes
// using a generic ByteReader.

// RecordType is an interface implemented by different types of metadata records
// like TopicRecord and PartitionRecord. It allows for polymorphic handling of
// different record value types found in a log file.
type RecordType interface {
	TryGetTopic() *TopicRecord
	TryGetTopicPartition(topicUUID UUID) *PartitionRecord
}

// TopicRecord represents a Kafka topic metadata record.
type TopicRecord struct {
	FrameVersion      int8
	RecordType        int8
	Version           int8
	TopicName         string
	UUID              UUID
	TaggedFieldsCount uint8
}

// TryGetTopic returns the object if it's a TopicRecord, otherwise nil.
func (t *TopicRecord) TryGetTopic() *TopicRecord { return t }

// TryGetTopicPartition returns nil, as this is not a PartitionRecord.
func (t *TopicRecord) TryGetTopicPartition(topicUUID UUID) *PartitionRecord { return nil }

// PartitionRecord represents a Kafka partition metadata record.
type PartitionRecord struct {
	FrameVersion         int8
	RecordType           int8
	Version              int8
	PartitionID          int32
	TopicUUID            UUID
	ReplicaArray         []int32
	InSyncReplicaArray   []int32
	RemovingReplicaArray []int32
	AddingReplicaArray   []int32
	LeaderID             int32
	LeaderEpoch          int32
	PartitionEpoch       int32
	DirectoriesArray     []UUID
	TaggedFieldsCount    uint32
}

// TryGetTopic returns nil, as this is not a TopicRecord.
func (p *PartitionRecord) TryGetTopic() *TopicRecord { return nil }

// TryGetTopicPartition returns the object if it's a PartitionRecord for the
// specified topic UUID, otherwise nil.
func (p *PartitionRecord) TryGetTopicPartition(topicUUID UUID) *PartitionRecord {
	if p.TopicUUID == topicUUID {
		return p
	}
	return nil
}

// RawBytesRecord represents an unknown or unparsed record type, storing its
// value as raw bytes.
type RawBytesRecord struct{ Data []byte }

// TryGetTopic returns nil.
func (r *RawBytesRecord) TryGetTopic() *TopicRecord { return nil }

// TryGetTopicPartition returns nil.
func (r *RawBytesRecord) TryGetTopicPartition(topicUUID UUID) *PartitionRecord { return nil }

// Record represents a single Kafka record within a batch.
type Record struct {
	Length         int32
	Attributes     int8
	TimestampDelta int32
	OffsetDelta    int32
	KeyLength      int32
	Key            []byte
	ValueLength    int32
	Value          RecordType
	HeadersLength  uint32
}

// RecordBatch represents a batch of Kafka records, which is the fundamental
// unit of storage in a log file.
type RecordBatch struct {
	BaseOffset           int64
	BatchLength          int32
	PartitionLeaderEpoch int32
	Magic                int8
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	FirstTimestamp       int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
}

// FromKafkaBytes is the entry point for parsing a log file's raw byte content
// into the record batches held by a MetadataCache. It is now EXPORTED.
func (mf *MetadataCache) FromKafkaBytes(data []byte) error {
	reader := NewByteReader(data)
	for reader.HasRemaining() {
		recordBatch, err := parseRecordBatch(reader)
		if err != nil {
			return err
		}
		mf.RecordBatches = append(mf.RecordBatches, recordBatch)
	}
	return nil
}

// --- Kafka-Specific Compact Type Parsers ---
// These helpers understand the Kafka protocol's "length + 1" encoding for
// compact types. They use the generic ByteReader for primitive operations.

func parseCompactString(r *ByteReader) (string, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return "", err
	}
	// Per Kafka protocol, a length of 0 means null. Here we treat it as an error
	// or empty string, consistent with the original implementation.
	if lenPlusOne == 0 {
		return "", NewPrimitiveError("invalid compact string length (null string)")
	}
	length := int(lenPlusOne - 1)
	bytes, err := r.ReadBytes(length)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}

func parseCompactArray32(r *ByteReader) ([]int32, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return nil, err
	}
	if lenPlusOne == 0 {
		return nil, nil // Null array
	}
	length := int(lenPlusOne - 1)
	result := make([]int32, length)
	for i := 0; i < length; i++ {
		val, err := r.ReadInt32()
		if err != nil {
			return nil, err
		}
		result[i] = val
	}
	return result, nil
}

func parseCompactArrayUUID(r *ByteReader) ([]UUID, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return nil, err
	}
	if lenPlusOne == 0 {
		return nil, nil // Null array
	}
	length := int(lenPlusOne - 1)
	result := make([]UUID, length)
	for i := 0; i < length; i++ {
		val, err := r.ReadUUID()
		if err != nil {
			return nil, err
		}
		result[i] = val
	}
	return result, nil
}

// --- Log Parsing Logic ---

func parseRecordBatch(reader *ByteReader) (RecordBatch, error) {
	baseOffset, err := reader.ReadInt64()
	if err != nil {
		return RecordBatch{}, err
	}
	batchLength, err := reader.ReadInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	partitionLeaderEpoch, err := reader.ReadInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	magic, err := reader.ReadInt8()
	if err != nil {
		return RecordBatch{}, err
	}
	crc, err := reader.ReadUInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	attributes, err := reader.ReadInt16()
	if err != nil {
		return RecordBatch{}, err
	}
	lastOffsetDelta, err := reader.ReadInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	firstTimestamp, err := reader.ReadInt64()
	if err != nil {
		return RecordBatch{}, err
	}
	maxTimestamp, err := reader.ReadInt64()
	if err != nil {
		return RecordBatch{}, err
	}
	producerID, err := reader.ReadInt64()
	if err != nil {
		return RecordBatch{}, err
	}
	producerEpoch, err := reader.ReadInt16()
	if err != nil {
		return RecordBatch{}, err
	}
	baseSequence, err := reader.ReadInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	recordCount, err := reader.ReadInt32()
	if err != nil {
		return RecordBatch{}, err
	}
	var records []Record
	for i := int32(0); i < recordCount; i++ {
		record, err := parseRecord(reader)
		if err != nil {
			return RecordBatch{}, err
		}
		records = append(records, record)
	}
	return RecordBatch{
		BaseOffset:           baseOffset,
		BatchLength:          batchLength,
		PartitionLeaderEpoch: partitionLeaderEpoch,
		Magic:                magic,
		CRC:                  crc,
		Attributes:           attributes,
		LastOffsetDelta:      lastOffsetDelta,
		FirstTimestamp:       firstTimestamp,
		MaxTimestamp:         maxTimestamp,
		ProducerID:           producerID,
		ProducerEpoch:        producerEpoch,
		BaseSequence:         baseSequence,
		Records:              records,
	}, nil
}

func parseRecord(reader *ByteReader) (Record, error) {
	length, err := reader.ReadVarInt()
	if err != nil {
		return Record{}, err
	}
	attributes, err := reader.ReadInt8()
	if err != nil {
		return Record{}, err
	}
	timestampDelta, err := reader.ReadVarInt()
	if err != nil {
		return Record{}, err
	}
	offsetDelta, err := reader.ReadVarInt()
	if err != nil {
		return Record{}, err
	}
	keyLength, err := reader.ReadVarInt()
	if err != nil {
		return Record{}, err
	}
	var key []byte
	if keyLength > 0 {
		key, err = reader.ReadBytes(int(keyLength))
		if err != nil {
			return Record{}, err
		}
	}
	valueLength, err := reader.ReadVarInt()
	if err != nil {
		return Record{}, err
	}
	value, err := parseRecordType(reader, valueLength)
	if err != nil {
		return Record{}, err
	}
	headersLength, err := reader.ReadUnsignedVarInt()
	if err != nil {
		return Record{}, err
	}
	return Record{
		Length:         length,
		Attributes:     attributes,
		TimestampDelta: timestampDelta,
		OffsetDelta:    offsetDelta,
		KeyLength:      keyLength,
		Key:            key,
		ValueLength:    valueLength,
		Value:          value,
		HeadersLength:  headersLength,
	}, nil
}

func parseRecordType(reader *ByteReader, length int32) (RecordType, error) {
	if length <= 0 {
		return &RawBytesRecord{Data: []byte{}}, nil
	}
	if reader.Remaining() < 2 {
		return nil, NewPrimitiveError("insufficient data for record type")
	}
	recordTypeByte := reader.data[reader.offset+1]
	switch recordTypeByte {
	case 2:
		return parseTopicRecord(reader)
	case 3:
		return parsePartitionRecord(reader)
	default:
		data, err := reader.ReadBytes(int(length))
		if err != nil {
			return nil, err
		}
		return &RawBytesRecord{Data: data}, nil
	}
}

func parseTopicRecord(reader *ByteReader) (*TopicRecord, error) {
	frameVersion, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	recordType, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	version, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	// Use the local compact string parser
	topicName, err := parseCompactString(reader)
	if err != nil {
		return nil, err
	}
	topicUUID, err := reader.ReadUUID()
	if err != nil {
		return nil, err
	}
	taggedFieldsCount, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	return &TopicRecord{
		FrameVersion:      frameVersion,
		RecordType:        recordType,
		Version:           version,
		TopicName:         topicName,
		UUID:              topicUUID,
		TaggedFieldsCount: uint8(taggedFieldsCount),
	}, nil
}

func parsePartitionRecord(reader *ByteReader) (*PartitionRecord, error) {
	frameVersion, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	recordType, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	version, err := reader.ReadInt8()
	if err != nil {
		return nil, err
	}
	partitionID, err := reader.ReadInt32()
	if err != nil {
		return nil, err
	}
	topicUUID, err := reader.ReadUUID()
	if err != nil {
		return nil, err
	}
	// Use the local compact array parser
	replicaArray, err := parseCompactArray32(reader)
	if err != nil {
		return nil, err
	}
	inSyncReplicaArray, err := parseCompactArray32(reader)
	if err != nil {
		return nil, err
	}
	removingReplicaArray, err := parseCompactArray32(reader)
	if err != nil {
		return nil, err
	}
	addingReplicaArray, err := parseCompactArray32(reader)
	if err != nil {
		return nil, err
	}
	leaderID, err := reader.ReadInt32()
	if err != nil {
		return nil, err
	}
	leaderEpoch, err := reader.ReadInt32()
	if err != nil {
		return nil, err
	}
	partitionEpoch, err := reader.ReadInt32()
	if err != nil {
		return nil, err
	}
	// Use the local compact array parser
	directoriesArray, err := parseCompactArrayUUID(reader)
	if err != nil {
		return nil, err
	}
	taggedFieldsCount, err := reader.ReadUnsignedVarInt()
	if err != nil {
		return nil, err
	}
	return &PartitionRecord{
		FrameVersion:         frameVersion,
		RecordType:           recordType,
		Version:              version,
		PartitionID:          partitionID,
		TopicUUID:            topicUUID,
		ReplicaArray:         replicaArray,
		InSyncReplicaArray:   inSyncReplicaArray,
		RemovingReplicaArray: removingReplicaArray,
		AddingReplicaArray:   addingReplicaArray,
		LeaderID:             leaderID,
		LeaderEpoch:          leaderEpoch,
		PartitionEpoch:       partitionEpoch,
		DirectoriesArray:     directoriesArray,
		TaggedFieldsCount:    taggedFieldsCount,
	}, nil
}
