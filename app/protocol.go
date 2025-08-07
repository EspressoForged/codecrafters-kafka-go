package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

// Kafka request/response codes
const (
	ApiVersionsKey             int16 = 18
	DescribeTopicPartitionsKey int16 = 75 // Custom key as per instructions
)

// Kafka error codes
const (
	NoError                      int16 = 0
	UnknownTopicOrPartitionError int16 = 3
	UnsupportedVersion           int16 = 35
)

// UUID is a 16-byte identifier.
type UUID [16]byte

// RequestHeader defines the structure of a Kafka request header.
type RequestHeader struct {
	ApiKey        int16
	ApiVersion    int16
	CorrelationID int32
	ClientID      string
	Size          int // Not part of protocol, but useful for parsing
}

// ResponseHeader defines the structure of a Kafka response header.
type ResponseHeader struct {
	CorrelationID int32
}

// ApiVersionsResponse defines the structure for a valid ApiVersions response body.
type ApiVersionsResponse struct {
	ErrorCode int16
	ApiKeys   []ApiVersion
}

// ApiVersion defines the supported version range for a single API key.
type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}

// DescribeTopicPartitionsRequestV0 is the request structure.
type DescribeTopicPartitionsRequestV0 struct {
	TopicNames []string
}

// DescribeTopicPartitionsResponseV0 is the top-level response structure.
type DescribeTopicPartitionsResponseV0 struct {
	Topics []DescribeTopicPartitionsResponseTopicV0
}

// DescribeTopicPartitionsResponseTopicV0 holds metadata for a single topic.
type DescribeTopicPartitionsResponseTopicV0 struct {
	ErrorCode  int16
	Name       string
	TopicID    UUID
	Partitions []DescribeTopicPartitionsResponsePartitionV0
}

// DescribeTopicPartitionsResponsePartitionV0 holds metadata for a single partition.
type DescribeTopicPartitionsResponsePartitionV0 struct {
	ErrorCode      int16
	PartitionIndex int32
	LeaderID       int32
	LeaderEpoch    int32
	ReplicaNodes   []int32
	IsrNodes       []int32
}

// decodeRequestHeader parses the byte slice and returns a RequestHeader struct.
func decodeRequestHeader(data []byte) (*RequestHeader, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("request data too short for header: %d bytes", len(data))
	}
	r := bytes.NewReader(data)
	h := &RequestHeader{}

	// ApiKey (INT16)
	binary.Read(r, binary.BigEndian, &h.ApiKey)
	// ApiVersion (INT16)
	binary.Read(r, binary.BigEndian, &h.ApiVersion)
	// CorrelationID (INT32)
	binary.Read(r, binary.BigEndian, &h.CorrelationID)

	// In v0-v2 headers, there's a client ID string.
	var clientIDLen int16
	binary.Read(r, binary.BigEndian, &clientIDLen)
	if clientIDLen > 0 {
		clientIDBytes := make([]byte, clientIDLen)
		r.Read(clientIDBytes)
		h.ClientID = string(clientIDBytes)
	} else if clientIDLen == -1 {
		h.ClientID = "" // Null string
	}

	h.Size = len(data) - r.Len()
	return h, nil
}

// encodeResponse serializes the response header and body into a byte slice,
// prefixed with the total message size.
func encodeResponse(correlationID int32, body []byte) ([]byte, error) {
	header := ResponseHeader{CorrelationID: correlationID}
	buf := new(bytes.Buffer)

	if err := binary.Write(buf, binary.BigEndian, header); err != nil {
		return nil, err
	}
	if _, err := buf.Write(body); err != nil {
		return nil, err
	}

	responseBytes := buf.Bytes()
	responseSize := int32(len(responseBytes))

	finalResponse := new(bytes.Buffer)
	if err := binary.Write(finalResponse, binary.BigEndian, responseSize); err != nil {
		return nil, err
	}
	if _, err := finalResponse.Write(responseBytes); err != nil {
		return nil, err
	}

	return finalResponse.Bytes(), nil
}

// writeUvarint encodes a uint64 as a Uvarint and writes it to the writer.
func writeUvarint(w io.Writer, x uint64) error {
	buf := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(buf, x)
	_, err := w.Write(buf[:n])
	return err
}
