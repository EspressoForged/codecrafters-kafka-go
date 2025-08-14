package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

// protocol.go contains shared constants, data structures, and helper functions
// used across multiple Kafka API protocol definitions. This includes API keys,
// error codes, request/response headers, and serialization utilities.

// Kafka request/response codes
const (
	ApiVersionsKey             int16 = 18
	DescribeTopicPartitionsKey int16 = 75
	Fetch                      int16 = 1
)

// Kafka error codes
const (
	NoError                      int16 = 0
	UnknownTopicOrPartitionError int16 = 3
	UnsupportedVersion           int16 = 35
	UnknownTopic                 int16 = 100
)

// RequestHeader defines the structure of a Kafka request header.
type RequestHeader struct {
	ApiKey        int16
	ApiVersion    int16
	CorrelationID int32
	ClientID      string
	Size          int // Not part of protocol, but useful for parsing
}

// ResponseHeaderV0 defines the structure of a Kafka v0 response header.
type ResponseHeaderV0 struct {
	CorrelationID int32
}

// ResponseHeaderV1 defines the structure of a Kafka v1 response header.
type ResponseHeaderV1 struct {
	CorrelationID int32
	TagBuffer     byte // Always 0 for an empty tagged fields section
}

// decodeRequestHeader parses the byte slice and returns a RequestHeader struct.
func decodeRequestHeader(data []byte) (*RequestHeader, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("request data too short for header: %d bytes", len(data))
	}
	r := bytes.NewReader(data)
	h := &RequestHeader{}

	binary.Read(r, binary.BigEndian, &h.ApiKey)
	binary.Read(r, binary.BigEndian, &h.ApiVersion)
	binary.Read(r, binary.BigEndian, &h.CorrelationID)

	var clientIDLen int16
	binary.Read(r, binary.BigEndian, &clientIDLen)
	if clientIDLen >= 0 {
		clientIDBytes := make([]byte, clientIDLen)
		r.Read(clientIDBytes)
		h.ClientID = string(clientIDBytes)
	}

	h.Size = len(data) - r.Len()
	return h, nil
}

// encodeResponse serializes the response header and body into a byte slice.
func encodeResponse(correlationID int32, body []byte, headerVersion int) ([]byte, error) {
	buf := new(bytes.Buffer)

	if headerVersion == 1 {
		header := ResponseHeaderV1{CorrelationID: correlationID, TagBuffer: 0}
		if err := binary.Write(buf, binary.BigEndian, header); err != nil {
			return nil, err
		}
	} else {
		header := ResponseHeaderV0{CorrelationID: correlationID}
		if err := binary.Write(buf, binary.BigEndian, header); err != nil {
			return nil, err
		}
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

// --- Serialization Helpers ---

// writeUvarint encodes a uint32 as a Uvarint and writes it to the writer.
func writeUvarint(w io.Writer, x uint32) error {
	buf := make([]byte, binary.MaxVarintLen32)
	n := binary.PutUvarint(buf, uint64(x))

	_, err := w.Write(buf[:n])
	return err
}

// writeCompactArrayLength correctly encodes an integer length N as Uvarint(N+1).
func writeCompactArrayLength(w io.Writer, length int) error {
	return writeUvarint(w, uint32(length+1))
}

// writeCompactString encodes and writes a string in the compact format.
func writeCompactString(w io.Writer, s string) error {
	if err := writeCompactArrayLength(w, len(s)); err != nil {
		return err
	}
	_, err := io.WriteString(w, s)
	return err
}
