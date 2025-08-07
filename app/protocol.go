package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

// Kafka request/response codes
const (
	ApiVersionsKey int16 = 18
)

// Kafka error codes
const (
	NoError            int16 = 0
	UnsupportedVersion int16 = 35
)

// RequestHeader defines the structure of a Kafka request header.
// We are expecting v2 of the header.
type RequestHeader struct {
	ApiKey        int16
	ApiVersion    int16
	CorrelationID int32
	ClientID      string // In v2 this is a NULLABLE_STRING
}

// ResponseHeader defines the structure of a Kafka response header.
// We are sending v0 of the header.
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

	return h, nil
}

// encodeResponse serializes the response header and body into a byte slice,
// prefixed with the total message size.
func encodeResponse(correlationID int32, body []byte) ([]byte, error) {
	header := ResponseHeader{CorrelationID: correlationID}

	// Use a buffer for efficient byte manipulation
	buf := new(bytes.Buffer)

	// Write header
	if err := binary.Write(buf, binary.BigEndian, header); err != nil {
		return nil, err
	}

	// Write body
	if _, err := buf.Write(body); err != nil {
		return nil, err
	}

	responseBytes := buf.Bytes()
	responseSize := int32(len(responseBytes))

	// Prepend the total size to the final response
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
