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

// Encoder defines a type that can be serialized into the Kafka wire protocol format.
// Its signature matches the standard library's io.WriterTo for performance and
// idiomatic compatibility.
type Encoder interface {
	WriteTo(w io.Writer) (int64, error)
}

// Decoder defines a type that can be deserialized from the Kafka wire protocol format.
type Decoder interface {
	ReadFrom(r *ByteReader) error
}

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

// --- Serialization/Deserialization Helpers ---

// writeUvarint encodes a uint32 as a Uvarint and writes it to the writer.
// It returns the number of bytes written.
func writeUvarint(w io.Writer, x uint32) (int, error) {
	buf := make([]byte, binary.MaxVarintLen32)
	n := binary.PutUvarint(buf, uint64(x))
	return w.Write(buf[:n])
}

// writeCompactArrayLength correctly encodes an integer length N as Uvarint(N+1).
// It returns the number of bytes written.
func writeCompactArrayLength(w io.Writer, length int) (int, error) {
	return writeUvarint(w, uint32(length+1))
}

// writeCompactString encodes and writes a string in the compact format.
// It returns the total number of bytes written.
func writeCompactString(w io.Writer, s string) (int, error) {
	n, err := writeCompactArrayLength(w, len(s))
	if err != nil {
		return n, err
	}
	n2, err := io.WriteString(w, s)
	return n + n2, err
}

// WriteCompactBytes writes a byte slice in the compact format (length + data).
// It returns the total number of bytes written.
func WriteCompactBytes(w io.Writer, b []byte) (int, error) {
	n, err := writeCompactArrayLength(w, len(b))
	if err != nil {
		return n, err
	}
	n2, err := w.Write(b)
	return n + n2, err
}

// ReadCompactString reads a compact string from a ByteReader.
func ReadCompactString(r *ByteReader) (string, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return "", err
	}
	if lenPlusOne == 0 {
		return "", nil // Null string
	}
	length := int(lenPlusOne - 1)
	if length < 0 {
		return "", fmt.Errorf("invalid compact string length: %d", length)
	}
	bytes, err := r.ReadBytes(length)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}

// ReadCompactArrayLen reads the length of a compact array and returns it.
// It returns -1 for a null array.
func ReadCompactArrayLen(r *ByteReader) (int, error) {
	lenPlusOne, err := r.ReadUnsignedVarInt()
	if err != nil {
		return 0, err
	}
	if lenPlusOne == 0 {
		return -1, nil // Null array
	}
	return int(lenPlusOne - 1), nil
}
