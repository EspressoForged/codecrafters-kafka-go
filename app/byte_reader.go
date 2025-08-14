package main

import (
	"encoding/binary"
	"fmt"
)

// byte_reader.go contains a generic utility for reading primitive data types
// from a byte slice in a streaming fashion. It is completely agnostic of the
// Kafka protocol and can be reused for any binary parsing task.

// PrimitiveError represents a low-level parsing error, such as reading past
// the end of a buffer.
type PrimitiveError struct {
	Message string
	Err     error
}

func (e *PrimitiveError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func NewPrimitiveError(message string) *PrimitiveError {
	return &PrimitiveError{Message: message}
}

// NewPrimitiveErrorWithCause creates a new PrimitiveError that wraps an existing error.
func NewPrimitiveErrorWithCause(message string, err error) *PrimitiveError {
	return &PrimitiveError{Message: message, Err: err}
}

// ByteReader wraps a byte slice to provide safe, sequential reading of data.
type ByteReader struct {
	data   []byte
	offset int
}

// NewByteReader creates a new ByteReader that reads from the provided data slice.
func NewByteReader(data []byte) *ByteReader {
	return &ByteReader{data: data, offset: 0}
}

// HasRemaining returns true if there are unread bytes in the buffer.
func (br *ByteReader) HasRemaining() bool {
	return br.offset < len(br.data)
}

// Remaining returns the number of unread bytes.
func (br *ByteReader) Remaining() int {
	return len(br.data) - br.offset
}

// ReadInt8 reads a single byte as an int8.
func (br *ByteReader) ReadInt8() (int8, error) {
	if br.Remaining() < 1 {
		return 0, NewPrimitiveError("insufficient data for int8")
	}
	val := int8(br.data[br.offset])
	br.offset++
	return val, nil
}

// ReadInt16 reads two bytes as a big-endian int16.
func (br *ByteReader) ReadInt16() (int16, error) {
	if br.Remaining() < 2 {
		return 0, NewPrimitiveError("insufficient data for int16")
	}
	val := int16(binary.BigEndian.Uint16(br.data[br.offset:]))
	br.offset += 2
	return val, nil
}

// ReadInt32 reads four bytes as a big-endian int32.
func (br *ByteReader) ReadInt32() (int32, error) {
	if br.Remaining() < 4 {
		return 0, NewPrimitiveError("insufficient data for int32")
	}
	val := int32(binary.BigEndian.Uint32(br.data[br.offset:]))
	br.offset += 4
	return val, nil
}

// ReadInt64 reads eight bytes as a big-endian int64.
func (br *ByteReader) ReadInt64() (int64, error) {
	if br.Remaining() < 8 {
		return 0, NewPrimitiveError("insufficient data for int64")
	}
	val := int64(binary.BigEndian.Uint64(br.data[br.offset:]))
	br.offset += 8
	return val, nil
}

// ReadUInt32 reads four bytes as a big-endian uint32.
func (br *ByteReader) ReadUInt32() (uint32, error) {
	if br.Remaining() < 4 {
		return 0, NewPrimitiveError("insufficient data for uint32")
	}
	val := binary.BigEndian.Uint32(br.data[br.offset:])
	br.offset += 4
	return val, nil
}

// ReadBytes reads a slice of bytes of a given length.
func (br *ByteReader) ReadBytes(length int) ([]byte, error) {
	if br.Remaining() < length {
		return nil, NewPrimitiveError("insufficient data for byte array")
	}
	result := make([]byte, length)
	copy(result, br.data[br.offset:br.offset+length])
	br.offset += length
	return result, nil
}

// ReadUnsignedVarInt reads a variable-length unsigned integer.
func (br *ByteReader) ReadUnsignedVarInt() (uint32, error) {
	var result uint32
	var shift uint
	bytesRead := 0

	for br.HasRemaining() && bytesRead < 5 {
		b := br.data[br.offset]
		br.offset++
		bytesRead++

		result |= uint32(b&0x7F) << shift
		if (b & 0x80) == 0 {
			return result, nil
		}
		shift += 7
	}

	if bytesRead >= 5 {
		return 0, NewPrimitiveError("varint too long")
	}
	return 0, NewPrimitiveError("insufficient data for varint")
}

// ReadVarInt reads a zigzag-encoded variable-length integer.
func (br *ByteReader) ReadVarInt() (int32, error) {
	unsigned, err := br.ReadUnsignedVarInt()
	if err != nil {
		return 0, err
	}
	// Zigzag decode
	return int32((unsigned >> 1) ^ (-(unsigned & 1))), nil
}

// ReadUUID reads 16 bytes as a UUID.
func (br *ByteReader) ReadUUID() (UUID, error) {
	if br.Remaining() < 16 {
		return Nil, NewPrimitiveError("insufficient data for UUID")
	}
	uuidBytes := make([]byte, 16)
	copy(uuidBytes, br.data[br.offset:br.offset+16])
	br.offset += 16
	return FromBytes(uuidBytes)
}
