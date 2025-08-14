package main

import (
	"crypto/rand"
	"fmt"
)

// uuid.go provides a UUID type and helper functions for creating and manipulating
// 128-bit universally unique identifiers, as required by the Kafka protocol.

// UUID is a 16-byte identifier.
type UUID [16]byte

// Nil is a special UUID value representing all zeros.
var Nil = UUID{}

// String returns the canonical string representation of the UUID:
// xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
func (u UUID) String() string {
	return fmt.Sprintf("%x-%x-%x-%x-%x",
		u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}

// IsNil returns true if the UUID is the Nil UUID (all zeros).
func (u UUID) IsNil() bool {
	return u == Nil
}

// NewUUID generates a new Version 4 random UUID.
func NewUUID() (UUID, error) {
	var u UUID
	_, err := rand.Read(u[:])
	if err != nil {
		return Nil, err
	}

	// Set version (4) and variant (10) bits as per RFC 4122.
	u[6] = (u[6] & 0x0f) | 0x40 // Version 4
	u[8] = (u[8] & 0x3f) | 0x80 // Variant 10

	return u, nil
}

// FromBytes creates a UUID from a 16-byte slice.
func FromBytes(b []byte) (UUID, error) {
	if len(b) != 16 {
		return Nil, fmt.Errorf("invalid UUID length: %d", len(b))
	}
	var u UUID
	copy(u[:], b)
	return u, nil
}
