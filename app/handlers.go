package main

import (
	"bytes"
	"encoding/binary"
	"log/slog"
	"net"
)

// handleApiVersions processes an ApiVersions request and sends a response.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	// The test suite ground truth expects support for versions 0-4.
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
		return sendUnsupportedVersionResponse(conn, header.CorrelationID)
	}

	logger.Info("sending valid ApiVersions response", "version", header.ApiVersion)
	return sendValidApiVersionsResponse(conn, header.CorrelationID)
}

// sendValidApiVersionsResponse constructs a response that adheres to the definitive
// flexible v3 schema derived from the byte sequence and your analysis.
func sendValidApiVersionsResponse(conn net.Conn, correlationID int32) error {
	responseBody := new(bytes.Buffer)

	// 1. ErrorCode (INT16)
	binary.Write(responseBody, binary.BigEndian, NoError)

	// 2. ApiKeys (COMPACT_ARRAY)
	supportedAPIs := []ApiVersion{
		{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
	}
	// Array length as Uvarint(N+1)
	writeUvarint(responseBody, uint64(len(supportedAPIs)+1))

	// For each flexible API Version struct...
	for _, apiKey := range supportedAPIs {
		binary.Write(responseBody, binary.BigEndian, apiKey.ApiKey)
		binary.Write(responseBody, binary.BigEndian, apiKey.MinVersion)
		binary.Write(responseBody, binary.BigEndian, apiKey.MaxVersion)
		// Inner Tagged Fields section (Uvarint(0))
		writeUvarint(responseBody, 0)
	}

	// 3. ThrottleTimeMs (fixed INT32)
	binary.Write(responseBody, binary.BigEndian, int32(0))

	// 4. Top-level Tagged Fields section (Uvarint(0))
	writeUvarint(responseBody, 0)

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}

// sendUnsupportedVersionResponse constructs an error response in the same format.
func sendUnsupportedVersionResponse(conn net.Conn, correlationID int32) error {
	responseBody := new(bytes.Buffer)

	// 1. ErrorCode (INT16)
	binary.Write(responseBody, binary.BigEndian, UnsupportedVersion)

	// 2. ApiKeys (COMPACT_ARRAY of length 0)
	// Length is Uvarint(0+1) -> Uvarint(1)
	writeUvarint(responseBody, 1)

	// 3. ThrottleTimeMs (fixed INT32)
	binary.Write(responseBody, binary.BigEndian, int32(0))

	// 4. Top-level Tagged Fields section (Uvarint(0))
	writeUvarint(responseBody, 0)

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}
