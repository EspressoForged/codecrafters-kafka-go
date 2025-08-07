package main

import (
	"bytes"
	"encoding/binary"
	"log/slog"
	"net"
)

// handleApiVersions processes an ApiVersions request and sends a response.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	// The test suite expects support for versions 0-4.
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
		logger.Warn("unsupported ApiVersions version requested", "version", header.ApiVersion)
		return sendUnsupportedVersionResponse(conn, header.CorrelationID)
	}

	logger.Info("sending valid ApiVersions response", "version", header.ApiVersion)
	return sendValidApiVersionsResponse(conn, header.CorrelationID)
}

// sendValidApiVersionsResponse constructs and sends a successful ApiVersions response.
func sendValidApiVersionsResponse(conn net.Conn, correlationID int32) error {
	// Our server supports ApiVersions (key 18) from version 0 to 4.
	// This will be expanded as we add more handlers.
	supportedAPIs := []ApiVersion{
		{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
	}

	responseBody := new(bytes.Buffer)

	// ErrorCode (int16)
	binary.Write(responseBody, binary.BigEndian, NoError)
	// ThrottleTimeMs (int32) - Not used in v4, but good practice to include
	binary.Write(responseBody, binary.BigEndian, int32(0))
	// ApiKeys (Array) - First write the length of the array
	binary.Write(responseBody, binary.BigEndian, int32(len(supportedAPIs)))

	for _, apiKey := range supportedAPIs {
		binary.Write(responseBody, binary.BigEndian, apiKey.ApiKey)
		binary.Write(responseBody, binary.BigEndian, apiKey.MinVersion)
		binary.Write(responseBody, binary.BigEndian, apiKey.MaxVersion)
	}

	// TaggedFields (Uvarint) - 0 for none
	binary.Write(responseBody, binary.BigEndian, byte(0))

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}

// sendUnsupportedVersionResponse constructs and sends an error response for an unsupported version.
func sendUnsupportedVersionResponse(conn net.Conn, correlationID int32) error {
	responseBody := new(bytes.Buffer)

	// ErrorCode (int16)
	binary.Write(responseBody, binary.BigEndian, UnsupportedVersion)
	// ThrottleTimeMs (int32)
	binary.Write(responseBody, binary.BigEndian, int32(0))
	// ApiKeys (Array) - Length 0 for error responses
	binary.Write(responseBody, binary.BigEndian, int32(0))
	// TaggedFields (Uvarint) - 0 for none
	binary.Write(responseBody, binary.BigEndian, byte(0))

	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes())
	if err != nil {
		return err
	}

	_, err = conn.Write(fullResponse)
	return err
}
