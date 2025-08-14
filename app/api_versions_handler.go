package main

import (
	"bytes"
	"encoding/binary"
	"log/slog"
	"net"
)

// handleApiVersions processes an ApiVersions request and sends a response.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
		return sendUnsupportedVersionResponse(conn, header.CorrelationID)
	}
	logger.Info("sending valid ApiVersions response", "version", header.ApiVersion)
	return sendValidApiVersionsResponse(conn, header.CorrelationID)
}

// sendValidApiVersionsResponse constructs and sends a successful ApiVersions response.
func sendValidApiVersionsResponse(conn net.Conn, correlationID int32) error {
	supportedAPIs := []ApiVersion{
		{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
		{ApiKey: DescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
		{ApiKey: Fetch, MinVersion: 0, MaxVersion: 16},
	}
	responseBody := new(bytes.Buffer)
	binary.Write(responseBody, binary.BigEndian, NoError)
	writeCompactArrayLength(responseBody, len(supportedAPIs))
	for _, apiKey := range supportedAPIs {
		binary.Write(responseBody, binary.BigEndian, apiKey.ApiKey)
		binary.Write(responseBody, binary.BigEndian, apiKey.MinVersion)
		binary.Write(responseBody, binary.BigEndian, apiKey.MaxVersion)
		writeUvarint(responseBody, 0)
	}
	binary.Write(responseBody, binary.BigEndian, int32(0))
	writeUvarint(responseBody, 0)
	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 0)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}

// sendUnsupportedVersionResponse constructs and sends an error response for an unsupported version.
func sendUnsupportedVersionResponse(conn net.Conn, correlationID int32) error {
	responseBody := new(bytes.Buffer)
	binary.Write(responseBody, binary.BigEndian, UnsupportedVersion)
	writeCompactArrayLength(responseBody, 0)
	binary.Write(responseBody, binary.BigEndian, int32(0))
	writeUvarint(responseBody, 0)
	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 0)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}
