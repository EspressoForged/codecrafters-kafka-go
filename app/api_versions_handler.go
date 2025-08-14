package main

import (
	"bytes"
	"log/slog"
	"net"
)

// api_versions_handler.go contains the handler for the Kafka ApiVersions API command.

// handleApiVersions processes an ApiVersions request and sends a response.
// It checks the requested version and delegates to helper functions.
func handleApiVersions(conn net.Conn, logger *slog.Logger, header *RequestHeader) error {
	if header.ApiVersion < 0 || header.ApiVersion > 4 {
		return sendUnsupportedVersionResponse(conn, header.CorrelationID)
	}
	logger.Info("sending valid ApiVersions response", "version", header.ApiVersion)

	// Create the response struct, populating it from the centralized list.
	response := &ApiVersionsResponse{
		ErrorCode:      NoError,
		ApiKeys:        SupportedAPIs,
		ThrottleTimeMs: 0,
	}

	return sendApiVersionsResponse(conn, header.CorrelationID, response)
}

// sendApiVersionsResponse constructs and sends a successful ApiVersions response
// by using the Encoder interface on the ApiVersionsResponse struct.
func sendApiVersionsResponse(conn net.Conn, correlationID int32, resp *ApiVersionsResponse) error {
	// Serialize the response body by calling the WriteTo method.
	responseBody := new(bytes.Buffer)
	if _, err := resp.WriteTo(responseBody); err != nil {
		return err
	}

	// Prepend the header and send the full response.
	fullResponse, err := encodeResponse(correlationID, responseBody.Bytes(), 0)
	if err != nil {
		return err
	}
	_, err = conn.Write(fullResponse)
	return err
}

// sendUnsupportedVersionResponse constructs and sends an error response for an unsupported version.
func sendUnsupportedVersionResponse(conn net.Conn, correlationID int32) error {
	// This can also be refactored to use the Encoder pattern.
	response := &ApiVersionsResponse{
		ErrorCode:      UnsupportedVersion,
		ApiKeys:        []ApiVersion{}, // Empty array for an error response
		ThrottleTimeMs: 0,
	}
	return sendApiVersionsResponse(conn, correlationID, response)
}
