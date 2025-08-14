package main

import (
	"encoding/binary"
	"io"
)

// api_versions_protocol.go contains the Go structs that map to the schema
// of the Kafka ApiVersions API request and response objects.

// SupportedAPIs is the single source of truth for the API versions supported
// by this server implementation.
var SupportedAPIs = []ApiVersion{
	{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
	{ApiKey: DescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
	{ApiKey: Fetch, MinVersion: 0, MaxVersion: 16},
}

// ApiVersionsResponse defines the structure for a valid ApiVersions response body.
type ApiVersionsResponse struct {
	ErrorCode      int16
	ApiKeys        []ApiVersion
	ThrottleTimeMs int32
}

// WriteTo serializes the ApiVersionsResponse to a writer, implementing the
// standard io.WriterTo interface.
func (r *ApiVersionsResponse) WriteTo(w io.Writer) (int64, error) {
	var totalBytes int64

	// ErrorCode
	if err := binary.Write(w, binary.BigEndian, r.ErrorCode); err != nil {
		return totalBytes, err
	}
	totalBytes += 2

	// ApiKeys array
	n, err := writeCompactArrayLength(w, len(r.ApiKeys))
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	for _, apiKey := range r.ApiKeys {
		if err := binary.Write(w, binary.BigEndian, apiKey.ApiKey); err != nil {
			return totalBytes, err
		}
		totalBytes += 2
		if err := binary.Write(w, binary.BigEndian, apiKey.MinVersion); err != nil {
			return totalBytes, err
		}
		totalBytes += 2
		if err := binary.Write(w, binary.BigEndian, apiKey.MaxVersion); err != nil {
			return totalBytes, err
		}
		totalBytes += 2

		// Tagged fields
		n, err := writeUvarint(w, 0)
		totalBytes += int64(n)
		if err != nil {
			return totalBytes, err
		}
	}

	// ThrottleTimeMs
	if err := binary.Write(w, binary.BigEndian, r.ThrottleTimeMs); err != nil {
		return totalBytes, err
	}
	totalBytes += 4

	// Tagged fields
	n, err = writeUvarint(w, 0)
	totalBytes += int64(n)
	if err != nil {
		return totalBytes, err
	}

	return totalBytes, nil
}

// ApiVersion defines the supported version range for a single API key.
type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}
