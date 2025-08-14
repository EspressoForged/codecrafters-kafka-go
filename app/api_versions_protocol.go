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

// WriteTo serializes the ApiVersionsResponse to a writer, implementing the Encoder interface.
func (r *ApiVersionsResponse) WriteTo(w io.Writer) error {
	if err := binary.Write(w, binary.BigEndian, r.ErrorCode); err != nil {
		return err
	}

	if err := writeCompactArrayLength(w, len(r.ApiKeys)); err != nil {
		return err
	}
	for _, apiKey := range r.ApiKeys {
		if err := binary.Write(w, binary.BigEndian, apiKey.ApiKey); err != nil {
			return err
		}
		if err := binary.Write(w, binary.BigEndian, apiKey.MinVersion); err != nil {
			return err
		}
		if err := binary.Write(w, binary.BigEndian, apiKey.MaxVersion); err != nil {
			return err
		}
		// Tagged fields
		if err := writeUvarint(w, 0); err != nil {
			return err
		}
	}

	if err := binary.Write(w, binary.BigEndian, r.ThrottleTimeMs); err != nil {
		return err
	}
	// Tagged fields
	return writeUvarint(w, 0)
}

// ApiVersion defines the supported version range for a single API key.
type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}
