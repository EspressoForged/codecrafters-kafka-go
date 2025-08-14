package main

// api_versions_protocol.go contains the Go structs that map to the schema
// of the Kafka ApiVersions API request and response objects.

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
