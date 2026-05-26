// Package kafka provides a Kafka client modeled on segmentio/kafka-go.
//
// The package exposes a low-level Conn type that wraps a TCP connection and
// speaks the Kafka wire protocol, and higher-level Reader and Writer types
// that compose on top of Conn to make typical consume and produce workflows
// easier to implement.
package kafka
