package kafka

// Record keeps Kafka metadata at the transport boundary.
type Record struct {
	Message
	Partition int32
	Offset    int64
}
