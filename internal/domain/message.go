package domain

type Message struct {
	Key       []byte
	Value     []byte
	Header    map[string]string
	Topic     string
	Partition int
	Offset    int64
}
