package model

// Message 是一条队列消息。
type Message struct {
	Topic     string
	Partition string
	Seq       int64
	Key       string
	Value     string
	Ts        int64
}

// PartitionRef 定位一个分区。
type PartitionRef struct {
	Topic     string
	Partition string
}

// OffsetWatermark 记录消费组某分区的已提交水位。
type OffsetWatermark struct {
	Group    string
	Topic    string
	Partition string
	Offset   int64
}

// ConsumerGroup 是消费组信息。
type ConsumerGroup struct {
	ID       string
	Topics   []string
	Created  int64
}

// Session 是消费者会话。
type Session struct {
	Group   string
	Client  string
	LastSeen int64
}

// BrokerNode 是 broker 节点注册信息。
type BrokerNode struct {
	ID       string
	Addr     string
	LastSeen int64
}

// DeadLetter 是一条死信记录。
type DeadLetter struct {
	ID     string
	Topic  string
	Reason string
	Raw    string
	Ts     int64
}

// Delivery 是一次投递记录。
type Delivery struct {
	Group    string
	Topic    string
	Partition string
	Message  Message
}

// StatusReport 是状态接口返回的汇总。
type StatusReport struct {
	Nodes      int
	Groups     int
	Sessions   int
	Topics     int
	Messages   int64
	DeadLetters int64
	Deliveries int64
	Offsets    int
	Archived   int
}
