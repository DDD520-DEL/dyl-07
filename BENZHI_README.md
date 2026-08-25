基于 Go 实现的分布式消息队列项目，一款后端服务，完成消息发布、分区存储与消费组拉取。

## 快速开始

```bash
go build -mod=vendor ./...
go test -mod=vendor ./...
```

## 接口

- POST /produce 批量发布消息
- GET /consume 消费组拉取消息
- POST /offset 提交消费进度
- POST /group 创建/删除消费组
- POST /rebalance 分区重平衡
- POST /archive 分区归档
- POST /heartbeat broker 节点心跳
- GET /query 查询分区消息与水位
