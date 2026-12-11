# Debezium Connector configuration
Partition routing is applied to `tick_price` to preserve the order of events for the same symbol, so the downstream Flink processor can correctly compute order-sensitive columns like `first_bid` and `last_ask`.

```json
"topic.creation.default.partitions": "3", -- Make sure 3 partitions is created per table

"transforms": "routeTicks", -- Define transformation
"transforms.routeTicks.type": "io.debezium.transforms.partitions.PartitionRouting",
"transforms.routeTicks.partition.payload.fields": "change.symbol", -- Use symbol column as parition key
"transforms.routeTicks.partition.topic.num": "3",
"transforms.routeTicks.predicate": "isTickTopic",
"predicates": "isTickTopic", -- Apply transformation only to tick_price table
"predicates.isTickTopic.type": "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
"predicates.isTickTopic.pattern": "source_db\\.public\\.tick_price"
```