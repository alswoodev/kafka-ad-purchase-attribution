# kafka-ad-purchase-attribution
A Kafka-based project to analyze the impact of advertisements on user purchases.

## Execute
1. run kafka container
``` bash
docker compose up -d
```

2. generate topic
``` bash
docker exec -it kafka bash

kafka-topics --create \
--bootstrap-server localhost:9092 \
--replication-factor 1 \
--partitions 1 \
--topic ad

kafka-topics --create \
--bootstrap-server localhost:9092 \
--replication-factor 1 \
--partitions 1 \
--topic purchase

kafka-topics --create \
--bootstrap-server localhost:9092 \
--replication-factor 1 \
--partitions 1 \
--topic adAttribution
```

3. run the application

4. consume topic 'adAttribution' and produce message
``` bash
kafka-console-consumer \
--bootstrap-server localhost:9092 \
--topic adAttribution \
--from-beginning \
--property print.key=true

kafka-console-producer \
--bootstrap-server localhost:9092 \
--topic ad
>{"userId": "5", "productId": "5", "adId": "5", "adType": "banner", "watchingTime": "30", "watchingAt": "20260315070000"}

kafka-console-producer \
--bootstrap-server localhost:9092 \
--topic purchase
>{ "orderId": "5", "userId": "5",  "product": {"id": "5", "price":"12000"},  "purchasedAt": "20260203150000"}
```
