# How to add topic

- `docker exec -it <container_id> /bin/sh`
- `kafka-topics --create --bootstrap-server localhost:9092 --topic my-test-topic --partitions 3 --replication-factor 3`

### Delete topic
- `kafka-topics --delete --bootstrap-server localhost:9092 --topic my-test-topic`

