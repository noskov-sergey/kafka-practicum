shell
```
docker exec -it 386c9ffb03759bfba5a5738a6f5e25b527beed12fa9e1daf9be3a9da82c21a49 /bin/sh
```

docker
```
kafka-topics --create --bootstrap-server localhost:9092 --topic practice_module1_topic --partitions 3 --replication-factor 2
```


команда:
```
kafka-topics --describe --topic practice_module1_topic --bootstrap-server localhost:9092
```

вывод:
```
Topic: practice_module1_topic   TopicId: SPLSmUbTTO6QVoytZ9ZIpg PartitionCount: 3       ReplicationFactor: 2    Configs:
        Topic: practice_module1_topic   Partition: 0    Leader: 1       Replicas: 1,2   Isr: 1,2
        Topic: practice_module1_topic   Partition: 1    Leader: 0       Replicas: 0,1   Isr: 0,1
        Topic: practice_module1_topic   Partition: 2    Leader: 2       Replicas: 2,0   Isr: 2,0
```