package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryKafkaServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class KafkaTestHelper {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaTestHelper.class);
    private final InMemoryKafkaServer server;
    
    public KafkaTestHelper(InMemoryKafkaServer server) {
        this.server = server;
    }
    
    public void createTopic(String topicName, int partitions) {
        server.createTopic(topicName, partitions);
    }
    
    public void publish(String topic, String key, String value) {
        server.produce(topic, key, value);
        logger.info("Published message to topic {}: {}", topic, value);
    }
    
    public List<InMemoryKafkaServer.KafkaMessage> consume(String topic, String groupId) {
        return server.consume(topic, groupId, 0);
    }
    
    public List<InMemoryKafkaServer.KafkaMessage> consume(String topic, String groupId, long offset) {
        return server.consume(topic, groupId, offset);
    }
    
    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all Kafka data");
    }
}
