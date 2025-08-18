package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryKafkaServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class KafkaTestHelper {

    private static final Logger logger = LoggerFactory.getLogger(KafkaTestHelper.class);
    private final InMemoryKafkaServer server;

    // Increase default max messages for high-volume testing
    private static final int DEFAULT_MAX_MESSAGES = 10000;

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

    // Updated consume methods with higher default limits
    public List<InMemoryKafkaServer.KafkaMessage> consume(String topic, String groupId) {
        return server.consume(topic, groupId, 0, DEFAULT_MAX_MESSAGES);
    }

    public List<InMemoryKafkaServer.KafkaMessage> consume(String topic, String groupId, long offset) {
        return server.consume(topic, groupId, offset, DEFAULT_MAX_MESSAGES);
    }

    // New method to specify exact max messages
    public List<InMemoryKafkaServer.KafkaMessage> consume(String topic, String groupId, long offset, int maxMessages) {
        return server.consume(topic, groupId, offset, maxMessages);
    }

    // Consume all available messages (no limit)
    public List<InMemoryKafkaServer.KafkaMessage> consumeAll(String topic, String groupId) {
        return server.consume(topic, groupId, 0, Integer.MAX_VALUE);
    }

    // Consume all available messages from specific offset
    public List<InMemoryKafkaServer.KafkaMessage> consumeAll(String topic, String groupId, long offset) {
        return server.consume(topic, groupId, offset, Integer.MAX_VALUE);
    }

    // Consume from specific partition
    public List<InMemoryKafkaServer.KafkaMessage> consumeFromPartition(String topic, int partition, String groupId, long offset) {
        return server.consumeFromPartition(topic, partition, groupId, offset, DEFAULT_MAX_MESSAGES);
    }

    public List<InMemoryKafkaServer.KafkaMessage> consumeFromPartition(String topic, int partition, String groupId, long offset, int maxMessages) {
        return server.consumeFromPartition(topic, partition, groupId, offset, maxMessages);
    }

    // Utility methods for testing
    public long getTopicMessageCount(String topic) {
        return server.getTopicMessageCount(topic);
    }

    public long getPartitionMessageCount(String topic, int partition) {
        return server.getPartitionMessageCount(topic, partition);
    }

    public void commitOffset(String groupId, String topic, int partition, long offset) {
        server.commitOffset(groupId, topic, partition, offset);
    }

    public long getCommittedOffset(String groupId, String topic, int partition) {
        return server.getCommittedOffset(groupId, topic, partition);
    }

    // Topic management
    public void deleteTopic(String topicName) {
        server.deleteTopic(topicName);
    }

    public boolean topicExists(String topicName) {
        return server.topicExists(topicName);
    }

    public void resetTopic(String topicName) {
        server.resetTopic(topicName);
    }

    public void resetConsumerGroup(String groupId) {
        server.resetConsumerGroup(groupId);
    }

    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all Kafka data");
    }
}