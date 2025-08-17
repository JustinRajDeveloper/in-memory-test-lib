package com.example.testlib.servers;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure Java in-memory Kafka server implementation
 * Supports topic creation, message production, and consumption
 */
public class InMemoryKafkaServer {

    private static final Logger logger = LoggerFactory.getLogger(InMemoryKafkaServer.class);

    public int getPort() {
        return port;
    }

    private final int port;
    private Channel serverChannel;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;

    // In-memory storage
    private final Map<String, KafkaTopic> topics = new ConcurrentHashMap<>();
    private final Map<String, KafkaConsumerGroup> consumerGroups = new ConcurrentHashMap<>();
    private final AtomicLong messageIdGenerator = new AtomicLong(0);

    public InMemoryKafkaServer(int port) {
        this.port = port;
    }

    public void start() {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 100)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        public void initChannel(SocketChannel ch) {
                            ChannelPipeline p = ch.pipeline();
                            p.addLast(new LengthFieldBasedFrameDecoder(1048576, 0, 4, 0, 4));
                            p.addLast(new LengthFieldPrepender(4));
                            p.addLast(new KafkaProtocolHandler(InMemoryKafkaServer.this));
                        }
                    });

            serverChannel = b.bind(port).sync().channel();
            logger.info("In-Memory Kafka server started on port {}", port);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to start Kafka server", e);
        }
    }

    public void stop() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        logger.info("In-Memory Kafka server stopped");
    }

    // Topic management
    public void createTopic(String topicName, int partitions) {
        createTopic(topicName, partitions, (short) 1);
    }

    public void createTopic(String topicName, int partitions, short replicationFactor) {
        if (topics.containsKey(topicName)) {
            logger.warn("Topic {} already exists", topicName);
            return;
        }

        KafkaTopic topic = new KafkaTopic(topicName, partitions, replicationFactor);
        topics.put(topicName, topic);
        logger.info("Created topic: {} with {} partitions", topicName, partitions);
    }

    public void deleteTopic(String topicName) {
        KafkaTopic removed = topics.remove(topicName);
        if (removed != null) {
            logger.info("Deleted topic: {}", topicName);
        } else {
            logger.warn("Topic {} does not exist", topicName);
        }
    }

    public boolean topicExists(String topicName) {
        return topics.containsKey(topicName);
    }

    public Set<String> listTopics() {
        return new HashSet<>(topics.keySet());
    }

    public KafkaTopic getTopic(String topicName) {
        return topics.get(topicName);
    }

    // Message production
    public void produce(String topic, String key, String value) {
        produce(topic, key, value, null);
    }

    public void produce(String topic, String key, String value, Map<String, String> headers) {
        KafkaTopic kafkaTopic = topics.get(topic);
        if (kafkaTopic == null) {
            // Auto-create topic if it doesn't exist
            createTopic(topic, 1);
            kafkaTopic = topics.get(topic);
        }

        // Calculate partition (simple hash-based partitioning)
        int partition = calculatePartition(key, kafkaTopic.getPartitionCount());

        KafkaMessage message = new KafkaMessage(
                messageIdGenerator.incrementAndGet(),
                topic,
                partition,
                key,
                value,
                System.currentTimeMillis(),
                headers
        );

        kafkaTopic.addMessage(partition, message);
        logger.debug("Produced message to topic: {}, partition: {}, key: {}", topic, partition, key);
    }

    private int calculatePartition(String key, int partitionCount) {
        if (key == null) {
            return (int) (messageIdGenerator.get() % partitionCount);
        }
        return Math.abs(key.hashCode()) % partitionCount;
    }

    // Message consumption
    public List<KafkaMessage> consume(String topic, String groupId, long offset) {
        return consume(topic, groupId, offset, 100); // Default max messages
    }

    public List<KafkaMessage> consume(String topic, String groupId, long offset, int maxMessages) {
        KafkaTopic kafkaTopic = topics.get(topic);
        if (kafkaTopic == null) {
            return Collections.emptyList();
        }

        KafkaConsumerGroup consumerGroup = consumerGroups.computeIfAbsent(groupId,
                k -> new KafkaConsumerGroup(groupId));

        List<KafkaMessage> messages = new ArrayList<>();

        // Consume from all partitions
        for (int partition = 0; partition < kafkaTopic.getPartitionCount(); partition++) {
            long currentOffset = consumerGroup.getOffset(topic, partition);
            if (offset > currentOffset) {
                currentOffset = offset;
            }

            List<KafkaMessage> partitionMessages = kafkaTopic.getMessages(partition, currentOffset, maxMessages);
            messages.addAll(partitionMessages);

            // Update offset
            if (!partitionMessages.isEmpty()) {
                long newOffset = partitionMessages.get(partitionMessages.size() - 1).getOffset() + 1;
                consumerGroup.setOffset(topic, partition, newOffset);
            }
        }

        // Sort by offset
        messages.sort(Comparator.comparing(KafkaMessage::getOffset));

        return messages.size() > maxMessages ? messages.subList(0, maxMessages) : messages;
    }

    public List<KafkaMessage> consumeFromPartition(String topic, int partition, String groupId, long offset, int maxMessages) {
        KafkaTopic kafkaTopic = topics.get(topic);
        if (kafkaTopic == null) {
            return Collections.emptyList();
        }

        KafkaConsumerGroup consumerGroup = consumerGroups.computeIfAbsent(groupId,
                k -> new KafkaConsumerGroup(groupId));

        long currentOffset = consumerGroup.getOffset(topic, partition);
        if (offset > currentOffset) {
            currentOffset = offset;
        }

        List<KafkaMessage> messages = kafkaTopic.getMessages(partition, currentOffset, maxMessages);

        // Update offset
        if (!messages.isEmpty()) {
            long newOffset = messages.get(messages.size() - 1).getOffset() + 1;
            consumerGroup.setOffset(topic, partition, newOffset);
        }

        return messages;
    }

    // Consumer group management
    public void commitOffset(String groupId, String topic, int partition, long offset) {
        KafkaConsumerGroup consumerGroup = consumerGroups.computeIfAbsent(groupId,
                k -> new KafkaConsumerGroup(groupId));
        consumerGroup.setOffset(topic, partition, offset);
        logger.debug("Committed offset for group: {}, topic: {}, partition: {}, offset: {}",
                groupId, topic, partition, offset);
    }

    public long getCommittedOffset(String groupId, String topic, int partition) {
        KafkaConsumerGroup consumerGroup = consumerGroups.get(groupId);
        return consumerGroup != null ? consumerGroup.getOffset(topic, partition) : 0L;
    }

    public Set<String> listConsumerGroups() {
        return new HashSet<>(consumerGroups.keySet());
    }

    // Statistics and monitoring
    public long getTopicMessageCount(String topic) {
        KafkaTopic kafkaTopic = topics.get(topic);
        return kafkaTopic != null ? kafkaTopic.getTotalMessageCount() : 0L;
    }

    public long getPartitionMessageCount(String topic, int partition) {
        KafkaTopic kafkaTopic = topics.get(topic);
        return kafkaTopic != null ? kafkaTopic.getPartitionMessageCount(partition) : 0L;
    }

    public Map<String, Long> getTopicStats() {
        Map<String, Long> stats = new HashMap<>();
        for (Map.Entry<String, KafkaTopic> entry : topics.entrySet()) {
            stats.put(entry.getKey(), entry.getValue().getTotalMessageCount());
        }
        return stats;
    }

    // Admin operations
    public void reset() {
        topics.clear();
        consumerGroups.clear();
        messageIdGenerator.set(0);
        logger.info("Reset all Kafka data");
    }

    public void resetTopic(String topicName) {
        KafkaTopic topic = topics.get(topicName);
        if (topic != null) {
            topic.reset();
            logger.info("Reset topic: {}", topicName);
        }
    }

    public void resetConsumerGroup(String groupId) {
        consumerGroups.remove(groupId);
        logger.info("Reset consumer group: {}", groupId);
    }

    // Inner class: KafkaMessage
    public static class KafkaMessage {
        private final long offset;
        private final String topic;
        private final int partition;
        private final String key;
        private final String value;
        private final long timestamp;
        private final Map<String, String> headers;

        public KafkaMessage(long offset, String topic, int partition, String key, String value,
                            long timestamp, Map<String, String> headers) {
            this.offset = offset;
            this.topic = topic;
            this.partition = partition;
            this.key = key;
            this.value = value;
            this.timestamp = timestamp;
            this.headers = headers != null ? new HashMap<>(headers) : new HashMap<>();
        }

        // Getters
        public long getOffset() { return offset; }
        public String getTopic() { return topic; }
        public int getPartition() { return partition; }
        public String getKey() { return key; }
        public String getValue() { return value; }
        public long getTimestamp() { return timestamp; }
        public Map<String, String> getHeaders() { return new HashMap<>(headers); }

        @Override
        public String toString() {
            return "KafkaMessage{" +
                    "offset=" + offset +
                    ", topic='" + topic + '\'' +
                    ", partition=" + partition +
                    ", key='" + key + '\'' +
                    ", value='" + value + '\'' +
                    ", timestamp=" + timestamp +
                    ", headers=" + headers +
                    '}';
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            KafkaMessage that = (KafkaMessage) o;
            return offset == that.offset &&
                    partition == that.partition &&
                    timestamp == that.timestamp &&
                    Objects.equals(topic, that.topic) &&
                    Objects.equals(key, that.key) &&
                    Objects.equals(value, that.value) &&
                    Objects.equals(headers, that.headers);
        }

        @Override
        public int hashCode() {
            return Objects.hash(offset, topic, partition, key, value, timestamp, headers);
        }
    }

    // Inner class: KafkaTopic
    public static class KafkaTopic {
        private final String name;
        private final int partitionCount;
        private final short replicationFactor;
        private final Map<Integer, List<KafkaMessage>> partitions;
        private final AtomicLong partitionOffsetGenerator;

        public KafkaTopic(String name, int partitionCount, short replicationFactor) {
            this.name = name;
            this.partitionCount = partitionCount;
            this.replicationFactor = replicationFactor;
            this.partitions = new ConcurrentHashMap<>();
            this.partitionOffsetGenerator = new AtomicLong(0);

            // Initialize partitions
            for (int i = 0; i < partitionCount; i++) {
                partitions.put(i, new CopyOnWriteArrayList<>());
            }
        }

        public void addMessage(int partition, KafkaMessage message) {
            if (partition < 0 || partition >= partitionCount) {
                throw new IllegalArgumentException("Invalid partition: " + partition);
            }

            // Create new message with correct offset
            KafkaMessage messageWithOffset = new KafkaMessage(
                    partitionOffsetGenerator.incrementAndGet(),
                    message.getTopic(),
                    partition,
                    message.getKey(),
                    message.getValue(),
                    message.getTimestamp(),
                    message.getHeaders()
            );

            partitions.get(partition).add(messageWithOffset);
        }

        public List<KafkaMessage> getMessages(int partition, long fromOffset, int maxMessages) {
            if (partition < 0 || partition >= partitionCount) {
                return Collections.emptyList();
            }

            List<KafkaMessage> partitionMessages = partitions.get(partition);
            List<KafkaMessage> result = new ArrayList<>();

            for (KafkaMessage message : partitionMessages) {
                if (message.getOffset() >= fromOffset) {
                    result.add(message);
                    if (result.size() >= maxMessages) {
                        break;
                    }
                }
            }

            return result;
        }

        public long getTotalMessageCount() {
            return partitions.values().stream()
                    .mapToLong(List::size)
                    .sum();
        }

        public long getPartitionMessageCount(int partition) {
            List<KafkaMessage> partitionMessages = partitions.get(partition);
            return partitionMessages != null ? partitionMessages.size() : 0L;
        }

        public void reset() {
            partitions.values().forEach(List::clear);
            partitionOffsetGenerator.set(0);
        }

        // Getters
        public String getName() { return name; }
        public int getPartitionCount() { return partitionCount; }
        public short getReplicationFactor() { return replicationFactor; }
    }

    // Inner class: KafkaConsumerGroup
    private static class KafkaConsumerGroup {
        private final String groupId;
        private final Map<String, Long> offsets; // topic:partition -> offset

        public KafkaConsumerGroup(String groupId) {
            this.groupId = groupId;
            this.offsets = new ConcurrentHashMap<>();
        }

        public void setOffset(String topic, int partition, long offset) {
            String key = topic + ":" + partition;
            offsets.put(key, offset);
        }

        public long getOffset(String topic, int partition) {
            String key = topic + ":" + partition;
            return offsets.getOrDefault(key, 0L);
        }

        public String getGroupId() {
            return groupId;
        }

        public Map<String, Long> getAllOffsets() {
            return new HashMap<>(offsets);
        }

        public void reset() {
            offsets.clear();
        }
    }
}
