package com.example.testlib.servers;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Set;

/**
 * Simple Kafka protocol handler for the in-memory server
 * Handles basic Kafka wire protocol messages
 */
public class KafkaProtocolHandler extends SimpleChannelInboundHandler<ByteBuf> {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProtocolHandler.class);
    private final InMemoryKafkaServer server;

    // Kafka API keys
    private static final short PRODUCE_REQUEST = 0;
    private static final short FETCH_REQUEST = 1;
    private static final short METADATA_REQUEST = 3;
    private static final short API_VERSIONS_REQUEST = 18;

    public KafkaProtocolHandler(InMemoryKafkaServer server) {
        this.server = server;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
        try {
            if (msg.readableBytes() < 8) {
                // Not enough data for a valid Kafka request
                return;
            }

            // Read Kafka request header
            int messageSize = msg.readInt();
            short apiKey = msg.readShort();
            short apiVersion = msg.readShort();
            int correlationId = msg.readInt();

            logger.debug("Received Kafka request - API Key: {}, Version: {}, Correlation ID: {}",
                    apiKey, apiVersion, correlationId);

            // Handle different request types
            ByteBuf response;
            switch (apiKey) {
                case API_VERSIONS_REQUEST:
                    response = handleApiVersionsRequest(correlationId);
                    break;
                case METADATA_REQUEST:
                    response = handleMetadataRequest(correlationId, msg);
                    break;
                case PRODUCE_REQUEST:
                    response = handleProduceRequest(correlationId, msg);
                    break;
                case FETCH_REQUEST:
                    response = handleFetchRequest(correlationId, msg);
                    break;
                default:
                    response = handleUnsupportedRequest(correlationId);
                    break;
            }

            ctx.writeAndFlush(response);

        } catch (Exception e) {
            logger.error("Error handling Kafka protocol message", e);
            // Send error response
            ByteBuf errorResponse = createErrorResponse(-1, (short) -1);
            ctx.writeAndFlush(errorResponse);
        }
    }

    private ByteBuf handleApiVersionsRequest(int correlationId) {
        ByteBuf response = Unpooled.buffer();

        // Response header
        response.writeInt(0); // Will update size later
        response.writeInt(correlationId);

        // Error code
        response.writeShort(0); // No error

        // API versions array
        response.writeInt(4); // Number of API versions

        // Produce API
        response.writeShort(PRODUCE_REQUEST);
        response.writeShort(0); // Min version
        response.writeShort(7); // Max version

        // Fetch API
        response.writeShort(FETCH_REQUEST);
        response.writeShort(0); // Min version
        response.writeShort(11); // Max version

        // Metadata API
        response.writeShort(METADATA_REQUEST);
        response.writeShort(0); // Min version
        response.writeShort(9); // Max version

        // ApiVersions API
        response.writeShort(API_VERSIONS_REQUEST);
        response.writeShort(0); // Min version
        response.writeShort(2); // Max version

        // Throttle time
        response.writeInt(0);

        // Update size
        int size = response.readableBytes() - 4;
        response.setInt(0, size);

        return response;
    }

    private ByteBuf handleMetadataRequest(int correlationId, ByteBuf request) {
        ByteBuf response = Unpooled.buffer();

        // Response header
        response.writeInt(0); // Will update size later
        response.writeInt(correlationId);

        // Throttle time
        response.writeInt(0);

        // Brokers array
        response.writeInt(1); // One broker
        response.writeInt(1); // Broker ID
        writeString(response, "localhost"); // Host
        response.writeInt(server.getPort()); // Port
        writeString(response, null); // Rack

        // Cluster ID
        writeString(response, "test-cluster");

        // Controller ID
        response.writeInt(1);

        // Topics array
        Set<String> topics = server.listTopics();
        response.writeInt(topics.size());

        for (String topicName : topics) {
            response.writeShort(0); // Error code
            writeString(response, topicName);
            response.writeByte(0); // Not internal

            // Partitions array
            InMemoryKafkaServer.KafkaTopic topic = server.getTopic(topicName);
            int partitionCount = topic != null ? topic.getPartitionCount() : 1;
            response.writeInt(partitionCount);

            for (int i = 0; i < partitionCount; i++) {
                response.writeShort(0); // Error code
                response.writeInt(i); // Partition ID
                response.writeInt(1); // Leader
                response.writeInt(0); // Leader epoch
                response.writeInt(1); // Replica array size
                response.writeInt(1); // Replica
                response.writeInt(1); // ISR array size
                response.writeInt(1); // ISR
            }
        }

        // Update size
        int size = response.readableBytes() - 4;
        response.setInt(0, size);

        return response;
    }

    private ByteBuf handleProduceRequest(int correlationId, ByteBuf request) {
        ByteBuf response = Unpooled.buffer();

        // Response header
        response.writeInt(0); // Will update size later
        response.writeInt(correlationId);

        // Responses array (simplified)
        response.writeInt(1); // One topic response
        writeString(response, "test-topic"); // Topic name
        response.writeInt(1); // One partition response
        response.writeInt(0); // Partition
        response.writeShort(0); // Error code
        response.writeLong(System.currentTimeMillis()); // Base offset
        response.writeLong(-1); // Log append time
        response.writeLong(-1); // Log start offset

        // Throttle time
        response.writeInt(0);

        // Update size
        int size = response.readableBytes() - 4;
        response.setInt(0, size);

        return response;
    }

    private ByteBuf handleFetchRequest(int correlationId, ByteBuf request) {
        ByteBuf response = Unpooled.buffer();

        // Response header
        response.writeInt(0); // Will update size later
        response.writeInt(correlationId);

        // Throttle time
        response.writeInt(0);

        // Error code
        response.writeShort(0);

        // Session ID
        response.writeInt(0);

        // Responses array (empty)
        response.writeInt(0);

        // Update size
        int size = response.readableBytes() - 4;
        response.setInt(0, size);

        return response;
    }

    private ByteBuf handleUnsupportedRequest(int correlationId) {
        return createErrorResponse(correlationId, (short) 35); // UNSUPPORTED_VERSION
    }

    private ByteBuf createErrorResponse(int correlationId, short errorCode) {
        ByteBuf response = Unpooled.buffer();
        response.writeInt(6); // Size
        response.writeInt(correlationId);
        response.writeShort(errorCode);
        return response;
    }

    private void writeString(ByteBuf buffer, String str) {
        if (str == null) {
            buffer.writeShort(-1);
        } else {
            byte[] bytes = str.getBytes(StandardCharsets.UTF_8);
            buffer.writeShort(bytes.length);
            buffer.writeBytes(bytes);
        }
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        logger.debug("Kafka client connected: {}", ctx.channel().remoteAddress());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        logger.debug("Kafka client disconnected: {}", ctx.channel().remoteAddress());
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Kafka protocol handler error", cause);
        ctx.close();
    }
}
