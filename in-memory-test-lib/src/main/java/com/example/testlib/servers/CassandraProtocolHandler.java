package com.example.testlib.servers;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CassandraProtocolHandler extends SimpleChannelInboundHandler<ByteBuf> {
    
    private static final Logger logger = LoggerFactory.getLogger(CassandraProtocolHandler.class);
    private final InMemoryCassandraServer server;
    
    public CassandraProtocolHandler(InMemoryCassandraServer server) {
        this.server = server;
    }
    
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
        logger.debug("Received Cassandra protocol message");
        
        ByteBuf response = ctx.alloc().buffer(8);
        response.writeInt(0x84); // Response flag
        response.writeInt(0);    // Success
        ctx.writeAndFlush(response);
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Cassandra protocol handler error", cause);
        ctx.close();
    }
}
