package com.example.testlib.servers;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.redis.*;
import io.netty.buffer.Unpooled;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class RedisCommandHandler extends SimpleChannelInboundHandler<RedisMessage> {
    
    private static final Logger logger = LoggerFactory.getLogger(RedisCommandHandler.class);
    private final InMemoryRedisServer server;
    
    public RedisCommandHandler(InMemoryRedisServer server) {
        this.server = server;
    }
    
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RedisMessage msg) {
        if (msg instanceof ArrayRedisMessage) {
            ArrayRedisMessage array = (ArrayRedisMessage) msg;
            List<RedisMessage> children = array.children();
            
            if (children.isEmpty()) {
                ctx.writeAndFlush(new ErrorRedisMessage("ERR empty command"));
                return;
            }
            
            String command = ((FullBulkStringRedisMessage) children.get(0)).content().toString(StandardCharsets.UTF_8);
            handleCommand(ctx, command.toUpperCase(), children);
        }
    }
    
    private void handleCommand(ChannelHandlerContext ctx, String command, List<RedisMessage> args) {
        switch (command) {
            case "SET":
                if (args.size() >= 3) {
                    String key = ((FullBulkStringRedisMessage) args.get(1)).content().toString(StandardCharsets.UTF_8);
                    String value = ((FullBulkStringRedisMessage) args.get(2)).content().toString(StandardCharsets.UTF_8);
                    server.set(key, value);
                    ctx.writeAndFlush(new SimpleStringRedisMessage("OK"));
                } else {
                    ctx.writeAndFlush(new ErrorRedisMessage("ERR wrong number of arguments for 'set' command"));
                }
                break;
                
            case "GET":
                if (args.size() >= 2) {
                    String key = ((FullBulkStringRedisMessage) args.get(1)).content().toString(StandardCharsets.UTF_8);
                    String value = server.get(key);
                    if (value != null) {
                        ctx.writeAndFlush(new FullBulkStringRedisMessage(Unpooled.copiedBuffer(value, StandardCharsets.UTF_8)));
                    } else {
                        ctx.writeAndFlush(FullBulkStringRedisMessage.NULL_INSTANCE);
                    }
                } else {
                    ctx.writeAndFlush(new ErrorRedisMessage("ERR wrong number of arguments for 'get' command"));
                }
                break;
                
            case "DEL":
                if (args.size() >= 2) {
                    String key = ((FullBulkStringRedisMessage) args.get(1)).content().toString(StandardCharsets.UTF_8);
                    boolean deleted = server.del(key);
                    ctx.writeAndFlush(new IntegerRedisMessage(deleted ? 1 : 0));
                } else {
                    ctx.writeAndFlush(new ErrorRedisMessage("ERR wrong number of arguments for 'del' command"));
                }
                break;
                
            case "EXISTS":
                if (args.size() >= 2) {
                    String key = ((FullBulkStringRedisMessage) args.get(1)).content().toString(StandardCharsets.UTF_8);
                    boolean exists = server.exists(key);
                    ctx.writeAndFlush(new IntegerRedisMessage(exists ? 1 : 0));
                } else {
                    ctx.writeAndFlush(new ErrorRedisMessage("ERR wrong number of arguments for 'exists' command"));
                }
                break;
                
            case "FLUSHALL":
                server.flushAll();
                ctx.writeAndFlush(new SimpleStringRedisMessage("OK"));
                break;
                
            case "PING":
                ctx.writeAndFlush(new SimpleStringRedisMessage("PONG"));
                break;
                
            default:
                ctx.writeAndFlush(new ErrorRedisMessage("ERR unknown command '" + command + "'"));
        }
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Redis command handler error", cause);
        ctx.close();
    }
}
