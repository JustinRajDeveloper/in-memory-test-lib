package com.example.testlib.servers;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.redis.RedisDecoder;
import io.netty.handler.codec.redis.RedisEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryRedisServer {
    
    private static final Logger logger = LoggerFactory.getLogger(InMemoryRedisServer.class);
    
    private final int port;
    private Channel serverChannel;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    
    // In-memory storage
    private final ConcurrentMap<String, String> storage = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Long> expiration = new ConcurrentHashMap<>();
    
    public InMemoryRedisServer(int port) {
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
                        p.addLast(new RedisDecoder());
                        p.addLast(new RedisEncoder());
                        p.addLast(new RedisCommandHandler(InMemoryRedisServer.this));
                    }
                });
            
            serverChannel = b.bind(port).sync().channel();
            logger.info("In-Memory Redis server started on port {}", port);
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to start Redis server", e);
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
        logger.info("In-Memory Redis server stopped");
    }
    
    public void set(String key, String value) {
        storage.put(key, value);
        expiration.remove(key);
    }
    
    public void set(String key, String value, long ttlSeconds) {
        storage.put(key, value);
        expiration.put(key, System.currentTimeMillis() + (ttlSeconds * 1000));
    }
    
    public String get(String key) {
        Long exp = expiration.get(key);
        if (exp != null && exp < System.currentTimeMillis()) {
            storage.remove(key);
            expiration.remove(key);
            return null;
        }
        return storage.get(key);
    }
    
    public boolean del(String key) {
        expiration.remove(key);
        return storage.remove(key) != null;
    }
    
    public boolean exists(String key) {
        return get(key) != null;
    }
    
    public void flushAll() {
        storage.clear();
        expiration.clear();
    }
    
    public ConcurrentMap<String, String> getStorage() {
        return storage;
    }
}
