package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryRedisServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RedisTestHelper {
    
    private static final Logger logger = LoggerFactory.getLogger(RedisTestHelper.class);
    private final InMemoryRedisServer server;
    
    public RedisTestHelper(InMemoryRedisServer server) {
        this.server = server;
    }
    
    public void set(String key, String value) {
        server.set(key, value);
        logger.debug("Set Redis key: {} = {}", key, value);
    }
    
    public void set(String key, String value, long ttlSeconds) {
        server.set(key, value, ttlSeconds);
        logger.debug("Set Redis key with TTL: {} = {} (TTL: {}s)", key, value, ttlSeconds);
    }
    
    public String get(String key) {
        String value = server.get(key);
        logger.debug("Get Redis key: {} = {}", key, value);
        return value;
    }
    
    public boolean delete(String key) {
        boolean deleted = server.del(key);
        logger.debug("Delete Redis key: {} = {}", key, deleted);
        return deleted;
    }
    
    public boolean exists(String key) {
        return server.exists(key);
    }
    
    public void cleanAll() {
        server.flushAll();
        logger.info("Cleaned all Redis data");
    }
}
