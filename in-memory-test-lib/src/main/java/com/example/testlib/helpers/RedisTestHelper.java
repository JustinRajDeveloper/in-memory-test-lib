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

    public boolean set(String key, String value) {
        try {
            server.set(key, value);
            logger.debug("Set Redis key: {} = {}", key, value);
            return true;
        } catch (Exception e) {
            logger.error("Error setting Redis key: {} = {}", key, value, e);
            return false;
        }
    }

    public boolean set(String key, String value, long ttlSeconds) {
        try {
            server.set(key, value, ttlSeconds);
            logger.debug("Set Redis key with TTL: {} = {} (TTL: {}s)", key, value, ttlSeconds);
            return true;
        } catch (Exception e) {
            logger.error("Error setting Redis key with TTL: {} = {} (TTL: {}s)", key, value, ttlSeconds, e);
            return false;
        }
    }

    public String get(String key) {
        try {
            String value = server.get(key);
            logger.debug("Get Redis key: {} = {}", key, value);
            return value;
        } catch (Exception e) {
            logger.error("Error getting Redis key: {}", key, e);
            return null;
        }
    }

    public boolean delete(String key) {
        try {
            boolean deleted = server.del(key);
            logger.debug("Delete Redis key: {} = {}", key, deleted);
            return deleted;
        } catch (Exception e) {
            logger.error("Error deleting Redis key: {}", key, e);
            return false;
        }
    }

    public boolean exists(String key) {
        try {
            return server.exists(key);
        } catch (Exception e) {
            logger.error("Error checking Redis key existence: {}", key, e);
            return false;
        }
    }

    public boolean cleanAll() {
        try {
            server.flushAll();
            logger.info("Cleaned all Redis data");
            return true;
        } catch (Exception e) {
            logger.error("Error cleaning Redis data", e);
            return false;
        }
    }

    // Additional utility methods for testing

    /**
     * Check if Redis server is responding
     */
    public boolean ping() {
        try {
            // Try a simple operation to check if server is alive
            server.set("__ping__", "test");
            String result = server.get("__ping__");
            server.del("__ping__");
            return "test".equals(result);
        } catch (Exception e) {
            logger.error("Redis ping failed", e);
            return false;
        }
    }

    /**
     * Get the number of keys in Redis
     */
    public int getKeyCount() {
        try {
            return server.getStorage().size();
        } catch (Exception e) {
            logger.error("Error getting Redis key count", e);
            return -1;
        }
    }

    /**
     * Set multiple key-value pairs
     */
    public boolean setMultiple(java.util.Map<String, String> keyValues) {
        try {
            for (java.util.Map.Entry<String, String> entry : keyValues.entrySet()) {
                if (!set(entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            logger.error("Error setting multiple Redis keys", e);
            return false;
        }
    }

    /**
     * Get multiple values by keys
     */
    public java.util.Map<String, String> getMultiple(String... keys) {
        java.util.Map<String, String> result = new java.util.HashMap<>();
        try {
            for (String key : keys) {
                result.put(key, get(key));
            }
            return result;
        } catch (Exception e) {
            logger.error("Error getting multiple Redis keys", e);
            return result;
        }
    }

    /**
     * Delete multiple keys
     */
    public int deleteMultiple(String... keys) {
        int deleted = 0;
        try {
            for (String key : keys) {
                if (delete(key)) {
                    deleted++;
                }
            }
            return deleted;
        } catch (Exception e) {
            logger.error("Error deleting multiple Redis keys", e);
            return deleted;
        }
    }

    /**
     * Check if Redis server is healthy
     */
    public boolean isHealthy() {
        try {
            return ping() && getKeyCount() >= 0;
        } catch (Exception e) {
            logger.error("Redis health check failed", e);
            return false;
        }
    }

    /**
     * Get all keys (for debugging)
     */
    public java.util.Set<String> getAllKeys() {
        try {
            return new java.util.HashSet<>(server.getStorage().keySet());
        } catch (Exception e) {
            logger.error("Error getting all Redis keys", e);
            return new java.util.HashSet<>();
        }
    }

    /**
     * Force cleanup with verification
     */
    public boolean forceCleanAll() {
        try {
            server.flushAll();

            // Verify cleanup
            int keyCount = getKeyCount();
            if (keyCount == 0) {
                logger.info("Successfully cleaned all Redis data");
                return true;
            } else {
                logger.warn("Redis cleanup incomplete: {} keys remaining", keyCount);
                return false;
            }
        } catch (Exception e) {
            logger.error("Error during force Redis cleanup", e);
            return false;
        }
    }

    /**
     * Reset Redis server state
     */
    public boolean reset() {
        try {
            return forceCleanAll();
        } catch (Exception e) {
            logger.error("Error resetting Redis server", e);
            return false;
        }
    }
}