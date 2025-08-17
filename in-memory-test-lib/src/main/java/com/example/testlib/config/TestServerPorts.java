package com.example.testlib.config;

/**
 * Default port configurations for all test servers
 */
public class TestServerPorts {
    public static final int KAFKA_PORT = 9092;
    public static final int REDIS_PORT = 6379;
    public static final int POSTGRES_PORT = 5432;
    public static final int CASSANDRA_PORT = 9042;
    public static final int COSMOS_PORT = 8081;
    public static final int WIREMOCK_PORT = 8080;
    
    public static String getKafkaConnectionString() {
        return "localhost:" + KAFKA_PORT;
    }
    
    public static String getRedisConnectionString() {
        return "localhost:" + REDIS_PORT;
    }
    
    public static String getPostgresConnectionString() {
        return "jdbc:h2:tcp://localhost:" + POSTGRES_PORT + "/mem:testdb;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE";
    }
    
    public static String getCassandraConnectionString() {
        return "localhost:" + CASSANDRA_PORT;
    }
    
    public static String getCosmosConnectionString() {
        return "https://localhost:" + COSMOS_PORT;
    }
    
    public static String getWireMockBaseUrl() {
        return "http://localhost:" + WIREMOCK_PORT;
    }
}
