package com.example.testlib

import com.example.testlib.servers.*
import com.example.testlib.helpers.*
import spock.lang.Specification
import spock.lang.Shared

abstract class BaseIntegrationSpec extends Specification {
    
    @Shared InMemoryKafkaServer kafkaServer
    @Shared InMemoryRedisServer redisServer  
    @Shared InMemoryPostgresServer postgresServer
    @Shared InMemoryCassandraServer cassandraServer
    @Shared InMemoryCosmosServer cosmosServer
    @Shared InMemoryWireMockServer wireMockServer
    
    @Shared KafkaTestHelper kafkaHelper
    @Shared RedisTestHelper redisHelper
    @Shared PostgresTestHelper postgresHelper
    @Shared CassandraTestHelper cassandraHelper
    @Shared CosmosTestHelper cosmosHelper
    @Shared WireMockTestHelper wireMockHelper
    
    def setupSpec() {
        startAllServers()
        initializeHelpers()
    }
    
    def cleanupSpec() {
        stopAllServers()
    }
    
    def cleanup() {
        cleanAllData()
    }
    
    private void startAllServers() {
        kafkaServer = new InMemoryKafkaServer(9092)
        redisServer = new InMemoryRedisServer(6379)
        postgresServer = new InMemoryPostgresServer(5432)
        cassandraServer = new InMemoryCassandraServer(9042)
        cosmosServer = new InMemoryCosmosServer(8081)
        wireMockServer = new InMemoryWireMockServer(8080)
        
        kafkaServer.start()
        redisServer.start()
        postgresServer.start()
        cassandraServer.start()
        cosmosServer.start()
        wireMockServer.start()
        
        println "All servers started successfully"
        println "Kafka: localhost:9092"
        println "Redis: localhost:6379"
        println "Postgres: localhost:5432"
        println "Cassandra: localhost:9042"
        println "Cosmos: localhost:8081"
        println "WireMock: localhost:8080"
    }
    
    private void initializeHelpers() {
        kafkaHelper = new KafkaTestHelper(kafkaServer)
        redisHelper = new RedisTestHelper(redisServer)
        postgresHelper = new PostgresTestHelper(postgresServer)
        cassandraHelper = new CassandraTestHelper(cassandraServer)
        cosmosHelper = new CosmosTestHelper(cosmosServer)
        wireMockHelper = new WireMockTestHelper(wireMockServer)
    }
    
    private void cleanAllData() {
        kafkaHelper.cleanAll()
        redisHelper.cleanAll()
        postgresHelper.cleanAll()
        cassandraHelper.cleanAll()
        cosmosHelper.cleanAll()
        wireMockHelper.cleanAll()
    }
    
    private void stopAllServers() {
        [kafkaServer, redisServer, postgresServer, cassandraServer, cosmosServer, wireMockServer].each { server ->
            try {
                server?.stop()
            } catch (Exception e) {
                println "Error stopping server: ${e.message}"
            }
        }
    }
    
    // Helper methods for common operations
    def createKafkaTopic(String topicName, int partitions = 1) {
        kafkaHelper.createTopic(topicName, partitions)
    }
    
    def publishToKafka(String topic, String key, String value) {
        kafkaHelper.publish(topic, key, value)
    }
    
    def consumeFromKafka(String topic, String groupId) {
        return kafkaHelper.consume(topic, groupId)
    }
    
    def setRedisValue(String key, String value) {
        redisHelper.set(key, value)
    }
    
    def getRedisValue(String key) {
        return redisHelper.get(key)
    }
    
    def executeSql(String sql) {
        return postgresHelper.execute(sql)
    }
    
    def executeCql(String cql) {
        return cassandraHelper.execute(cql)
    }
    
    def createCassandraTable(String cql) {
        cassandraHelper.createTable(cql)
    }
    
    def insertCassandraData(String table, Map<String, Object> data) {
        cassandraHelper.insert(table, data)
    }
    
    def stubApiCall(String url, String method, String responseBody, int status = 200) {
        wireMockHelper.stubFor(url, method, responseBody, status)
    }
}
