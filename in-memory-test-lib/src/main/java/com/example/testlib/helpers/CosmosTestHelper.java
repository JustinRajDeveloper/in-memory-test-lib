package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryCosmosServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class CosmosTestHelper {
    
    private static final Logger logger = LoggerFactory.getLogger(CosmosTestHelper.class);
    private final InMemoryCosmosServer server;
    
    public CosmosTestHelper(InMemoryCosmosServer server) {
        this.server = server;
    }
    
    public void createDatabase(String databaseId) {
        server.createDatabase(databaseId);
        logger.info("Created Cosmos database: {}", databaseId);
    }
    
    public void createContainer(String databaseId, String containerId) {
        server.createContainer(databaseId, containerId);
        logger.info("Created Cosmos container: {}.{}", databaseId, containerId);
    }
    
    public void insertDocument(String databaseId, String containerId, Map<String, Object> document) {
        server.insertDocument(databaseId, containerId, document);
        logger.debug("Inserted document into {}.{}: {}", databaseId, containerId, document);
    }
    
    public List<Map<String, Object>> queryDocuments(String databaseId, String containerId) {
        return server.queryDocuments(databaseId, containerId);
    }
    
    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all Cosmos data");
    }
}
