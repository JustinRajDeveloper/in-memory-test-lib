package com.example.testlib.servers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

public class InMemoryCosmosServer {
    
    private static final Logger logger = LoggerFactory.getLogger(InMemoryCosmosServer.class);
    
    private final int port;
    private WireMockServer wireMockServer;
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    // In-memory storage
    private final Map<String, Map<String, List<Map<String, Object>>>> databases = new ConcurrentHashMap<>();
    
    public InMemoryCosmosServer(int port) {
        this.port = port;
    }
    
    public void start() {
        wireMockServer = new WireMockServer(WireMockConfiguration.options().port(port));
        wireMockServer.start();
        
        setupCosmosEndpoints();
        
        logger.info("In-Memory Cosmos DB server started on port {}", port);
    }
    
    public void stop() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
        logger.info("In-Memory Cosmos DB server stopped");
    }
    
    private void setupCosmosEndpoints() {
        // Database operations
        wireMockServer.stubFor(get(urlPathMatching("/dbs"))
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(generateDatabasesResponse())));
        
        wireMockServer.stubFor(post(urlPathMatching("/dbs"))
            .willReturn(aResponse()
                .withStatus(201)
                .withHeader("Content-Type", "application/json")));
        
        // Collection operations
        wireMockServer.stubFor(get(urlPathMatching("/dbs/.*/colls"))
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(generateCollectionsResponse())));
        
        wireMockServer.stubFor(post(urlPathMatching("/dbs/.*/colls"))
            .willReturn(aResponse()
                .withStatus(201)
                .withHeader("Content-Type", "application/json")));
        
        // Document operations
        wireMockServer.stubFor(get(urlPathMatching("/dbs/.*/colls/.*/docs"))
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(generateDocumentsResponse())));
        
        wireMockServer.stubFor(post(urlPathMatching("/dbs/.*/colls/.*/docs"))
            .willReturn(aResponse()
                .withStatus(201)
                .withHeader("Content-Type", "application/json")));
    }
    
    public void createDatabase(String databaseId) {
        databases.putIfAbsent(databaseId, new ConcurrentHashMap<>());
        logger.info("Created database: {}", databaseId);
    }
    
    public void createContainer(String databaseId, String containerId) {
        databases.computeIfAbsent(databaseId, k -> new ConcurrentHashMap<>())
                 .putIfAbsent(containerId, new ArrayList<>());
        logger.info("Created container: {}.{}", databaseId, containerId);
    }
    
    public void insertDocument(String databaseId, String containerId, Map<String, Object> document) {
        document.put("id", UUID.randomUUID().toString());
        databases.computeIfAbsent(databaseId, k -> new ConcurrentHashMap<>())
                 .computeIfAbsent(containerId, k -> new ArrayList<>())
                 .add(new HashMap<>(document));
    }
    
    public List<Map<String, Object>> queryDocuments(String databaseId, String containerId) {
        return new ArrayList<>(databases.getOrDefault(databaseId, new HashMap<>())
                                       .getOrDefault(containerId, new ArrayList<>()));
    }
    
    public void reset() {
        databases.clear();
    }
    
    private String generateDatabasesResponse() {
        Map<String, Object> response = new HashMap<>();
        response.put("_rid", "");
        response.put("Databases", new ArrayList<>(databases.keySet()));
        response.put("_count", databases.size());
        
        try {
            return objectMapper.writeValueAsString(response);
        } catch (Exception e) {
            return "{}";
        }
    }
    
    private String generateCollectionsResponse() {
        return "{\"DocumentCollections\": [], \"_count\": 0}";
    }
    
    private String generateDocumentsResponse() {
        return "{\"Documents\": [], \"_count\": 0}";
    }
    
    public Map<String, Map<String, List<Map<String, Object>>>> getDatabases() {
        return databases;
    }
}
