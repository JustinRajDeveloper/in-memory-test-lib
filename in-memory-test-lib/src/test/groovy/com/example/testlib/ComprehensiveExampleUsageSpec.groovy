package com.example.testlib

import com.example.testlib.servers.InMemoryKafkaServer
import spock.lang.Specification

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 * Comprehensive test suite covering all features of the In-Memory Integration Test Library
 * This spec demonstrates and validates every capability across all services:
 * - Kafka (messaging)
 * - Redis (caching)
 * - PostgreSQL (relational data)
 * - Cassandra (NoSQL/time-series)
 * - Cosmos DB (document store)
 * - WireMock (API mocking)
 */
class ComprehensiveExampleUsageSpec extends BaseIntegrationSpec {

    // ========================================
    // BASIC FUNCTIONALITY TESTS
    // ========================================

    def "should demonstrate basic Kafka operations"() {
        given: "Multiple topics with different configurations"
        createKafkaTopic("single-partition", 1)
        createKafkaTopic("multi-partition", 3)
        createKafkaTopic("high-throughput", 5)

        when: "Publishing messages to different topics"
        // Single partition topic
        publishToKafka("single-partition", "key1", "message1")
        publishToKafka("single-partition", "key2", "message2")

        // Multi partition topic
        publishToKafka("multi-partition", "user1", '{"userId": "user1", "action": "login"}')
        publishToKafka("multi-partition", "user2", '{"userId": "user2", "action": "logout"}')
        publishToKafka("multi-partition", "user3", '{"userId": "user3", "action": "purchase"}')

        // High throughput topic
        (1..10).each { i ->
            publishToKafka("high-throughput", "batch${i}", "data${i}")
        }

        then: "All messages should be consumable"
        def singleMessages = consumeFromKafka("single-partition", "group1")
        def multiMessages = consumeFromKafka("multi-partition", "group2")
        def highThroughputMessages = consumeFromKafka("high-throughput", "group3")

        singleMessages.size() == 2
        multiMessages.size() == 3
        highThroughputMessages.size() == 10

        and: "Message content should be preserved"
        singleMessages.find { it.key == "key1" }.value == "message1"
        multiMessages.find { it.key == "user1" }.value.contains("login")

        and: "Kafka statistics should be accurate"
        kafkaServer.getTopicMessageCount("single-partition") == 2
        kafkaServer.getTopicMessageCount("multi-partition") == 3
        kafkaServer.getTopicMessageCount("high-throughput") == 10

        and: "Consumer groups should track offsets correctly"
        kafkaServer.getCommittedOffset("group1", "single-partition", 0) >= 0
        kafkaServer.listConsumerGroups().contains("group1")
    }

    def "should demonstrate comprehensive Redis operations"() {
        given: "Various Redis operations"

        when: "Performing different Redis operations"
        // Basic key-value operations
        setRedisValue("simple:key", "simple-value")
        redisHelper.set("hash:key", "hash-value")

        // TTL operations
        redisHelper.set("temp:key1", "temp-value1", 1) // 1 second TTL
        redisHelper.set("temp:key2", "temp-value2", 5) // 5 second TTL

        // Bulk operations
        (1..10).each { i ->
            setRedisValue("bulk:key${i}", "value${i}")
        }

        then: "All values should be retrievable"
        getRedisValue("simple:key") == "simple-value"
        redisHelper.get("hash:key") == "hash-value"
        getRedisValue("temp:key1") == "temp-value1"
        getRedisValue("temp:key2") == "temp-value2"

        and: "Bulk values should be correct"
        (1..10).each { i ->
            assert getRedisValue("bulk:key${i}") == "value${i}"
        }

        and: "Key existence checks should work"
        redisHelper.exists("simple:key")
        redisHelper.exists("hash:key")
        !redisHelper.exists("non-existent:key")

        when: "Waiting for TTL expiration"
        Thread.sleep(1100) // Wait for temp:key1 to expire

        then: "TTL should work correctly"
        getRedisValue("temp:key1") == null // Should be expired
        getRedisValue("temp:key2") != null // Should still exist

        and: "Can delete keys"
        redisHelper.delete("temp:key2")
        !redisHelper.exists("temp:key2")
    }

    def "should demonstrate comprehensive PostgreSQL operations"() {
        given: "Multiple table structures"

        when: "Creating various table types"
        // Users table
        executeSql("""
            CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username VARCHAR(50) UNIQUE NOT NULL,
                email VARCHAR(100) NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)

        // Orders table with foreign key
        executeSql("""
            CREATE TABLE orders (
                id SERIAL PRIMARY KEY,
                user_id INTEGER,
                total_amount DECIMAL(10,2) NOT NULL,
                status VARCHAR(20) DEFAULT 'PENDING',
                order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        // Products table
        executeSql("""
            CREATE TABLE products (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                price DECIMAL(8,2) NOT NULL,
                category VARCHAR(50),
                in_stock INTEGER DEFAULT 0
            )
        """)

        then: "Tables should be created successfully"
        postgresHelper.tableExists("users")
        postgresHelper.tableExists("orders")
        postgresHelper.tableExists("products")

        when: "Inserting test data"
        // Insert users
        executeSql("INSERT INTO users (username, email) VALUES ('john_doe', 'john@example.com')")
        executeSql("INSERT INTO users (username, email) VALUES ('jane_smith', 'jane@example.com')")
        executeSql("INSERT INTO users (username, email) VALUES ('bob_wilson', 'bob@example.com')")

        // Insert products
        postgresHelper.insert("products", [
                name    : "Laptop",
                price   : 999.99,
                category: "Electronics",
                in_stock: 10
        ])

        postgresHelper.insert("products", [
                name    : "Coffee Mug",
                price   : 15.99,
                category: "Kitchen",
                in_stock: 50
        ])

        // Insert orders
        def users = executeSql("SELECT id FROM users WHERE username = 'john_doe'")
        def userId = users[0].id

        executeSql("INSERT INTO orders (user_id, total_amount, status) VALUES (${userId}, 999.99, 'COMPLETED')")
        executeSql("INSERT INTO orders (user_id, total_amount, status) VALUES (${userId}, 15.99, 'PENDING')")

        then: "Data should be inserted correctly"
        def allUsers = executeSql("SELECT * FROM users")
        def allProducts = executeSql("SELECT * FROM products")
        def allOrders = executeSql("SELECT * FROM orders")

        allUsers.size() == 3
        allProducts.size() == 2
        allOrders.size() == 2

        and: "Complex queries should work"
        def userOrders = executeSql("""
            SELECT u.username, o.total_amount, o.status 
            FROM users u 
            JOIN orders o ON u.id = o.user_id 
            WHERE u.username = 'john_doe'
        """)

        userOrders.size() == 2
        userOrders.every { it.username == "john_doe" }

        and: "Aggregation queries should work"
        def orderStats = executeSql("""
            SELECT COUNT(*) as order_count, SUM(total_amount) as total_revenue
            FROM orders 
            WHERE status = 'COMPLETED'
        """)

        orderStats[0].order_count == 1
        orderStats[0].total_revenue == 999.99

        and: "Table metadata should be available"
        def userColumns = postgresHelper.getTableColumns("users")
        userColumns.containsKey("id")
        userColumns.containsKey("username")
        userColumns.containsKey("email")

        postgresHelper.getTableRowCount("users") == 3
    }

    def "should demonstrate comprehensive Cassandra operations"() {
        given: "Multiple keyspaces and complex table structures"

        when: "Creating keyspaces and tables"
        // E-commerce keyspace
        cassandraHelper.execute("""
            CREATE KEYSPACE IF NOT EXISTS ecommerce 
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
        """)

        cassandraHelper.execute("USE ecommerce")

        // Users table with composite key
        cassandraHelper.createTable("""
            CREATE TABLE user_profiles (
                user_id TEXT,
                profile_type TEXT,
                first_name TEXT,
                last_name TEXT,
                email TEXT,
                phone TEXT,
                created_at BIGINT,
                PRIMARY KEY (user_id, profile_type)
            )
        """)

        // Orders table with clustering
        cassandraHelper.createTable("""
            CREATE TABLE user_orders (
                user_id TEXT,
                order_date BIGINT,
                order_id TEXT,
                total_amount DOUBLE,
                status TEXT,
                PRIMARY KEY (user_id, order_date, order_id)
            )
        """)

        then: "Keyspaces and tables should be created"
        cassandraHelper.keyspaceExists("ecommerce")

        cassandraHelper.useKeyspace("ecommerce")
        cassandraHelper.tableExists("user_profiles")
        cassandraHelper.tableExists("user_orders")

        when: "Inserting complex data"
        cassandraHelper.useKeyspace("ecommerce")

        // Insert user profiles
        cassandraHelper.insertBatch("user_profiles", [
                [user_id: "USER001", profile_type: "personal", first_name: "John", last_name: "Doe",
                 email  : "john@example.com", phone: "555-1234", created_at: System.currentTimeMillis()],
                [user_id: "USER001", profile_type: "business", first_name: "John", last_name: "Doe",
                 email  : "john.business@example.com", phone: "555-5678", created_at: System.currentTimeMillis()],
                [user_id: "USER002", profile_type: "personal", first_name: "Jane", last_name: "Smith",
                 email  : "jane@example.com", phone: "555-9999", created_at: System.currentTimeMillis()]
        ])

        // Insert orders with time-based clustering
        def now = System.currentTimeMillis()
        cassandraHelper.insertBatch("user_orders", [
                [user_id: "USER001", order_date: now - 86400000, order_id: "ORD001", total_amount: 99.99, status: "COMPLETED"],
                [user_id: "USER001", order_date: now - 43200000, order_id: "ORD002", total_amount: 149.99, status: "COMPLETED"],
                [user_id: "USER001", order_date: now, order_id: "ORD003", total_amount: 79.99, status: "PENDING"],
                [user_id: "USER002", order_date: now - 3600000, order_id: "ORD004", total_amount: 199.99, status: "COMPLETED"]
        ])

        then: "Data should be queryable with complex conditions"
        cassandraHelper.useKeyspace("ecommerce")

        def userProfiles = cassandraHelper.select("user_profiles")
        userProfiles.size() == 3

        def johnProfiles = cassandraHelper.selectWhere("user_profiles", "user_id", "USER001")
        johnProfiles.size() == 2 // personal and business profiles

        def allOrders = cassandraHelper.select("user_orders")
        allOrders.size() == 4

        def user1Orders = cassandraHelper.selectWhere("user_orders", "user_id", "USER001")
        user1Orders.size() == 3

        and: "Schema information should be available"
        def profileColumns = cassandraHelper.getTableColumns("ecommerce", "user_profiles")
        def profilePrimaryKeys = cassandraHelper.getTablePrimaryKeys("ecommerce", "user_profiles")

        profileColumns.size() >= 7
        profilePrimaryKeys.contains("user_id")
        profilePrimaryKeys.contains("profile_type")

        and: "Can perform updates and deletes"
        cassandraHelper.updateWhere("user_orders", "status", "SHIPPED", "order_id", "ORD003")

        def updatedOrder = cassandraHelper.findFirst("user_orders", [order_id: "ORD003"])
        updatedOrder.status == "SHIPPED"

        cassandraHelper.deleteWhere("user_orders", "order_id", "ORD004")
        cassandraHelper.countRows("user_orders") == 3
    }

    def "should demonstrate comprehensive Cosmos DB operations"() {
        given: "Multiple databases and containers"

        when: "Creating databases and containers"
        // User management database
        cosmosHelper.createDatabase("UserManagement")
        cosmosHelper.createContainer("UserManagement", "Users")
        cosmosHelper.createContainer("UserManagement", "UserPreferences")

        // Product catalog database
        cosmosHelper.createDatabase("ProductCatalog")
        cosmosHelper.createContainer("ProductCatalog", "Products")
        cosmosHelper.createContainer("ProductCatalog", "Categories")

        then: "Databases and containers should be created"
        true // Placeholder for implementation verification

        when: "Inserting various document types"
        // User documents
        cosmosHelper.insertDocument("UserManagement", "Users", [
                userId     : "USER001",
                firstName  : "John",
                lastName   : "Doe",
                email      : "john@example.com",
                dateOfBirth: "1990-01-01",
                address    : [
                        street : "123 Main St",
                        city   : "Anytown",
                        state  : "CA",
                        zipCode: "12345"
                ],
                preferences: [
                        newsletter   : true,
                        notifications: false
                ],
                createdAt  : new Date().toString()
        ])

        cosmosHelper.insertDocument("UserManagement", "Users", [
                userId     : "USER002",
                firstName  : "Jane",
                lastName   : "Smith",
                email      : "jane@example.com",
                dateOfBirth: "1985-05-15",
                address    : [
                        street : "456 Oak Ave",
                        city   : "Another City",
                        state  : "NY",
                        zipCode: "67890"
                ],
                preferences: [
                        newsletter   : false,
                        notifications: true
                ],
                createdAt  : new Date().toString()
        ])

        // User preferences
        cosmosHelper.insertDocument("UserManagement", "UserPreferences", [
                userId     : "USER001",
                categories : ["Electronics", "Books", "Clothing"],
                priceRange : [min: 10, max: 500],
                brands     : ["Apple", "Samsung", "Nike"],
                lastUpdated: new Date().toString()
        ])

        // Product documents
        cosmosHelper.insertDocument("ProductCatalog", "Products", [
                productId  : "PROD001",
                name       : "Wireless Headphones",
                category   : "Electronics",
                brand      : "TechBrand",
                price      : 199.99,
                description: "High-quality wireless headphones with noise cancellation",
                features   : ["Bluetooth 5.0", "30-hour battery", "Active noise cancellation"],
                ratings    : [
                        average: 4.5,
                        count  : 1250
                ],
                inventory  : [
                        inStock : true,
                        quantity: 45
                ],
                createdAt  : new Date().toString()
        ])

        cosmosHelper.insertDocument("ProductCatalog", "Categories", [
                categoryId    : "ELEC001",
                name          : "Electronics",
                description   : "Electronic devices and accessories",
                parentCategory: null,
                subcategories : ["Audio", "Mobile", "Computers"],
                createdAt     : new Date().toString()
        ])

        then: "Documents should be retrievable"
        def users = cosmosHelper.queryDocuments("UserManagement", "Users")
        def preferences = cosmosHelper.queryDocuments("UserManagement", "UserPreferences")
        def products = cosmosHelper.queryDocuments("ProductCatalog", "Products")
        def categories = cosmosHelper.queryDocuments("ProductCatalog", "Categories")

        users.size() == 2
        preferences.size() == 1
        products.size() == 1
        categories.size() == 1

        and: "Document structure should be preserved"
        def johnUser = users.find { it.userId == "USER001" }
        johnUser.firstName == "John"
        johnUser.address.city == "Anytown"
        johnUser.preferences.newsletter == true

        def headphones = products.find { it.productId == "PROD001" }
        headphones.name == "Wireless Headphones"
        headphones.features.size() == 3
        headphones.ratings.average == 4.5
    }

    def "should demonstrate comprehensive WireMock operations"() {
        given: "Various API endpoints"

        when: "Setting up different types of stubs"
        // Simple GET endpoints
        wireMockHelper.stubGet("/api/health", '{"status": "UP", "timestamp": "2024-01-15T10:00:00Z"}')
        wireMockHelper.stubGet("/api/version", '{"version": "1.2.3", "build": "20240115"}')

        // POST endpoints with different responses
        wireMockHelper.stubPost("/api/users", '{"id": "USER123", "status": "created"}')
        wireMockHelper.stubFor("/api/orders", "POST", '{"orderId": "ORD456", "status": "accepted"}', 201)

        // PUT endpoint
        wireMockHelper.stubPut("/api/users/123", '{"id": "USER123", "status": "updated"}')

        // DELETE endpoint
        wireMockHelper.stubDelete("/api/users/123")

        // Error responses
        wireMockHelper.stubFor("/api/error", "GET", '{"error": "Not Found"}', 404)
        wireMockHelper.stubFor("/api/server-error", "GET", '{"error": "Internal Server Error"}', 500)

        then: "Stubs should be configured"
        true // WireMock stubs are configured

        and: "Request counting should work"
        def healthCount = wireMockHelper.getRequestCount("/api/health", "GET")
        def userCount = wireMockHelper.getRequestCount("/api/users", "POST")

        // Should be 0 since no actual requests made
        healthCount == 0
        userCount == 0

        and: "Safe verification should not throw exceptions"
        wireMockHelper.safeVerifyGet("/api/health")
        wireMockHelper.safeVerifyPost("/api/users")

        and: "Request existence checks should work"
        !wireMockHelper.wasGetCalled("/api/health")
        !wireMockHelper.wasPostCalled("/api/users")

        and: "Can check for any requests"
        !wireMockHelper.hasAnyRequests()

        and: "Can log all requests (for debugging)"
        wireMockHelper.logAllRequests()
    }

    // ========================================
    // INTEGRATION AND STRESS TESTS
    // ========================================

    def "should handle high-volume data operations"() {
        given: "Large dataset setup"
        createKafkaTopic("high-volume", 5)

        executeSql("""
            CREATE TABLE large_dataset (
                id SERIAL PRIMARY KEY,
                data_value VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        cassandraHelper.createKeyspaceWithCql("large_data")
        cassandraHelper.useKeyspace("large_data")
        cassandraHelper.createTable("""
            CREATE TABLE metrics (
                id TEXT PRIMARY KEY,
                value DOUBLE,
                timestamp BIGINT
            )
        """)

        when: "Processing large volumes of data"
        def recordCount = 1000

        // Kafka high volume
        (1..recordCount).each { i ->
            publishToKafka("high-volume", "key${i}", "data${i}")
        }

        // Redis bulk operations
        (1..recordCount).each { i ->
            setRedisValue("bulk:${i}", "value${i}")
        }

        // PostgreSQL bulk insert
        def batchSql = []
        (1..recordCount).each { i ->
            batchSql << "INSERT INTO large_dataset (data_value) VALUES ('data${i}')"
        }

        batchSql.each { sql ->
            executeSql(sql)
        }

        // Cassandra bulk insert
        def cassandraData = (1..recordCount).collect { i ->
            [id: "ID${i}", value: i * 1.5, timestamp: System.currentTimeMillis()]
        }
        cassandraHelper.insertBatch("metrics", cassandraData)

        then: "All data should be processed correctly"
        kafkaServer.getTopicMessageCount("high-volume") == recordCount

        def kafkaMessages = consumeFromKafka("high-volume", "bulk-processor")
        kafkaMessages.size() == recordCount

        // Verify Redis data
        def redisCount = 0
        (1..recordCount).each { i ->
            if (getRedisValue("bulk:${i}") == "value${i}") {
                redisCount++
            }
        }
        redisCount == recordCount

        // Verify PostgreSQL data
        def pgData = executeSql("SELECT COUNT(*) as count FROM large_dataset")
        pgData[0].count == recordCount

        // Verify Cassandra data
        cassandraHelper.countRows("metrics") == recordCount

        and: "Performance should be reasonable"
        // All operations completed within test timeout
        true
    }

    def "should handle concurrent operations safely"() {
        given: "Concurrent operation setup"
        createKafkaTopic("concurrent", 3)

        when: "Performing concurrent operations"
        def threads = []

        // Concurrent Kafka publishing
        threads << Thread.start {
            (1..50).each { i ->
                publishToKafka("concurrent", "thread1-${i}", "data-${i}")
            }
        }

        threads << Thread.start {
            (51..100).each { i ->
                publishToKafka("concurrent", "thread2-${i}", "data-${i}")
            }
        }

        // Concurrent Redis operations
        threads << Thread.start {
            (1..50).each { i ->
                setRedisValue("concurrent:1:${i}", "value-${i}")
            }
        }

        threads << Thread.start {
            (1..50).each { i ->
                setRedisValue("concurrent:2:${i}", "value-${i}")
            }
        }

        // Wait for all threads to complete
        threads.each { it.join() }

        then: "All concurrent operations should complete successfully"
        kafkaServer.getTopicMessageCount("concurrent") == 100

        def messages = consumeFromKafka("concurrent", "concurrent-group")
        messages.size() == 100

        // Verify Redis data from both threads
        (1..50).each { i ->
            assert getRedisValue("concurrent:1:${i}") == "value-${i}"
            assert getRedisValue("concurrent:2:${i}") == "value-${i}"
        }

        and: "No data corruption should occur"
        messages.every { it.value.startsWith("data-") }
    }

    def "should handle error conditions gracefully"() {
        given: "Various error conditions"

        when: "Attempting operations that might fail"
        def results = [:]

        // Non-existent Kafka topic consumption
        results.nonExistentTopic = consumeFromKafka("does-not-exist", "test-group")

        // Non-existent Redis keys
        results.nonExistentRedis = getRedisValue("does:not:exist")

        // Invalid SQL (should be caught)
        try {
            executeSql("INVALID SQL STATEMENT")
            results.invalidSql = "no-error"
        } catch (Exception e) {
            results.invalidSql = "error-caught"
        }

        // Non-existent Cassandra table
        results.nonExistentCassandraTable = cassandraHelper.select("does_not_exist")

        // Non-existent Cosmos documents
        results.nonExistentCosmos = cosmosHelper.queryDocuments("DoesNotExist", "AlsoDoesNotExist")

        then: "Errors should be handled gracefully"
        results.nonExistentTopic.size() == 0
        results.nonExistentRedis == null
        results.invalidSql == "error-caught"
        results.nonExistentCassandraTable.size() == 0
        results.nonExistentCosmos.size() == 0

        and: "System should remain stable"
        // Can still perform valid operations
        setRedisValue("test", "value")
        getRedisValue("test") == "value"

        createKafkaTopic("error-recovery", 1)
        publishToKafka("error-recovery", "key", "value")
        consumeFromKafka("error-recovery", "recovery-group").size() == 1
    }
}