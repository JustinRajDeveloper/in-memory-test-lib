package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryCassandraServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Helper class for Cassandra operations in tests
 * Supports full CQL operations including table creation from CQL statements
 */
public class CassandraTestHelper {

    private static final Logger logger = LoggerFactory.getLogger(CassandraTestHelper.class);
    private final InMemoryCassandraServer server;

    public CassandraTestHelper(InMemoryCassandraServer server) {
        this.server = server;
    }

    // Keyspace operations
    public void createKeyspace(String keyspace) {
        server.createKeyspace(keyspace);
        logger.info("Created keyspace: {}", keyspace);
    }

    public void useKeyspace(String keyspace) {
        server.useKeyspace(keyspace);
        logger.info("Using keyspace: {}", keyspace);
    }

    public String getCurrentKeyspace() {
        return server.getCurrentKeyspace();
    }

    public Set<String> getKeyspaceNames() {
        return server.getKeyspaceNames();
    }

    // Table operations
    public void createTable(String cql) {
        server.executeCql(cql);
        logger.info("Created table using CQL: {}", cql);
    }

    public void createTable(String keyspace, String table, String cql) {
        server.createTable(keyspace, table, cql);
        logger.info("Created table: {}.{}", keyspace, table);
    }

    public Set<String> getTableNames(String keyspace) {
        return server.getTableNames(keyspace);
    }

    public Map<String, String> getTableColumns(String keyspace, String table) {
        return server.getTableColumns(keyspace, table);
    }

    public Set<String> getTablePrimaryKeys(String keyspace, String table) {
        return server.getTablePrimaryKeys(keyspace, table);
    }

    // Data operations
    public void insert(String table, Map<String, Object> data) {
        server.insert(server.getCurrentKeyspace(), table, data);
        logger.debug("Inserted data into {}: {}", table, data);
    }

    public void insert(String keyspace, String table, Map<String, Object> data) {
        server.insert(keyspace, table, data);
        logger.debug("Inserted data into {}.{}: {}", keyspace, table, data);
    }

    public List<Map<String, Object>> select(String table) {
        return server.select(server.getCurrentKeyspace(), table, null);
    }

    public List<Map<String, Object>> select(String table, Map<String, Object> conditions) {
        return server.select(server.getCurrentKeyspace(), table, conditions);
    }

    public List<Map<String, Object>> select(String keyspace, String table) {
        return server.select(keyspace, table, null);
    }

    public List<Map<String, Object>> select(String keyspace, String table, Map<String, Object> conditions) {
        return server.select(keyspace, table, conditions);
    }

    public void update(String table, Map<String, Object> updates, Map<String, Object> conditions) {
        server.update(server.getCurrentKeyspace(), table, updates, conditions);
        logger.debug("Updated table {}: {} where {}", table, updates, conditions);
    }

    public void update(String keyspace, String table, Map<String, Object> updates, Map<String, Object> conditions) {
        server.update(keyspace, table, updates, conditions);
        logger.debug("Updated table {}.{}: {} where {}", keyspace, table, updates, conditions);
    }

    public int delete(String table, Map<String, Object> conditions) {
        int deleted = server.delete(server.getCurrentKeyspace(), table, conditions);
        logger.debug("Deleted {} rows from table {}", deleted, table);
        return deleted;
    }

    public int delete(String keyspace, String table, Map<String, Object> conditions) {
        int deleted = server.delete(keyspace, table, conditions);
        logger.debug("Deleted {} rows from table {}.{}", deleted, keyspace, table);
        return deleted;
    }

    // CQL execution
    public Object execute(String cql) {
        logger.debug("Executing CQL: {}", cql);
        return server.executeCql(cql);
    }

    public Object executeCql(String cql) {
        return execute(cql);
    }

    // Convenience methods for common CQL operations
    public void createKeyspaceWithCql(String keyspace) {
        execute(String.format(
                "CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
                keyspace
        ));
    }

    public void createKeyspaceWithCql(String keyspace, String replicationStrategy) {
        execute(String.format(
                "CREATE KEYSPACE IF NOT EXISTS %s WITH replication = %s",
                keyspace, replicationStrategy
        ));
    }

    public void dropTable(String table) {
        execute(String.format("DROP TABLE IF EXISTS %s", table));
    }

    public void dropTable(String keyspace, String table) {
        execute(String.format("DROP TABLE IF EXISTS %s.%s", keyspace, table));
    }

    public void dropKeyspace(String keyspace) {
        execute(String.format("DROP KEYSPACE IF EXISTS %s", keyspace));
    }

    public void truncateTable(String table) {
        delete(table, null); // Delete all rows
    }

    public void truncateTable(String keyspace, String table) {
        delete(keyspace, table, null); // Delete all rows
    }

    // Batch operations
    public void insertBatch(String table, List<Map<String, Object>> dataList) {
        for (Map<String, Object> data : dataList) {
            insert(table, data);
        }
        logger.info("Inserted {} rows into table {}", dataList.size(), table);
    }

    public void insertBatch(String keyspace, String table, List<Map<String, Object>> dataList) {
        for (Map<String, Object> data : dataList) {
            insert(keyspace, table, data);
        }
        logger.info("Inserted {} rows into table {}.{}", dataList.size(), keyspace, table);
    }

    // Query builders for convenience
    public List<Map<String, Object>> selectWhere(String table, String column, Object value) {
        Map<String, Object> conditions = Map.of(column, value);
        return select(table, conditions);
    }

    public List<Map<String, Object>> selectWhere(String keyspace, String table, String column, Object value) {
        Map<String, Object> conditions = Map.of(column, value);
        return select(keyspace, table, conditions);
    }

    public void updateWhere(String table, String setColumn, Object setValue, String whereColumn, Object whereValue) {
        Map<String, Object> updates = Map.of(setColumn, setValue);
        Map<String, Object> conditions = Map.of(whereColumn, whereValue);
        update(table, updates, conditions);
    }

    public int deleteWhere(String table, String column, Object value) {
        Map<String, Object> conditions = Map.of(column, value);
        return delete(table, conditions);
    }

    // Schema information
    public boolean keyspaceExists(String keyspace) {
        return server.getKeyspaceNames().contains(keyspace);
    }

    public boolean tableExists(String keyspace, String table) {
        return server.getTableNames(keyspace).contains(table);
    }

    public boolean tableExists(String table) {
        return tableExists(server.getCurrentKeyspace(), table);
    }

    public long countRows(String table) {
        return select(table).size();
    }

    public long countRows(String keyspace, String table) {
        return select(keyspace, table).size();
    }

    // Test utilities
    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all Cassandra data");
    }

    public void cleanKeyspace(String keyspace) {
        if (keyspaceExists(keyspace)) {
            dropKeyspace(keyspace);
            logger.info("Cleaned keyspace: {}", keyspace);
        }
    }

    public void cleanTable(String table) {
        truncateTable(table);
        logger.info("Cleaned table: {}", table);
    }

    public void cleanTable(String keyspace, String table) {
        truncateTable(keyspace, table);
        logger.info("Cleaned table: {}.{}", keyspace, table);
    }

    // Debugging and inspection
    public void printKeyspaces() {
        Set<String> keyspaces = getKeyspaceNames();
        logger.info("Available keyspaces: {}", keyspaces);
        System.out.println("Available keyspaces: " + keyspaces);
    }

    public void printTables(String keyspace) {
        Set<String> tables = getTableNames(keyspace);
        logger.info("Tables in keyspace {}: {}", keyspace, tables);
        System.out.println("Tables in keyspace " + keyspace + ": " + tables);
    }

    public void printTableSchema(String keyspace, String table) {
        Map<String, String> columns = getTableColumns(keyspace, table);
        Set<String> primaryKeys = getTablePrimaryKeys(keyspace, table);

        System.out.println("Table " + keyspace + "." + table + ":");
        System.out.println("  Columns: " + columns);
        System.out.println("  Primary Keys: " + primaryKeys);

        logger.info("Table {}.{} - Columns: {}, Primary Keys: {}", keyspace, table, columns, primaryKeys);
    }

    public void printTableData(String table) {
        printTableData(server.getCurrentKeyspace(), table);
    }

    public void printTableData(String keyspace, String table) {
        List<Map<String, Object>> data = select(keyspace, table);
        System.out.println("Data in table " + keyspace + "." + table + " (" + data.size() + " rows):");
        for (int i = 0; i < Math.min(data.size(), 10); i++) { // Print first 10 rows
            System.out.println("  Row " + (i + 1) + ": " + data.get(i));
        }
        if (data.size() > 10) {
            System.out.println("  ... and " + (data.size() - 10) + " more rows");
        }
    }

    // Advanced operations
    public void createTypicalTestKeyspace(String keyspace) {
        createKeyspaceWithCql(keyspace);
        useKeyspace(keyspace);
        logger.info("Created and switched to test keyspace: {}", keyspace);
    }

    public void setupTestData(String table, List<Map<String, Object>> testData) {
        cleanTable(table);
        insertBatch(table, testData);
        logger.info("Setup test data for table {}: {} rows", table, testData.size());
    }

    public boolean verifyDataExists(String table, Map<String, Object> expectedData) {
        List<Map<String, Object>> results = select(table, expectedData);
        return !results.isEmpty();
    }

    public boolean verifyRowCount(String table, int expectedCount) {
        long actualCount = countRows(table);
        return actualCount == expectedCount;
    }

    public Map<String, Object> findFirst(String table, Map<String, Object> conditions) {
        List<Map<String, Object>> results = select(table, conditions);
        return results.isEmpty() ? null : results.get(0);
    }

    public Map<String, Object> findFirst(String table) {
        List<Map<String, Object>> results = select(table);
        return results.isEmpty() ? null : results.get(0);
    }
}