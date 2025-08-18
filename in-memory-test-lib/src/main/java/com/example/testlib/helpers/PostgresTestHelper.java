package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryPostgresServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class PostgresTestHelper {

    private static final Logger logger = LoggerFactory.getLogger(PostgresTestHelper.class);
    private final InMemoryPostgresServer server;

    public PostgresTestHelper(InMemoryPostgresServer server) {
        this.server = server;
    }

    public List<Map<String, Object>> execute(String sql) {
        logger.debug("Executing SQL: {}", sql);
        return server.execute(sql);
    }

    public List<Map<String, Object>> select(String sql) {
        return execute(sql);
    }

    public void createTable(String tableName, String... columns) {
        StringBuilder sql = new StringBuilder("CREATE TABLE IF NOT EXISTS ").append(tableName).append(" (");
        for (int i = 0; i < columns.length; i++) {
            sql.append(columns[i]);
            if (i < columns.length - 1) {
                sql.append(", ");
            }
        }
        sql.append(")");
        execute(sql.toString());
    }

    public void insert(String tableName, Map<String, Object> data) {
        StringBuilder sql = new StringBuilder("INSERT INTO ").append(tableName).append(" (");
        StringBuilder values = new StringBuilder(" VALUES (");

        int i = 0;
        for (String key : data.keySet()) {
            sql.append(key);
            values.append("'").append(data.get(key)).append("'");
            if (i < data.size() - 1) {
                sql.append(", ");
                values.append(", ");
            }
            i++;
        }
        sql.append(")").append(values).append(")");
        execute(sql.toString());
    }

    // ADD MISSING METHODS FROM InMemoryPostgresServer

    /**
     * Check if a table exists
     */
    public boolean tableExists(String tableName) {
        return server.tableExists(tableName);
    }

    /**
     * Get list of all table names
     */
    public List<String> getTableNames() {
        return server.getTableNames();
    }

    /**
     * Get column information for a table
     */
    public Map<String, String> getTableColumns(String tableName) {
        return server.getTableColumns(tableName);
    }

    /**
     * Get row count for a table
     */
    public long getTableRowCount(String tableName) {
        return server.getTableRowCount(tableName);
    }

    /**
     * Execute multiple SQL statements in a batch
     */
    public void executeBatch(List<String> sqlStatements) {
        try {
            server.executeBatch(sqlStatements);
            logger.info("Executed batch of {} statements", sqlStatements.size());
        } catch (Exception e) {
            logger.error("Error executing batch", e);
            throw new RuntimeException("Failed to execute batch", e);
        }
    }

    /**
     * Begin a transaction
     */
    public void beginTransaction() {
        try {
            server.beginTransaction();
            logger.debug("Transaction started");
        } catch (Exception e) {
            logger.error("Error starting transaction", e);
            throw new RuntimeException("Failed to start transaction", e);
        }
    }

    /**
     * Commit current transaction
     */
    public void commitTransaction() {
        try {
            server.commitTransaction();
            logger.debug("Transaction committed");
        } catch (Exception e) {
            logger.error("Error committing transaction", e);
            throw new RuntimeException("Failed to commit transaction", e);
        }
    }

    /**
     * Rollback current transaction
     */
    public void rollbackTransaction() {
        try {
            server.rollbackTransaction();
            logger.debug("Transaction rolled back");
        } catch (Exception e) {
            logger.error("Error rolling back transaction", e);
            throw new RuntimeException("Failed to rollback transaction", e);
        }
    }

    /**
     * Execute a query and return results
     */
    public List<Map<String, Object>> executeQuery(String sql) {
        try {
            return server.executeQuery(sql);
        } catch (Exception e) {
            logger.error("Error executing query: {}", sql, e);
            throw new RuntimeException("Failed to execute query: " + sql, e);
        }
    }

    /**
     * Execute an update statement and return affected rows
     */
    public int executeUpdate(String sql) {
        try {
            return server.executeUpdate(sql);
        } catch (Exception e) {
            logger.error("Error executing update: {}", sql, e);
            throw new RuntimeException("Failed to execute update: " + sql, e);
        }
    }

    /**
     * Insert data with proper error handling
     */
    public void insertSafe(String tableName, Map<String, Object> data) {
        try {
            insert(tableName, data);
            logger.debug("Inserted data into {}: {}", tableName, data);
        } catch (Exception e) {
            logger.error("Error inserting data into {}: {}", tableName, data, e);
            throw new RuntimeException("Failed to insert data into " + tableName, e);
        }
    }

    /**
     * Update data in a table
     */
    public int update(String tableName, Map<String, Object> updates, Map<String, Object> conditions) {
        StringBuilder sql = new StringBuilder("UPDATE ").append(tableName).append(" SET ");

        int i = 0;
        for (Map.Entry<String, Object> entry : updates.entrySet()) {
            sql.append(entry.getKey()).append(" = '").append(entry.getValue()).append("'");
            if (i < updates.size() - 1) {
                sql.append(", ");
            }
            i++;
        }

        if (conditions != null && !conditions.isEmpty()) {
            sql.append(" WHERE ");
            i = 0;
            for (Map.Entry<String, Object> entry : conditions.entrySet()) {
                sql.append(entry.getKey()).append(" = '").append(entry.getValue()).append("'");
                if (i < conditions.size() - 1) {
                    sql.append(" AND ");
                }
                i++;
            }
        }

        return executeUpdate(sql.toString());
    }

    /**
     * Delete data from a table
     */
    public int delete(String tableName, Map<String, Object> conditions) {
        StringBuilder sql = new StringBuilder("DELETE FROM ").append(tableName);

        if (conditions != null && !conditions.isEmpty()) {
            sql.append(" WHERE ");
            int i = 0;
            for (Map.Entry<String, Object> entry : conditions.entrySet()) {
                sql.append(entry.getKey()).append(" = '").append(entry.getValue()).append("'");
                if (i < conditions.size() - 1) {
                    sql.append(" AND ");
                }
                i++;
            }
        }

        return executeUpdate(sql.toString());
    }

    /**
     * Truncate a table (delete all rows)
     */
    public void truncateTable(String tableName) {
        executeUpdate("DELETE FROM " + tableName);
        logger.info("Truncated table: {}", tableName);
    }

    /**
     * Drop a table if it exists
     */
    public void dropTable(String tableName) {
        executeUpdate("DROP TABLE IF EXISTS " + tableName);
        logger.info("Dropped table: {}", tableName);
    }

    /**
     * Create an index on a table
     */
    public void createIndex(String indexName, String tableName, String... columns) {
        StringBuilder sql = new StringBuilder("CREATE INDEX IF NOT EXISTS ")
                .append(indexName)
                .append(" ON ")
                .append(tableName)
                .append(" (");

        for (int i = 0; i < columns.length; i++) {
            sql.append(columns[i]);
            if (i < columns.length - 1) {
                sql.append(", ");
            }
        }
        sql.append(")");

        executeUpdate(sql.toString());
        logger.info("Created index {} on table {}", indexName, tableName);
    }

    /**
     * Check if a column exists in a table
     */
    public boolean columnExists(String tableName, String columnName) {
        Map<String, String> columns = getTableColumns(tableName);
        return columns.containsKey(columnName.toLowerCase());
    }

    /**
     * Get count of rows in a table with conditions
     */
    public long getRowCount(String tableName, Map<String, Object> conditions) {
        StringBuilder sql = new StringBuilder("SELECT COUNT(*) as count FROM ").append(tableName);

        if (conditions != null && !conditions.isEmpty()) {
            sql.append(" WHERE ");
            int i = 0;
            for (Map.Entry<String, Object> entry : conditions.entrySet()) {
                sql.append(entry.getKey()).append(" = '").append(entry.getValue()).append("'");
                if (i < conditions.size() - 1) {
                    sql.append(" AND ");
                }
                i++;
            }
        }

        List<Map<String, Object>> result = executeQuery(sql.toString());
        if (!result.isEmpty()) {
            Object count = result.get(0).get("count");
            return count instanceof Number ? ((Number) count).longValue() : 0L;
        }
        return 0L;
    }

    /**
     * Find first row matching conditions
     */
    public Map<String, Object> findFirst(String tableName, Map<String, Object> conditions) {
        StringBuilder sql = new StringBuilder("SELECT * FROM ").append(tableName);

        if (conditions != null && !conditions.isEmpty()) {
            sql.append(" WHERE ");
            int i = 0;
            for (Map.Entry<String, Object> entry : conditions.entrySet()) {
                sql.append(entry.getKey()).append(" = '").append(entry.getValue()).append("'");
                if (i < conditions.size() - 1) {
                    sql.append(" AND ");
                }
                i++;
            }
        }

        sql.append(" LIMIT 1");

        List<Map<String, Object>> results = executeQuery(sql.toString());
        return results.isEmpty() ? null : results.get(0);
    }

    /**
     * Check if any rows exist matching conditions
     */
    public boolean exists(String tableName, Map<String, Object> conditions) {
        return getRowCount(tableName, conditions) > 0;
    }

    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all PostgreSQL data");
    }
}