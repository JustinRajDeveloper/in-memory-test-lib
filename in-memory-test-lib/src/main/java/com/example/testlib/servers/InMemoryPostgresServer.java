package com.example.testlib.servers;

import org.h2.tools.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class InMemoryPostgresServer {

    private static final Logger logger = LoggerFactory.getLogger(InMemoryPostgresServer.class);

    private final int port;
    private Server h2Server;
    private Connection connection;
    private final String databaseName = "testdb";

    public InMemoryPostgresServer(int port) {
        this.port = port;
    }

    public void start() {
        try {
            // First, create an embedded connection to initialize the database
            String embeddedUrl = "jdbc:h2:mem:" + databaseName + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE";
            Connection embeddedConnection = DriverManager.getConnection(embeddedUrl, "sa", "");

            logger.info("Created embedded H2 database: {}", databaseName);

            // Start H2 TCP server
            h2Server = Server.createTcpServer(
                    "-tcp",
                    "-tcpAllowOthers",
                    "-tcpPort", String.valueOf(port),
                    "-ifNotExists"  // This allows database creation if it doesn't exist
            ).start();

            logger.info("H2 TCP server started on port {}", port);

            // Now connect via TCP (this will work because the database exists)
            String tcpUrl = "jdbc:h2:tcp://localhost:" + port + "/mem:" + databaseName + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE";
            connection = DriverManager.getConnection(tcpUrl, "sa", "");

            // Close the embedded connection as we now have TCP connection
            embeddedConnection.close();

            // Initialize with basic PostgreSQL compatibility
            initializeDatabase();

            logger.info("In-Memory PostgreSQL server started on port {}", port);

        } catch (SQLException e) {
            logger.error("Failed to start PostgreSQL server", e);
            throw new RuntimeException("Failed to start PostgreSQL server", e);
        }
    }

    private void initializeDatabase() {
        try {
            // Set PostgreSQL compatibility mode
            executeUpdate("SET MODE PostgreSQL");

            // Create information_schema for better PostgreSQL compatibility
            executeUpdate("CREATE SCHEMA IF NOT EXISTS information_schema");

            // Create some basic PostgreSQL system functions if needed
            executeUpdate("CREATE ALIAS IF NOT EXISTS CURRENT_DATABASE FOR 'com.example.testlib.servers.InMemoryPostgresServer$PostgresFunctions.currentDatabase'");

            logger.debug("Database initialized with PostgreSQL compatibility");

        } catch (SQLException e) {
            logger.warn("Could not fully initialize PostgreSQL compatibility: {}", e.getMessage());
        }
    }

    public void stop() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
            if (h2Server != null) {
                h2Server.stop();
            }
            logger.info("In-Memory PostgreSQL server stopped");
        } catch (SQLException e) {
            logger.warn("Error stopping PostgreSQL server", e);
        }
    }

    public List<Map<String, Object>> execute(String sql) {
        try {
            sql = sql.trim();
            if (sql.toUpperCase().startsWith("SELECT") ||
                    sql.toUpperCase().startsWith("WITH") ||
                    sql.toUpperCase().startsWith("SHOW")) {
                return executeQuery(sql);
            } else {
                executeUpdate(sql);
                return new ArrayList<>();
            }
        } catch (SQLException e) {
            logger.error("Failed to execute SQL: {}", sql, e);
            throw new RuntimeException("Failed to execute SQL: " + sql, e);
        }
    }

    public List<Map<String, Object>> executeQuery(String sql) throws SQLException {
        List<Map<String, Object>> results = new ArrayList<>();

        try (PreparedStatement stmt = connection.prepareStatement(sql);
             ResultSet rs = stmt.executeQuery()) {

            ResultSetMetaData metaData = rs.getMetaData();
            int columnCount = metaData.getColumnCount();

            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    Object value = rs.getObject(i);

                    // Convert H2 types to PostgreSQL-like types
                    if (value instanceof java.math.BigDecimal) {
                        // Keep BigDecimal as is for DECIMAL/NUMERIC types
                        row.put(columnName.toLowerCase(), value);
                    } else if (value instanceof Integer || value instanceof Long) {
                        // Convert to Long for consistency
                        row.put(columnName.toLowerCase(), ((Number) value).longValue());
                    } else {
                        row.put(columnName.toLowerCase(), value);
                    }
                }
                results.add(row);
            }
        }

        logger.debug("Query returned {} rows", results.size());
        return results;
    }

    public int executeUpdate(String sql) throws SQLException {
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            int result = stmt.executeUpdate();
            logger.debug("Update affected {} rows", result);
            return result;
        }
    }

    public void executeBatch(List<String> sqlStatements) throws SQLException {
        connection.setAutoCommit(false);
        try (Statement stmt = connection.createStatement()) {
            for (String sql : sqlStatements) {
                stmt.addBatch(sql);
            }
            stmt.executeBatch();
            connection.commit();
            logger.debug("Executed batch of {} statements", sqlStatements.size());
        } catch (SQLException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    public Connection getConnection() {
        return connection;
    }

    public void reset() {
        try {
            // Get all user tables
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = connection.getMetaData().getTables(null, "PUBLIC", "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    String tableName = rs.getString("TABLE_NAME");
                    if (!tableName.startsWith("INFORMATION_SCHEMA")) {
                        tables.add(tableName);
                    }
                }
            }

            // Drop all user tables
            for (String table : tables) {
                executeUpdate("DROP TABLE IF EXISTS " + table + " CASCADE");
            }

            // Get all user sequences
            List<String> sequences = new ArrayList<>();
            try (ResultSet rs = connection.getMetaData().getTables(null, "PUBLIC", "%", new String[]{"SEQUENCE"})) {
                while (rs.next()) {
                    sequences.add(rs.getString("TABLE_NAME"));
                }
            }

            // Drop all user sequences
            for (String sequence : sequences) {
                executeUpdate("DROP SEQUENCE IF EXISTS " + sequence);
            }

            logger.info("Reset database - dropped {} tables and {} sequences", tables.size(), sequences.size());

        } catch (SQLException e) {
            logger.warn("Error resetting database", e);
        }
    }

    // Utility methods for testing
    public boolean tableExists(String tableName) {
        try {
            try (ResultSet rs = connection.getMetaData().getTables(null, "PUBLIC", tableName.toUpperCase(), new String[]{"TABLE"})) {
                return rs.next();
            }
        } catch (SQLException e) {
            logger.warn("Error checking if table exists: {}", tableName, e);
            return false;
        }
    }

    public List<String> getTableNames() {
        List<String> tables = new ArrayList<>();
        try {
            try (ResultSet rs = connection.getMetaData().getTables(null, "PUBLIC", "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    String tableName = rs.getString("TABLE_NAME");
                    if (!tableName.startsWith("INFORMATION_SCHEMA")) {
                        tables.add(tableName);
                    }
                }
            }
        } catch (SQLException e) {
            logger.warn("Error getting table names", e);
        }
        return tables;
    }

    public Map<String, String> getTableColumns(String tableName) {
        Map<String, String> columns = new HashMap<>();
        try {
            try (ResultSet rs = connection.getMetaData().getColumns(null, "PUBLIC", tableName.toUpperCase(), "%")) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    String dataType = rs.getString("TYPE_NAME");
                    columns.put(columnName.toLowerCase(), dataType);
                }
            }
        } catch (SQLException e) {
            logger.warn("Error getting columns for table: {}", tableName, e);
        }
        return columns;
    }

    public long getTableRowCount(String tableName) {
        try {
            List<Map<String, Object>> result = executeQuery("SELECT COUNT(*) as count FROM " + tableName);
            if (!result.isEmpty()) {
                Object count = result.get(0).get("count");
                return count instanceof Number ? ((Number) count).longValue() : 0L;
            }
        } catch (SQLException e) {
            logger.warn("Error getting row count for table: {}", tableName, e);
        }
        return 0L;
    }

    // Transaction support
    public void beginTransaction() throws SQLException {
        connection.setAutoCommit(false);
    }

    public void commitTransaction() throws SQLException {
        connection.commit();
        connection.setAutoCommit(true);
    }

    public void rollbackTransaction() throws SQLException {
        connection.rollback();
        connection.setAutoCommit(true);
    }

    // PostgreSQL compatibility functions
    public static class PostgresFunctions {
        public static String currentDatabase() {
            return "testdb";
        }
    }
}