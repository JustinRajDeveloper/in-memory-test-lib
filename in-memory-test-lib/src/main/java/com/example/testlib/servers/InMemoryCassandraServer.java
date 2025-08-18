package com.example.testlib.servers;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure Java in-memory Cassandra server implementation
 * Supports CQL operations and table creation from CQL statements
 */
public class InMemoryCassandraServer {

    private static final Logger logger = LoggerFactory.getLogger(InMemoryCassandraServer.class);

    private final int port;
    private Channel serverChannel;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;

    // In-memory storage: keyspace -> table -> rows
    private final Map<String, Map<String, List<Map<String, Object>>>> keyspaces = new ConcurrentHashMap<>();
    private final Map<String, String> tableSchemas = new ConcurrentHashMap<>();
    private final Map<String, Map<String, String>> tableColumns = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> tablePrimaryKeys = new ConcurrentHashMap<>();

    // Current keyspace context (for CQL operations)
    private volatile String currentKeyspace = "system";

    public InMemoryCassandraServer(int port) {
        this.port = port;
        // Initialize system keyspace
        keyspaces.put("system", new ConcurrentHashMap<>());
        keyspaces.put("system_schema", new ConcurrentHashMap<>());
    }

    public void start() {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 100)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        public void initChannel(SocketChannel ch) {
                            ChannelPipeline p = ch.pipeline();
                            p.addLast(new CassandraProtocolHandler(InMemoryCassandraServer.this));
                        }
                    });

            serverChannel = b.bind(port).sync().channel();
            logger.info("In-Memory Cassandra server started on port {}", port);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to start Cassandra server", e);
        }
    }

    public void stop() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        logger.info("In-Memory Cassandra server stopped");
    }

    // Keyspace operations
    public void createKeyspace(String keyspace) {
        keyspaces.putIfAbsent(keyspace, new ConcurrentHashMap<>());
        logger.info("Created keyspace: {}", keyspace);
    }

    public void useKeyspace(String keyspace) {
        if (!keyspaces.containsKey(keyspace)) {
            throw new RuntimeException("Keyspace '" + keyspace + "' does not exist");
        }
        this.currentKeyspace = keyspace;
        logger.info("Using keyspace: {}", keyspace);
    }

    public String getCurrentKeyspace() {
        return currentKeyspace;
    }

    // Table operations
    public void createTable(String keyspace, String table, String cql) {
        keyspaces.computeIfAbsent(keyspace, k -> new ConcurrentHashMap<>())
                .putIfAbsent(table, new CopyOnWriteArrayList<>());

        String tableKey = keyspace + "." + table;
        tableSchemas.put(tableKey, cql);

        // Parse CQL to extract column information
        parseTableSchema(tableKey, cql);

        logger.info("Created table: {}.{}", keyspace, table);
    }

    private void parseTableSchema(String tableKey, String cql) {
        Map<String, String> columns = new HashMap<>();
        Set<String> primaryKeys = new HashSet<>();

        try {
            // Extract column definitions between parentheses
            Pattern columnPattern = Pattern.compile("\\((.*?\\))", Pattern.DOTALL);
            Matcher columnMatcher = columnPattern.matcher(cql);

            if (columnMatcher.find()) {
                String columnsDef = columnMatcher.group(1);

                // Clean up the columns definition
                columnsDef = columnsDef.replaceAll("\\s+", " ").trim();

                // Split by comma, but be careful with PRIMARY KEY clause
                String[] parts = splitColumnsDefinition(columnsDef);

                for (String part : parts) {
                    part = part.trim();

                    if (part.isEmpty()) {
                        continue;
                    }

                    if (part.toUpperCase().startsWith("PRIMARY KEY")) {
                        // Parse PRIMARY KEY clause: PRIMARY KEY (column1, column2, ...)
                        Pattern pkPattern = Pattern.compile("PRIMARY KEY\\s*\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE);
                        Matcher pkMatcher = pkPattern.matcher(part);
                        if (pkMatcher.find()) {
                            String[] pkColumns = pkMatcher.group(1).split(",");
                            for (String pkCol : pkColumns) {
                                primaryKeys.add(pkCol.trim());
                            }
                        }
                    } else {
                        // Regular column definition: column_name TYPE [PRIMARY KEY]
                        String[] columnParts = part.trim().split("\\s+");
                        if (columnParts.length >= 2) {
                            String columnName = columnParts[0];
                            String columnType = columnParts[1];

                            // Remove any trailing commas
                            columnName = columnName.replaceAll(",$", "");
                            columnType = columnType.replaceAll(",$", "");

                            columns.put(columnName, columnType);

                            // Check if this column is marked as PRIMARY KEY inline
                            String restOfDefinition = String.join(" ", columnParts).toUpperCase();
                            if (restOfDefinition.contains("PRIMARY KEY")) {
                                primaryKeys.add(columnName);
                            }
                        }
                    }
                }
            }

            // If no primary keys were found but we have columns, make the first column primary key
            if (primaryKeys.isEmpty() && !columns.isEmpty()) {
                String firstColumn = columns.keySet().iterator().next();
                primaryKeys.add(firstColumn);
                logger.debug("No primary key specified, using first column as primary key: {}", firstColumn);
            }

        } catch (Exception e) {
            logger.warn("Failed to parse table schema for {}: {}", tableKey, e.getMessage());
            logger.debug("CQL was: {}", cql);
        }

        tableColumns.put(tableKey, columns);
        tablePrimaryKeys.put(tableKey, primaryKeys);

        logger.debug("Parsed table {}: columns={}, primaryKeys={}", tableKey, columns, primaryKeys);
    }

    // Helper method to properly split column definitions
    private String[] splitColumnsDefinition(String columnsDef) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        int parenthesesLevel = 0;
        boolean inQuotes = false;

        for (char c : columnsDef.toCharArray()) {
            if (c == '\'' && !inQuotes) {
                inQuotes = true;
            } else if (c == '\'' && inQuotes) {
                inQuotes = false;
            } else if (c == '(' && !inQuotes) {
                parenthesesLevel++;
            } else if (c == ')' && !inQuotes) {
                parenthesesLevel--;
            } else if (c == ',' && parenthesesLevel == 0 && !inQuotes) {
                parts.add(current.toString().trim());
                current = new StringBuilder();
                continue;
            }
            current.append(c);
        }

        if (current.length() > 0) {
            parts.add(current.toString().trim());
        }

        return parts.toArray(new String[0]);
    }

    // Data operations
    public void insert(String keyspace, String table, Map<String, Object> data) {
        List<Map<String, Object>> tableData = keyspaces.computeIfAbsent(keyspace, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(table, k -> new CopyOnWriteArrayList<>());

        // Create a copy of the data to avoid external modifications
        Map<String, Object> row = new HashMap<>(data);

        // Add metadata
        row.put("__inserted_at__", System.currentTimeMillis());

        tableData.add(row);
        logger.debug("Inserted data into {}.{}: {}", keyspace, table, data);
    }

    public List<Map<String, Object>> select(String keyspace, String table, Map<String, Object> conditions) {
        List<Map<String, Object>> tableData = keyspaces.getOrDefault(keyspace, new HashMap<>())
                .getOrDefault(table, new ArrayList<>());

        if (conditions == null || conditions.isEmpty()) {
            // Return all rows (without metadata)
            return tableData.stream()
                    .map(this::cleanRow)
                    .collect(ArrayList::new, List::add, List::addAll);
        }

        // Filter by conditions
        return tableData.stream()
                .filter(row -> matchesConditions(row, conditions))
                .map(this::cleanRow)
                .collect(ArrayList::new, List::add, List::addAll);
    }

    public void update(String keyspace, String table, Map<String, Object> updates, Map<String, Object> conditions) {
        List<Map<String, Object>> tableData = keyspaces.getOrDefault(keyspace, new HashMap<>())
                .getOrDefault(table, new ArrayList<>());

        for (Map<String, Object> row : tableData) {
            if (matchesConditions(row, conditions)) {
                row.putAll(updates);
                row.put("__updated_at__", System.currentTimeMillis());
                logger.debug("Updated row in {}.{}: {}", keyspace, table, updates);
            }
        }
    }

    public int delete(String keyspace, String table, Map<String, Object> conditions) {
        List<Map<String, Object>> tableData = keyspaces.getOrDefault(keyspace, new HashMap<>())
                .getOrDefault(table, new ArrayList<>());

        if (conditions == null || conditions.isEmpty()) {
            int count = tableData.size();
            tableData.clear();
            logger.debug("Deleted all {} rows from {}.{}", count, keyspace, table);
            return count;
        }

        int deletedCount = 0;
        // Create a new list with items that don't match conditions
        List<Map<String, Object>> newTableData = new ArrayList<>();

        for (Map<String, Object> row : tableData) {
            if (matchesConditions(row, conditions)) {
                deletedCount++;
                // Don't add to new list (effectively deleting)
            } else {
                newTableData.add(row);
            }
        }

        // Replace the entire list
        tableData.clear();
        tableData.addAll(newTableData);

        logger.debug("Deleted {} rows from {}.{}", deletedCount, keyspace, table);
        return deletedCount;
    }


    // CQL execution
    public Object executeCql(String cql) {
        cql = cql.trim();
        String upperCql = cql.toUpperCase();

        try {
            if (upperCql.startsWith("CREATE KEYSPACE")) {
                return executeCreateKeyspace(cql);
            } else if (upperCql.startsWith("USE")) {
                return executeUse(cql);
            } else if (upperCql.startsWith("CREATE TABLE")) {
                return executeCreateTable(cql);
            } else if (upperCql.startsWith("INSERT")) {
                return executeInsert(cql);
            } else if (upperCql.startsWith("SELECT")) {
                return executeSelect(cql);
            } else if (upperCql.startsWith("UPDATE")) {
                return executeUpdate(cql);
            } else if (upperCql.startsWith("DELETE")) {
                return executeDelete(cql);
            } else if (upperCql.startsWith("DROP TABLE")) {
                return executeDropTable(cql);
            } else if (upperCql.startsWith("DROP KEYSPACE")) {
                return executeDropKeyspace(cql);
            } else if (upperCql.startsWith("TRUNCATE")) {
                return executeTruncate(cql);
            } else if (upperCql.startsWith("DESCRIBE") || upperCql.startsWith("DESC")) {
                return executeDescribe(cql);
            } else {
                logger.warn("Unsupported CQL statement: {}", cql);
                return "OK";
            }
        } catch (Exception e) {
            logger.error("Error executing CQL: {}", cql, e);
            throw new RuntimeException("CQL execution failed: " + e.getMessage(), e);
        }
    }

    private Object executeCreateKeyspace(String cql) {
        Pattern pattern = Pattern.compile("CREATE KEYSPACE\\s+(?:IF NOT EXISTS\\s+)?(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);
        if (matcher.find()) {
            String keyspace = matcher.group(1);
            createKeyspace(keyspace);
            return "OK";
        }
        throw new RuntimeException("Invalid CREATE KEYSPACE statement: " + cql);
    }

    private Object executeUse(String cql) {
        Pattern pattern = Pattern.compile("USE\\s+(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);
        if (matcher.find()) {
            String keyspace = matcher.group(1);
            useKeyspace(keyspace);
            return "OK";
        }
        throw new RuntimeException("Invalid USE statement: " + cql);
    }

    private Object executeCreateTable(String cql) {
        Pattern pattern = Pattern.compile("CREATE TABLE\\s+(?:IF NOT EXISTS\\s+)?(?:(\\w+)\\.)?(\\w+)\\s*\\(", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);
            createTable(keyspace, table, cql);
            return "OK";
        }
        throw new RuntimeException("Invalid CREATE TABLE statement: " + cql);
    }

    private Object executeInsert(String cql) {
        // Simple INSERT parsing - supports basic INSERT INTO table (cols) VALUES (vals)
        Pattern pattern = Pattern.compile("INSERT INTO\\s+(?:(\\w+)\\.)?(\\w+)\\s*\\(([^)]+)\\)\\s*VALUES\\s*\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);
            String[] columns = matcher.group(3).split(",");
            String[] values = matcher.group(4).split(",");

            if (columns.length != values.length) {
                throw new RuntimeException("Column count doesn't match value count");
            }

            Map<String, Object> data = new HashMap<>();
            for (int i = 0; i < columns.length; i++) {
                String column = columns[i].trim();
                String value = values[i].trim();

                // Remove quotes if present
                if (value.startsWith("'") && value.endsWith("'")) {
                    value = value.substring(1, value.length() - 1);
                }

                data.put(column, parseValue(value));
            }

            insert(keyspace, table, data);
            return "OK";
        }
        throw new RuntimeException("Invalid INSERT statement: " + cql);
    }

    private Object executeSelect(String cql) {
        // Simple SELECT parsing
        Pattern pattern = Pattern.compile("SELECT\\s+(.+?)\\s+FROM\\s+(?:(\\w+)\\.)?(\\w+)(?:\\s+WHERE\\s+(.+))?", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(2) != null ? matcher.group(2) : currentKeyspace;
            String table = matcher.group(3);
            String whereClause = matcher.group(4);

            Map<String, Object> conditions = new HashMap<>();
            if (whereClause != null) {
                conditions = parseWhereClause(whereClause);
            }

            return select(keyspace, table, conditions);
        }
        throw new RuntimeException("Invalid SELECT statement: " + cql);
    }

    private Object executeUpdate(String cql) {
        // Simple UPDATE parsing
        Pattern pattern = Pattern.compile("UPDATE\\s+(?:(\\w+)\\.)?(\\w+)\\s+SET\\s+(.+?)\\s+WHERE\\s+(.+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);
            String setClause = matcher.group(3);
            String whereClause = matcher.group(4);

            // Parse SET clause
            Map<String, Object> updates = parseSetClause(setClause);

            // Parse WHERE clause
            Map<String, Object> conditions = parseWhereClause(whereClause);

            update(keyspace, table, updates, conditions);
            return "OK";
        }
        throw new RuntimeException("Invalid UPDATE statement: " + cql);
    }

    private Object executeDelete(String cql) {
        // Simple DELETE parsing
        Pattern pattern = Pattern.compile("DELETE\\s+FROM\\s+(?:(\\w+)\\.)?(\\w+)(?:\\s+WHERE\\s+(.+))?", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);
            String whereClause = matcher.group(3);

            Map<String, Object> conditions = new HashMap<>();
            if (whereClause != null) {
                conditions = parseWhereClause(whereClause);
            }

            return delete(keyspace, table, conditions);
        }
        throw new RuntimeException("Invalid DELETE statement: " + cql);
    }

    private Object executeDropTable(String cql) {
        Pattern pattern = Pattern.compile("DROP TABLE\\s+(?:IF EXISTS\\s+)?(?:(\\w+)\\.)?(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);

            Map<String, List<Map<String, Object>>> keyspaceData = keyspaces.get(keyspace);
            if (keyspaceData != null) {
                keyspaceData.remove(table);
                String tableKey = keyspace + "." + table;
                tableSchemas.remove(tableKey);
                tableColumns.remove(tableKey);
                tablePrimaryKeys.remove(tableKey);
                logger.info("Dropped table: {}.{}", keyspace, table);
            }
            return "OK";
        }
        throw new RuntimeException("Invalid DROP TABLE statement: " + cql);
    }

    private Object executeDropKeyspace(String cql) {
        Pattern pattern = Pattern.compile("DROP KEYSPACE\\s+(?:IF EXISTS\\s+)?(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1);
            keyspaces.remove(keyspace);

            // Clean up table metadata
            Set<String> keysToRemove = new HashSet<>();
            for (String key : tableSchemas.keySet()) {
                if (key.startsWith(keyspace + ".")) {
                    keysToRemove.add(key);
                }
            }
            keysToRemove.forEach(key -> {
                tableSchemas.remove(key);
                tableColumns.remove(key);
                tablePrimaryKeys.remove(key);
            });

            logger.info("Dropped keyspace: {}", keyspace);
            return "OK";
        }
        throw new RuntimeException("Invalid DROP KEYSPACE statement: " + cql);
    }

    private Object executeTruncate(String cql) {
        Pattern pattern = Pattern.compile("TRUNCATE\\s+(?:TABLE\\s+)?(?:(\\w+)\\.)?(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);

            return delete(keyspace, table, null); // Delete all rows
        }
        throw new RuntimeException("Invalid TRUNCATE statement: " + cql);
    }

    private Object executeDescribe(String cql) {
        Pattern pattern = Pattern.compile("(?:DESCRIBE|DESC)\\s+(?:TABLE\\s+)?(?:(\\w+)\\.)?(\\w+)", Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(cql);

        if (matcher.find()) {
            String keyspace = matcher.group(1) != null ? matcher.group(1) : currentKeyspace;
            String table = matcher.group(2);
            String tableKey = keyspace + "." + table;

            Map<String, Object> description = new HashMap<>();
            description.put("keyspace", keyspace);
            description.put("table", table);
            description.put("columns", tableColumns.getOrDefault(tableKey, new HashMap<>()));
            description.put("primaryKeys", tablePrimaryKeys.getOrDefault(tableKey, new HashSet<>()));
            description.put("schema", tableSchemas.get(tableKey));

            return description;
        }
        throw new RuntimeException("Invalid DESCRIBE statement: " + cql);
    }

    // Utility methods for parsing
    private Map<String, Object> parseWhereClause(String whereClause) {
        Map<String, Object> conditions = new HashMap<>();

        // Simple parsing for column = value
        String[] parts = whereClause.split("=");
        if (parts.length == 2) {
            String column = parts[0].trim();
            String value = parts[1].trim();
            if (value.startsWith("'") && value.endsWith("'")) {
                value = value.substring(1, value.length() - 1);
            }
            conditions.put(column, parseValue(value));
        }

        return conditions;
    }

    private Map<String, Object> parseSetClause(String setClause) {
        Map<String, Object> updates = new HashMap<>();

        // Simple parsing for column = value
        String[] assignments = setClause.split(",");
        for (String assignment : assignments) {
            String[] parts = assignment.split("=");
            if (parts.length == 2) {
                String column = parts[0].trim();
                String value = parts[1].trim();
                if (value.startsWith("'") && value.endsWith("'")) {
                    value = value.substring(1, value.length() - 1);
                }
                updates.put(column, parseValue(value));
            }
        }

        return updates;
    }

    // Utility methods
    private boolean matchesConditions(Map<String, Object> row, Map<String, Object> conditions) {
        if (conditions == null || conditions.isEmpty()) {
            return true;
        }

        for (Map.Entry<String, Object> condition : conditions.entrySet()) {
            Object rowValue = row.get(condition.getKey());
            Object conditionValue = condition.getValue();

            if (!Objects.equals(rowValue, conditionValue)) {
                return false;
            }
        }
        return true;
    }

    private Map<String, Object> cleanRow(Map<String, Object> row) {
        // Remove internal metadata
        Map<String, Object> cleaned = new HashMap<>(row);
        cleaned.remove("__inserted_at__");
        cleaned.remove("__updated_at__");
        return cleaned;
    }

    private Object parseValue(String value) {
        if (value == null || value.equals("null")) {
            return null;
        }

        // Try to parse as number
        try {
            if (value.contains(".")) {
                return Double.parseDouble(value);
            } else {
                return Long.parseLong(value);
            }
        } catch (NumberFormatException e) {
            // Try to parse as boolean
            if ("true".equalsIgnoreCase(value)) {
                return true;
            } else if ("false".equalsIgnoreCase(value)) {
                return false;
            }
            // Return as string
            return value;
        }
    }

    // Management operations
    public void reset() {
        keyspaces.clear();
        tableSchemas.clear();
        tableColumns.clear();
        tablePrimaryKeys.clear();

        // Reinitialize system keyspaces
        keyspaces.put("system", new ConcurrentHashMap<>());
        keyspaces.put("system_schema", new ConcurrentHashMap<>());
        currentKeyspace = "system";

        logger.info("Reset all Cassandra data");
    }

    public Map<String, Map<String, List<Map<String, Object>>>> getKeyspaces() {
        return new HashMap<>(keyspaces);
    }

    public Map<String, String> getTableSchemas() {
        return new HashMap<>(tableSchemas);
    }

    public Set<String> getKeyspaceNames() {
        return new HashSet<>(keyspaces.keySet());
    }

    public Set<String> getTableNames(String keyspace) {
        Map<String, List<Map<String, Object>>> keyspaceData = keyspaces.get(keyspace);
        return keyspaceData != null ? new HashSet<>(keyspaceData.keySet()) : new HashSet<>();
    }

    public Map<String, String> getTableColumns(String keyspace, String table) {
        String tableKey = keyspace + "." + table;
        return new HashMap<>(tableColumns.getOrDefault(tableKey, new HashMap<>()));
    }

    public Set<String> getTablePrimaryKeys(String keyspace, String table) {
        String tableKey = keyspace + "." + table;
        return new HashSet<>(tablePrimaryKeys.getOrDefault(tableKey, new HashSet<>()));
    }

    // Statistics and monitoring
    public long getTableRowCount(String keyspace, String table) {
        return keyspaces.getOrDefault(keyspace, new HashMap<>())
                .getOrDefault(table, new ArrayList<>())
                .size();
    }

    public Map<String, Long> getKeyspaceTableCounts(String keyspace) {
        Map<String, Long> counts = new HashMap<>();
        Map<String, List<Map<String, Object>>> keyspaceData = keyspaces.get(keyspace);
        if (keyspaceData != null) {
            for (Map.Entry<String, List<Map<String, Object>>> entry : keyspaceData.entrySet()) {
                counts.put(entry.getKey(), (long) entry.getValue().size());
            }
        }
        return counts;
    }

    // Validation methods
    public boolean validateTableExists(String keyspace, String table) {
        return keyspaces.containsKey(keyspace) &&
                keyspaces.get(keyspace).containsKey(table);
    }

    public boolean validateKeyspaceExists(String keyspace) {
        return keyspaces.containsKey(keyspace);
    }

    public void validateRequiredColumns(String keyspace, String table, Map<String, Object> data) {
        String tableKey = keyspace + "." + table;
        Set<String> primaryKeys = tablePrimaryKeys.get(tableKey);

        if (primaryKeys != null) {
            for (String pk : primaryKeys) {
                if (!data.containsKey(pk) || data.get(pk) == null) {
                    throw new RuntimeException("Primary key '" + pk + "' is required for table " + tableKey);
                }
            }
        }
    }
}