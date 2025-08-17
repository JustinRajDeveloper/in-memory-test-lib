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
    
    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all PostgreSQL data");
    }
}
