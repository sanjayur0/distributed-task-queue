package com.sanjay.taskqueue.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.SQLException;

public final class Database {

    private static final String URL = System.getenv().getOrDefault(
            "DB_URL",
            "jdbc:postgresql://localhost:5432/taskqueue"
    );

    private static final String USER = System.getenv().getOrDefault(
            "DB_USER",
            "postgres"
    );

    private static final String PASSWORD = System.getenv("DB_PASSWORD");

    private static volatile HikariDataSource dataSource;

    private Database() {
    }

    private static HikariDataSource dataSource() {
        HikariDataSource ds = dataSource;

        if (ds == null) {
            synchronized (Database.class) {
                ds = dataSource;

                if (ds == null) {
                    if (PASSWORD == null || PASSWORD.isBlank()) {
                        throw new IllegalStateException(
                                "DB_PASSWORD environment variable is not set"
                        );
                    }

                    HikariConfig config = new HikariConfig();
                    config.setJdbcUrl(URL);
                    config.setUsername(USER);
                    config.setPassword(PASSWORD);
                    config.setPoolName("taskqueue-pool");
                    config.setMaximumPoolSize(10);
                    config.setMinimumIdle(2);
                    config.setConnectionTimeout(10_000);

                    ds = new HikariDataSource(config);
                    dataSource = ds;
                }
            }
        }

        return ds;
    }

    public static Connection getConnection() throws SQLException {
        return dataSource().getConnection();
    }

    public static void close() {
        HikariDataSource ds = dataSource;

        if (ds != null) {
            ds.close();
            dataSource = null;
        }
    }
}
