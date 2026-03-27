package com.chatflow.chatconsumer.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration
public class DataSourceConfig {

  @Bean
  public HikariDataSource hikariDataSource(DatabaseProperties properties) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(properties.getUrl());
    config.setUsername(properties.getUsername());
    config.setPassword(properties.getPassword());
    config.setMaximumPoolSize(properties.getMaximumPoolSize());
    config.setMinimumIdle(properties.getMinimumIdle());
    config.setConnectionTimeout(properties.getConnectionTimeoutMs());
    config.setIdleTimeout(properties.getIdleTimeoutMs());
    config.setInitializationFailTimeout(-1L);
    config.setPoolName("chatflow-consumer-v3-pool");
    return new HikariDataSource(config);
  }

  @Bean
  public JdbcTemplate jdbcTemplate(DataSource dataSource) {
    return new JdbcTemplate(dataSource);
  }
}
