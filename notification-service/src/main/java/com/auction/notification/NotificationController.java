package com.auction.notification;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
public class NotificationController {

    private final JdbcTemplate jdbcTemplate;

    public NotificationController(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("service", "notification-service", "status", "ok");
    }

    @GetMapping("/notifications")
    public List<Map<String, Object>> listNotifications() {
        return jdbcTemplate.queryForList("SELECT * FROM notifications ORDER BY id DESC");
    }
}
