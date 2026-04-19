package com.example.ms3_simple.service;

import com.example.ms3_simple.entity.Order;
import com.example.ms3_simple.repository.OrderRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    private final OrderRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();

    public OrderConsumer(OrderRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = "flat-file-records", groupId = "group1")
    public void consume(String message) {

        try {
            System.out.println("Received: " + message);

            // Parse JSON
            JsonNode node = mapper.readTree(message);
            String record = node.get("record").asText();

            // Example: order1,100
            String[] parts = record.split(",");

            Order order = new Order();
            order.setName(parts[0]);
            order.setAmount(Integer.parseInt(parts[1]));

            repository.save(order);

            System.out.println("Saved to RDS ✅");

        } catch (Exception e) {
            System.out.println("Error: " + e.getMessage());
        }
    }
}