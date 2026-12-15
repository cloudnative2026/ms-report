package com.cloudnative.ms_report.service;

import com.cloudnative.ms_report.config.KafkaConfig;
import com.cloudnative.ms_report.dto.OrderEventMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);
    private final OrderProjection projection;

    public OrderEventConsumer(OrderProjection projection) {
        this.projection = projection;
    }

    // Values arrive already deserialized; failures are retried and then sent to the DLT
    // by KafkaConfig's error handler.
    @KafkaListener(topics = KafkaConfig.SOURCE_TOPIC)
    public void consume(ConsumerRecord<String, OrderEventMessage> record) {
        projection.apply(record.value());
        log.info("Procesado {}-{}@{}", record.topic(), record.partition(), record.offset());
    }
}
