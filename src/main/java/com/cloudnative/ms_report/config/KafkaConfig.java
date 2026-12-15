package com.cloudnative.ms_report.config;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConfig {
    public static final String SOURCE_TOPIC = "orders.events";
    public static final String DEAD_LETTER_TOPIC = "orders.events.ms-report.DLT";
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name(DEAD_LETTER_TOPIC).partitions(3).replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    // 3 retries one second apart, then the original record goes to the DLT with the error
    // headers (exception, stack trace, original topic/partition/offset/timestamp, consumer group).
    // Malformed messages will never succeed, so they skip the retries.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaProperties properties) {
        var recoverer = new DeadLetterPublishingRecoverer(deadLetterTemplate(properties),
                (record, exception) -> new TopicPartition(DEAD_LETTER_TOPIC, record.partition()));
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                log.warn("Reintento {} de {}-{}@{} (clave {}): {}", deliveryAttempt, record.topic(),
                        record.partition(), record.offset(), record.key(), cause(ex));
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                log.error("Enviado a {} : {}-{}@{} (clave {}) por {}", DEAD_LETTER_TOPIC, record.topic(),
                        record.partition(), record.offset(), record.key(), cause(ex));
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
                log.error("No se pudo enviar a {} : {}-{}@{} (clave {})", DEAD_LETTER_TOPIC, record.topic(),
                        record.partition(), record.offset(), record.key(), failure);
            }
        });
        return handler;
    }

    // The listener wraps failures; the root cause is what explains them.
    private static String cause(Exception ex) {
        return NestedExceptionUtils.getMostSpecificCause(ex).toString();
    }

    // Malformed records reach the DLT as the original raw bytes (ErrorHandlingDeserializer);
    // records that failed in processing carry the deserialized DTO, written back as JSON.
    // Uses Boot's producer properties, so acks=all and idempotence apply.
    private static KafkaTemplate<String, Object> deadLetterTemplate(KafkaProperties properties) {
        Map<Class<?>, Serializer<?>> serializers = new LinkedHashMap<>();
        serializers.put(byte[].class, new ByteArraySerializer());
        serializers.put(Object.class, new JacksonJsonSerializer<>().noTypeInfo());
        var factory = new DefaultKafkaProducerFactory<String, Object>(properties.buildProducerProperties(),
                new StringSerializer(), new DelegatingByTypeSerializer(serializers, true));
        return new KafkaTemplate<>(factory);
    }
}
