package com.abc.process.mining.journey.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;

import java.util.*;

/**
 * Spring configuration for Kafka consumers.
 *
 * <p>This class defines the consumer properties, factory beans,
 * and Kafka listener container factory used by the application.</p>
 */
@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);
    /** Kafka bootstrap servers (comma-separated list). */
    @Value("${stitch.kafka.bootstrapServers}")
    private String bootstrap;

    /** Kafka consumer group ID. */
    @Value("${stitch.kafka.groupId}")
    private String groupId;

    /** Kafka listener concurrency (number of consumer threads). */
    @Value("${stitch.kafka.concurrency}")
    private int concurrency;

    /**
     * Defines the Kafka consumer properties map.
     *
     * @return map of Kafka consumer configuration properties
     */
    @Bean
    public Map<String, Object> consumerProps() {
        log.info("prepare consumer properties...");
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }

    /**
     * Creates the Kafka {@link ConsumerFactory}.
     *
     * @return {@link ConsumerFactory} for String key-value messages
     */
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        log.info("consumer factory initializing...");
        return new DefaultKafkaConsumerFactory<>(consumerProps());
    }

    /**
     * Creates a {@link ConcurrentKafkaListenerContainerFactory} configured
     * with manual acknowledgments and concurrency.
     *
     * @return configured Kafka listener container factory
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        log.info("consumer listener factory initializing...");
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties()
                .setAckMode(org.springframework.kafka.listener.ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setConcurrency(concurrency);
        return factory;
    }
}