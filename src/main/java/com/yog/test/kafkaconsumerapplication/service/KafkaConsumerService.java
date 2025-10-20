package com.yog.test.kafkaconsumerapplication.service;

import com.yog.test.kafakaproducer.model.OrderEvent;
import com.yog.test.kafkaconsumerapplication.model.OrderEventConsumer;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/*
 * KafkaConsumerService: listens to Avro-based OrderEvent messages and processes them.
 */
@Component
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    // Listener for new orders topic. Receives OrderEvent (specific Avro class)
    @KafkaListener(topics = "${app.kafka.topic.new-orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void listenNewOrders(GenericRecord record) {
        // INFO: new order arrived — business logic could persist to DB, call other services, etc.

        // NOTE : if u dont want to use producer package on avro file to gnerate model use GenericRecord and map
        // it with consumer avro object more flexible on design

        // HERE i named OrderEventConsumer for consumer generated avro class and
        // OrderEvent from producer package to show both cases in single code
        OrderEventConsumer order = new OrderEventConsumer(
            record.get("orderId").toString(),
                    record.get("customerName").toString(),
                    record.get("product").toString(),
                    (Integer) record.get("quantity"),
                    (Double) record.get("price"),
                    record.get("status").toString(),
                    record.get("address").toString(),
                    record.get("timestamp").toString()
        );

        log.info("CONSUMED [New Orders]: {}", order);
    }

    // Listener for processing updates
    @KafkaListener(topics = "${app.kafka.topic.processing-updates}", groupId = "${spring.kafka.consumer.group-id}")
    public void listenProcessingUpdates(OrderEvent order) {
        // WARN: process state changes
        log.warn("CONSUMED [Processing Updates]: {}", order);
    }

    // Listener for shipped orders
    @KafkaListener(topics = "${app.kafka.topic.shipped-orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void listenShippedOrders(OrderEvent order) {
        // ERROR: shipped events logged at error level for demo (not necessarily an error)
        log.error("CONSUMED [Shipped Orders]: {}", order);
    }
}
