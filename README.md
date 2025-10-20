# 🧩Enhancements

## 📌**Add Schema Registry (Avro/JSON Schema).**

## 🧠 1. What Is a Schema Registry?

A **Schema Registry** is a central service that stores and enforces the structure (schema) of the data you send to Kafka topics.

It ensures producers and consumers **agree** on the message format — even if the data evolves over time.

- Commonly used with:
    - **Avro**
    - **JSON Schema**
    - **Protobuf**

For example:

```json
{
  "orderId": "12345",
  "product": "Laptop",
  "price": 85000.0,
  "status": "SHIPPED"
}

```

With a Schema Registry, this structure is versioned, validated, and stored — so that:

- Producers **can’t accidentally send malformed or missing fields**.
- Consumers **know the exact schema** even before receiving a message.

---

## 🎯 2. Why You Need It (Benefits)

| Benefit | Description |
| --- | --- |
| ✅ **Data Consistency** | Prevents producers from sending invalid messages. |
| 🔄 **Schema Evolution** | Allows forward/backward compatibility when schemas change (add new fields safely). |
| 🧩 **Typed Messages** | Moves away from plain strings → structured Avro/JSON objects. |
| 🔐 **Central Governance** | Schema Registry provides a single source of truth for all message definitions. |
| ⚙️ **Tooling Support** | Works seamlessly with Confluent Control Center, Kafka Connect, ksqlDB, etc. |
| 💡 **Developer Productivity** | You get compile-time validation, better IDE hints, and fewer serialization bugs. |

In short — Schema Registry turns Kafka messages into **versioned, type-safe contracts** between microservices.

---

## 🏗️ 3. How to Integrate Schema Registry in Your Setup

You’ll need to:

1. Add Schema Registry to **Docker Compose**
2. Use **Avro Serializer/Deserializer (SerDes)** in Spring Boot
3. Define schemas (using `.avsc` or JSON Schema)
4. Update producer & consumer code

---

### 🧩 Step 1:  **Download Schema Registry Manually (Standalone)**

If you don’t want the full Confluent Platform:

1. Go to Confluent downloads: https://www.confluent.io/download/
2. Download the **Confluent Community tar/zip**. Extract it.
3. Navigate into the folder and run:

```bash
bin/schema-registry-start etc/schema-registry/schema-registry.properties
```

This will run Schema Registry **without using Homebrew**.

---

## **Important Notes**

- Schema Registry **needs Kafka running** at `localhost:9092`.
- The config file must have:

```
listeners=http://0.0.0.0:8081
kafkastore.bootstrap.servers=PLAINTEXT://localhost:9092
```

- After starting, verify:

```bash
curl http://localhost:8081/subjects
```

If you see `[]`, it’s running correctly.

---

### 🧩 Step 2:    Avro Schema: `OrderEvent.avsc`

**Location:** `producer/src/main/resources/avro/OrderEvent.avsc`

```json
 {
   "type": "record",
   "namespace": "com.yog.test.kafakaproducer.model",
   "name": "OrderEvent",
   "fields": [
     { "name": "orderId", "type": "string" },
     { "name": "customerName", "type": "string" },
     { "name": "product", "type": "string" },
     { "name": "quantity", "type": "int" },
     { "name": "price", "type": "double" },
     { "name": "status", "type": "string" },
     { "name": "address", "type": "string" },
     { "name": "timestamp", "type": "string" }
   ]
 }
```

---

### 🧩 Step 3: Maven Dependencies

**Add in both Producer & Consumer `pom.xml`:**

```xml
<dependencies>
    <!-- Spring Boot Web -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>

    <!-- Spring Kafka -->
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>

    <!-- Confluent Kafka Avro Serializer -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>7.6.0</version>
    </dependency>

    <!-- Test -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-test</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>

<!-- Avro Maven Plugin to generate Java classes from .avsc -->
<build>
  <plugins>
    <plugin>
      <groupId>org.apache.avro</groupId>
      <artifactId>avro-maven-plugin</artifactId>
      <version>1.11.3</version>
      <executions>
        <execution>
          <phase>generate-sources</phase>
          <goals><goal>schema</goal></goals>
          <configuration>
            <sourceDirectory>${project.basedir}/src/main/resources/avro</sourceDirectory>
            <outputDirectory>${project.basedir}/src/main/java</outputDirectory>
          </configuration>
        </execution>
      </executions>
    </plugin>
  </plugins>
</build>
<repositories>
        <repository>
            <id>confluent</id>
            <url>https://packages.confluent.io/maven/</url>
        </repository>
    </repositories>

```

Run:

```bash
mvn clean compile
```

This generates `OrderEvent.java` in your Java package.

---

### ⚙️ Step 4: Configure Producer (application.properties)

```
spring.kafka.properties.schema.registry.url=http://localhost:8081
spring.kafka.producer.value-serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer

```

---

### 🧩 Step 5: Producer Service: `KafkaProducerService.java`

```java
package com.yog.test.kafakaproducer.service;

import com.yog.test.kafakaproducer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/*
 * KafkaProducerService: sends OrderEvent Avro objects to Kafka topics.
 */
@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    // Use KafkaTemplate<String, OrderEvent> to send keyed Avro objects
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topic.new-orders}")
    private String newOrdersTopic;

    @Value("${app.kafka.topic.processing-updates}")
    private String processingUpdatesTopic;

    @Value("${app.kafka.topic.shipped-orders}")
    private String shippedOrdersTopic;

    // Constructor injection for KafkaTemplate (preferred for testability)
    public KafkaProducerService(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // Send a new order event (keyed by orderId)
    public void sendNewOrderEvent(OrderEvent order) {
        // Log for observability. KafkaProducer send is asynchronous by default.
        log.info("Producing New Order event: {}", order);
        kafkaTemplate.send(newOrdersTopic, order.getOrderId().toString(), order);
    }

    // Send a processing-update event for same order
    public void sendProcessingUpdateEvent(OrderEvent order) {
        log.info("Producing Processing Update event: {}", order);
        kafkaTemplate.send(processingUpdatesTopic, order.getOrderId().toString(), order);
    }

    // Send a shipped-order event
    public void sendShippedOrderEvent(OrderEvent order) {
        log.info("Producing Shipped Order event: {}", order);
        kafkaTemplate.send(shippedOrdersTopic, order.getOrderId().toString(), order);
    }
}

```

---

### 🧩 Step 6: Producer REST Controller: `EventController.java`

```java
package com.yog.test.kafakaproducer.controller;

import com.yog.test.kafakaproducer.model.OrderEvent;
import com.yog.test.kafakaproducer.service.KafkaProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/*
 * EventController: Exposes endpoints that accept JSON bodies conforming to OrderEvent.
 * The controller delegates to KafkaProducerService to publish Avro-serialized events.
 */
@RestController
@RequestMapping("/api/events")
public class EventController {

    private final KafkaProducerService producerService;

    public EventController(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    // POST /api/events/publish-new-order
    // Accepts JSON -> deserialized by Spring into generated OrderEvent class
    @PostMapping("/publish-new-order")
    public ResponseEntity<String> publishNewOrder(@RequestBody OrderEvent order) {
        producerService.sendNewOrderEvent(order); // publish to new_orders_topic
        return ResponseEntity.ok("New Order event published for Order ID: " + order.getOrderId());
    }

    // POST /api/events/publish-update
    @PostMapping("/publish-update")
    public ResponseEntity<String> publishUpdate(@RequestBody OrderEvent order) {
        producerService.sendProcessingUpdateEvent(order);
        return ResponseEntity.ok("Update event published for Order ID: " + order.getOrderId());
    }

    // POST /api/events/publish-shipped
    @PostMapping("/publish-shipped")
    public ResponseEntity<String> publishShipped(@RequestBody OrderEvent order) {
        producerService.sendShippedOrderEvent(order);
        return ResponseEntity.ok("Shipped event published for Order ID: " + order.getOrderId());
    }
}

```

---

### 🧠 Step 6: Configure Consumer

```
spring.kafka.consumer.value-deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer
spring.kafka.properties.specific.avro.reader=true

```

---

### 🧩 Step 7: Consumer Service: `KafkaConsumerService.java`

```java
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

```

---

### 🧩 Step 7:REST API Example Calls (with Avro JSON)

```bash
curl -X POST http://localhost:9984/api/events/publish-new-order \
-H "Content-Type: application/json" \
-d '{
    "orderId":"101",
    "customerName":"Yog",
    "product":"Laptop",
    "quantity":2,
    "price":85000.0,
    "status":"NEW",
    "address":"Bangalore, India",
    "timestamp":"2025-10-20T20:30:00Z"
}'

```

Similarly for `/publish-update` and `/publish-shipped`.

---

# 📝 Handling Avro SpecificRecord Deserialization in Kafka Consumer

When using **Avro with Kafka**, consumers often face the following error:

```
Could not find class com.yog.test.kafkaproducer.model.OrderEvent specified in writer's schema whilst finding reader's schema for a SpecificRecord

```

This happens when the consumer cannot locate the **exact class used by the producer** when writing messages.

There are **two main solutions**:

---

## **Option 1: Use the Same Class Package as Producer**

**Problem:** Avro SpecificRecord deserialization depends on the **fully qualified class name** (`package + class`).

If the consumer has the same `OrderEvent` class but in a different package, deserialization fails.

**Solution:** Make the consumer class identical to the producer class.

### Steps:

1. Copy the producer’s generated Avro class:

    ```
    src/main/java/com/yog/test/kafkaproducer/model/OrderEvent.java
    
    ```

2. Paste it into the consumer project **under the same package**:

    ```
    src/main/java/com/yog/test/kafkaproducer/model/OrderEvent.java
    
    ```

3. Update the Kafka listener to use the copied class:

    ```java
    @KafkaListener(topics = "new_orders_topic", groupId = "order_processor_group")
    public void listenNewOrders(com.yog.test.kafkaproducer.model.OrderEvent orderEvent) {
        System.out.println("Received order: " + orderEvent);
    }
    
    ```

4. Ensure application.properties has:

    ```
    spring.kafka.consumer.properties.specific.avro.reader=true
    
    ```


✅ **Benefit:** Works seamlessly with SpecificRecord, no runtime conversion needed.

⚠️ **Limitation:** Both producer and consumer must share the same class/package.

---

## **Option 2: Use GenericRecord in Consumer**

If you cannot share the exact class/package between producer and consumer, use **GenericRecord**.

### Steps:

1. Update the Kafka listener to accept `GenericRecord`:

    ```java
    @KafkaListener(topics = "new_orders_topic", groupId = "order_processor_group")
    public void listenNewOrders(GenericRecord record) {
        System.out.println("Received record: " + record);
    }
    
    ```

2. Map fields manually to your local `OrderEvent` model:

    ```java
    OrderEvent order = new OrderEvent(
        record.get("orderId").toString(),
        record.get("customerName").toString(),
        record.get("product").toString(),
        (Integer) record.get("quantity"),
        (Double) record.get("price"),
        record.get("status").toString(),
        record.get("address").toString(),
        record.get("timestamp").toString()
    );
    
    ```

3. Update application.properties:

    ```
    spring.kafka.consumer.properties.specific.avro.reader=false
    
    ```


✅ **Benefit:** No dependency on producer’s class/package. Flexible across projects.

⚠️ **Limitation:** Manual mapping of fields is required, slightly more boilerplate.

---

### **Summary Table**

| Approach | Requires Shared Class | Automatic Deserialization | Flexibility |
| --- | --- | --- | --- |
| Same Package | ✅ Yes | ✅ Yes | ❌ Low (must share class/package) |
| GenericRecord | ❌ No | ❌ No (manual mapping needed) | ✅ High |

---

# 🔑 Advantages Now

- Strongly typed messages via **Avro**
- Central **Schema Registry** ensures producer & consumer consistency
- Schema evolution supported — add new fields safely
- Logs show structured events for all topics

---

## 📘 4. Summary: What You Gain

| Without Schema Registry | With Schema Registry |
| --- | --- |
| String-based messages | Typed Avro/JSON models |
| Risk of breaking consumers | Backward-compatible schema evolution |
| Manual data parsing | Auto serialization/deserialization |
| Hard to govern formats | Centralized versioned registry |
| Good for simple PoC | Great for production systems |

---