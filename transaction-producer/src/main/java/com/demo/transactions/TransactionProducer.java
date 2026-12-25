package com.demo.transactions;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

public class TransactionProducer {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "payment-transactions";

    private static final ObjectMapper OBJECT_MAPPER =
        new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    public static void main(String[] args) throws Exception {

        int transactionCount = args.length > 0
                ? Integer.parseInt(args[0])
                : 100;

        Properties properties = new Properties();

        properties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS
        );

        properties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        properties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

        List<Future<RecordMetadata>> results = new ArrayList<>();

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(properties)) {

            for (int i = 0; i < transactionCount; i++) {

                TransactionEvent event = createTransaction();

                String payload = OBJECT_MAPPER.writeValueAsString(event);

                // Account ID as key ensures events for the same
                // account are routed to the same Kafka partition.
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(
                                TOPIC,
                                event.accountId(),
                                payload
                        );

                Future<RecordMetadata> result = producer.send(
                        record,
                        (metadata, exception) -> {
                            if (exception != null) {
                                System.err.println(
                                        "Failed to publish transaction: "
                                                + event.transactionId()
                                                + " - " + exception.getMessage()
                                );
                            }
                        }
                );

                results.add(result);
            }

            producer.flush();

            int published = 0;

            for (Future<RecordMetadata> result : results) {

                RecordMetadata metadata = result.get();

                published++;

                System.out.printf(
                        "Published | Topic: %s | Partition: %d | Offset: %d%n",
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );
            }

            System.out.println();
            System.out.println(
                    "Successfully published " + published
                            + " transactions."
            );
        }
    }

    private static TransactionEvent createTransaction() {

        ThreadLocalRandom random = ThreadLocalRandom.current();

        String transactionId = "TXN-" + UUID.randomUUID();

        String accountId = String.format(
                "ACC-%03d",
                random.nextInt(1, 21)
        );

        BigDecimal amount = BigDecimal.valueOf(
                random.nextLong(100, 1_000_001),
                2
        );

        return new TransactionEvent(
                transactionId,
                accountId,
                amount,
                "USD",
                "COMPLETED",
                Instant.now()
        );
    }
}
