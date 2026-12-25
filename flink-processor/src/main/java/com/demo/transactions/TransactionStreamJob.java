package com.demo.transactions;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class TransactionStreamJob {

    private static final String KAFKA_BOOTSTRAP_SERVERS = "kafka:29092";
    private static final String KAFKA_TOPIC = "payment-transactions";
    private static final String CONSUMER_GROUP = "transaction-stream-processor";

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(2);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(KAFKA_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> rawTransactions = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Payment Transactions Kafka Source"
        );

        DataStream<TransactionEvent> transactions = rawTransactions
                .map(new TransactionJsonDeserializer())
                .returns(TransactionEvent.class)
                .name("Transaction JSON Deserialization");

        transactions
                .print()
                .name("Transaction Event Output");

        env.execute("Payment Transaction Stream Processor");
    }
}
