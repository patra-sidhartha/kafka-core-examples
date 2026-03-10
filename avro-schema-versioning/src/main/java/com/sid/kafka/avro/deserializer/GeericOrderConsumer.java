package com.sid.kafka.avro.deserializer;

import com.sid.kafka.avro.Order;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class GeericOrderConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.setProperty("schema.registry.url", "http://localhost:8081");
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "OrderGroup");
        props.setProperty("specific.avro.reader", "true"); // Later we use generic type

        KafkaConsumer<String, GenericRecord>  consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("OrderAvroGRTopic"));

        // In realtime, we will put the below as while and keep the close in finally block
        ConsumerRecords<String, GenericRecord> records = consumer.poll(Duration.ofSeconds(20));
        // Poll in background check the partition rebalanced and heart beat check
        for(ConsumerRecord<String, GenericRecord> record: records) {
            GenericRecord order = record.value();
            System.out.println("Customer Name: " + record.key());
            System.out.println("Order Information: " + order.get("product") + ":" + order.get("quantity"));
        }
        consumer.close();
    }
}
