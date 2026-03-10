package com.sid.kafka.avro.serializer;

import com.sid.kafka.avro.Order;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.Properties;

public class OrderProducer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Required properties
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.setProperty("schema.registry.url", "http://localhost:8081");
        // It will automatically push the schema to schema registry

        KafkaProducer<String, Order> producer =  new KafkaProducer<>(props);
        Order order = new Order("Sid12", "Laptop", 3);
//        order.setCustomerName("Sid12");
//        order.setProduct("Laptop");
//        order.setQuantity(5);
        ProducerRecord<String, Order> record = new ProducerRecord("OrderAvroTopic", order.getCustomerName().toString(), order);

        try {
            producer.send(record);
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }

    }
}
