package com.st.kafka.transactioal.orderproducer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class TransactionalOrderProducer {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
        props.setProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-producer-1");
//        props.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "1000"); // The time transaction wait for response

        KafkaProducer<String, Integer> producer =  new KafkaProducer<>(props);
        producer.initTransactions(); // Will get a producer Id ad epoch time
        ProducerRecord record1 = new ProducerRecord("OrderTopic", "Mac Book Pro", 11);
        ProducerRecord record2 = new ProducerRecord("OrderTopic", "Dell", 20);

        try {
//            producer.send(record, new OrderCallback());
    // Don't use call back with transaction, For Failure we have to call abort transaction
            producer.beginTransaction();;
            producer.send(record1);
            producer.send(record2);
            producer.commitTransaction();
        } catch (Exception e) {
            producer.abortTransaction();
            e.printStackTrace();
        } finally {
            producer.close();
        }

    }
}
