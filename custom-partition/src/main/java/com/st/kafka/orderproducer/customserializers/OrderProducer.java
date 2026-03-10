package com.st.kafka.orderproducer.customserializers;

import com.st.kafka.orderproducer.customserializers.partitioners.VIPartitioner;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.record.CompressionType;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.Properties;

public class OrderProducer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Required properties
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, OrderSerializer.class.getName());
        props.setProperty(ProducerConfig.PARTITIONER_CLASS_CONFIG, VIPartitioner.class.getName());
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        // allowed values 0, 1 and all, the producer will get messages after how many partitioners
        // successfully receive the message before producer get the success message
        // 0 means, the producer will not wait for a successfully send , send and forget, chance of missing data  if kafka is down
        // 1 means, once the leader replica fully receives a message
        // all means, all replica set

//        props.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, "");
        // Producer will buffer the message before sending, default 256 MB

//        props.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "");
        // Possible values: snappy (less cpu), gzip (network bandwidth) , lz4

//        props.setProperty(ProducerConfig.RETRIES_CONFIG, "3");
//        props.setProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "200"); // Default 100 ms

//        props.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "1023455"); // wrt to memory default 16KB

//        props.setProperty(ProducerConfig.LINGER_MS_CONFIG, "200"); // Producer will wait 200ms before hand overing the message or Batch message to a sender thread
//        props.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "200"); // waiting Response time from a btoker else time out exceptio

//        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        KafkaProducer<String, Order> producer =  new KafkaProducer<>(props);
        Order order = new Order();
        order.setCustomerName("Sid");
        order.setProduct("Laptop");
        order.setQuantity(5);
        ProducerRecord<String, Order> record = new ProducerRecord("OrderPartitionedTopic", order.getCustomerName(), order);

        try {
            producer.send(record);
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }

    }
}
