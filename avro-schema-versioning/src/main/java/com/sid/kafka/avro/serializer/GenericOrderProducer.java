package com.sid.kafka.avro.serializer;

import com.sid.kafka.avro.Order;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class GenericOrderProducer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Required properties
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.setProperty("schema.registry.url", "http://localhost:8081");
        // It will automatically push the schema to schema registry
        // In Schem registry we define rules so that when producer break it format, it will through error

        KafkaProducer<String, GenericRecord> producer =  new KafkaProducer<>(props);
        String schemaStr = "{\n" +
                "    \"namespace\": \"com.sid.kafka.avro\",\n" +
                "    \"type\": \"record\",\n" +
                "    \"name\": \"Order\",\n" +
                "    \"fields\": [\n" +
                "        {\"name\": \"customerName\", \"type\": \"string\"},\n" +
                "        {\"name\": \"product\", \"type\": \"string\"},\n" +
                "        {\"name\": \"quantity\", \"type\": \"int\"}\n" +
                "    ]\n" +
                "}";
        Schema schema = new Schema.Parser().parse(schemaStr);

        GenericRecord order = new GenericData.Record(schema);
        order.put("customerName", "Sid1234");
        order.put("product", "Mac");
        order.put("quantity", 100);

        ProducerRecord<String, GenericRecord> record = new ProducerRecord("OrderAvroGRTopic", order.get("customerName").toString(), order);

        try {
            producer.send(record);
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }

    }
}
