package com.st.kafka.streamsdemo;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class DataFlowStreamWithMap {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-data-flow");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> stream = builder.stream("streams-dataflow-input");

        // Processing Logic
//        stream.foreach((key, value) -> System.out.println("Key: " + key + " Value: " + value));
//        stream.to("streams-dataflow-output");

        stream.foreach((key, value) -> System.out.println("Key: " + key + " Value: " + value));
        stream.filter((key, value) -> value.contains("token"))
                // .mapValues(value -> value.toUpperCase())
                // .map((key, value) -> new KeyValue<>(key, value.toUpperCase()))
                // .map((key, value) -> new KeyValue<>(value, value.toUpperCase()))
                .map((key, value) -> KeyValue.pair(key, value.toUpperCase()))

                .to("streams-dataflow-output");

        Topology topology = builder.build();
        System.out.println(topology.describe());

        KafkaStreams kafkaStreams = new KafkaStreams(topology, props);
        kafkaStreams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(kafkaStreams::close));

    }
}
