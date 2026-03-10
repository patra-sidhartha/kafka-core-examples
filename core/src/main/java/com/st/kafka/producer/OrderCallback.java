package com.st.kafka.producer;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.RecordMetadata;

public class OrderCallback implements Callback {

    @Override
    public void onCompletion(RecordMetadata recordMetadata, Exception exe) {
        System.out.println(recordMetadata.partition());
        System.out.println(recordMetadata.offset());
        System.out.println("Message Sent Successfully");
        if(null != exe) {
            exe.printStackTrace();
        }
    }
}
