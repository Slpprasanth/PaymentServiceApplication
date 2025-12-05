package com.example.demo.inventoryservice.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.*;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import java.util.HashMap; import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConfig {
  @Bean public ConsumerFactory<String,Object> consumerFactory(){
    JsonDeserializer<Object> des = new JsonDeserializer<>(Object.class);
    des.addTrustedPackages("*");
    Map<String,Object> props = new HashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
    props.put(ConsumerConfig.GROUP_ID_CONFIG,"payment-group");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,des);
    return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), des);
  }
  @Bean public ConcurrentKafkaListenerContainerFactory<String,Object> kafkaListenerContainerFactory(){
    var f = new ConcurrentKafkaListenerContainerFactory<String,Object>();
    f.setConsumerFactory(consumerFactory());
    return f;
  }

  @Bean public ProducerFactory<String,Object> producerFactory(){
    Map<String,Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,JsonSerializer.class);
    return new DefaultKafkaProducerFactory<>(props);
  }
  @Bean public KafkaTemplate<String,Object> kafkaTemplate(){ return new KafkaTemplate<>(producerFactory()); }
}

