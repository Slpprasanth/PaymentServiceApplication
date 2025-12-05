package com.example.demo.inventoryservice.consumer;



import com.example.demo.inventoryservice.dto.InventoryUpdatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class InventoryUpdatedConsumer {
  private final KafkaTemplate<String,Object> kafkaTemplate;
  public InventoryUpdatedConsumer(KafkaTemplate<String,Object> kafkaTemplate){ this.kafkaTemplate = kafkaTemplate; }

  @KafkaListener(topics = "${kafka.topics.inventory-updated}", groupId = "payment-group", containerFactory = "kafkaListenerContainerFactory")
  public void consume(Object obj){
    try {
      com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
      InventoryUpdatedEvent event = mapper.convertValue(obj, InventoryUpdatedEvent.class);
      System.out.println("PaymentService received inventory-updated: " + event.getOrderId() + " success=" + event.isSuccess());
      if (!event.isSuccess()) {
        kafkaTemplate.send("${kafka.topics.payment-failed}", event.getOrderId().toString(), "Inventory failed: " + event.getReason());
        return;
      }
      boolean paid = Math.random() < 0.9; // simulate 90% success
      if (paid) {
        kafkaTemplate.send("${kafka.topics.payment-success}", event.getOrderId().toString(), "Payment successful for order " + event.getOrderId());
        System.out.println("Payment success for order " + event.getOrderId());
      } else {
        kafkaTemplate.send("${kafka.topics.payment-failed}", event.getOrderId().toString(), "Payment processing failed for order " + event.getOrderId());
        System.out.println("Payment failed for order " + event.getOrderId());
      }
    } catch(Exception ex){
      ex.printStackTrace();
    }
  }
}

