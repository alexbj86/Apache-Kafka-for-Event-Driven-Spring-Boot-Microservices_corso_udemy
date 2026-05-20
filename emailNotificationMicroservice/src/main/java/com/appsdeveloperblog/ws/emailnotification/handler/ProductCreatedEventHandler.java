package com.appsdeveloperblog.ws.emailnotification.handler;

import com.appsdeveloperblog.ws.core.ProductCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = "product-create-events-topic")
public class ProductCreatedEventHandler {

    Logger LOOGER = LoggerFactory.getLogger(ProductCreatedEventHandler.class);

    @KafkaHandler // utilizzare se viene annotata la classe con KafkaListener. Questo metodo sarà invocato quando riceverà un messaggio del tipo ProductCreatedEvent
    public void handle(ProductCreatedEvent productCreatedEvent) {

        LOOGER.info("Received a new event: " + productCreatedEvent.getTitle());
    }
}
