package com.appsdeveloperblog.ws.emailnotification.handler;

import com.appsdeveloperblog.ws.core.ProductCreatedEvent;
import com.appsdeveloperblog.ws.emailnotification.error.NotRetryableException;
import com.appsdeveloperblog.ws.emailnotification.error.RetryableException;
import com.appsdeveloperblog.ws.emailnotification.io.ProcessedEventEntity;
import com.appsdeveloperblog.ws.emailnotification.io.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

import java.util.Objects;

@Component
@KafkaListener(topics = "product-create-events-topic")
public class ProductCreatedEventHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(ProductCreatedEventHandler.class);
    private RestTemplate restTemplate;
    private ProcessedEventRepository processedEventRepository;

    public ProductCreatedEventHandler(RestTemplate restTemplate, ProcessedEventRepository processedEventRepository) {
        this.restTemplate = restTemplate;
        this.processedEventRepository = processedEventRepository;
    }

    @KafkaHandler // utilizzare se viene annotata la classe con KafkaListener. Questo metodo sarà invocato quando riceverà un messaggio del tipo ProductCreatedEvent
    @Transactional
    public void handle(@Payload ProductCreatedEvent productCreatedEvent,
                       @Header("messageId") String messageId,
                       @Header(KafkaHeaders.RECEIVED_KEY) String messageKey) {
        LOGGER.info("Received a new event: " + productCreatedEvent.getTitle());

        ProcessedEventEntity existingRecord = processedEventRepository.findProcessedEventByMessageId(messageId);

        if(Objects.nonNull(existingRecord)){
            LOGGER.info("Found existing record: " + existingRecord);
            return;
        }

        try {
            ResponseEntity<String> response = restTemplate.exchange("http://localhost:8082", HttpMethod.GET, null, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                LOGGER.info("Received response from remote service: " +  response.getBody());
            }
        }catch (ResourceAccessException e){
            LOGGER.error(e.getMessage());
            throw new RetryableException(e);
        } catch (Exception e){
            LOGGER.error(e.getMessage());
            throw new NotRetryableException(e);
        }

        try {
            ProcessedEventEntity processedEventEntity = new ProcessedEventEntity(messageId, productCreatedEvent.getProductId());
            processedEventRepository.save(processedEventEntity);
        }catch (DataIntegrityViolationException ex) {
            throw new NotRetryableException(ex);
        }

    }
}
