package com.appsdeveloperblog.ws.emailnotification;

import com.appsdeveloperblog.ws.emailnotification.error.NotRetryableException;
import com.appsdeveloperblog.ws.emailnotification.error.RetryableException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfiguration {

    @Autowired
    Environment environment;

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, environment.getProperty("spring.kafka.bootstrap-servers"));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class); //cattura gli errori provocati dal deserializer e li gestisce in modo appropriato, evitando che l'applicazione si blocchi o si arresti in modo anomalo a causa di errori di deserializzazione.
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, JsonDeserializer.class);        //specifica che il deserializer per le chiavi dei messaggi Kafka è JsonDeserializer, che consente di deserializzare le chiavi dei messaggi in formato JSON.
        config.put(JsonDeserializer.TRUSTED_PACKAGES, environment.getProperty("spring.kafka.consumer.properties.spring.json.trusted.packages"));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, environment.getProperty("spring.kafka.consumer.group-id"));

        return new DefaultKafkaConsumerFactory<>(config);
    }


    @Bean // questo bean è necessario per poter utilizzare l'annotazione @KafkaListener.
         //  Il metodo consumerFactory() viene utilizzato per creare un'istanza di ConsumerFactory, che viene poi utilizzata per creare un'istanza di ConcurrentKafkaListenerContainerFactory.
         //  Quest'ultima è necessaria per poter utilizzare l'annotazione @KafkaListener e ricevere i messaggi dal topic Kafka.
    ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(ConsumerFactory<String, Object> consumerFactory, KafkaTemplate<String, Object> kafkaTemplate) {

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate)); //il DefaultErrorHandler è una classe fornita da Spring Kafka che gestisce gli errori durante la ricezione dei messaggi. In questo caso, viene configurato con un DeadLetterPublishingRecoverer, che consente di pubblicare i messaggi che causano errori su un topic di "dead letter" (un topic speciale utilizzato per memorizzare i messaggi che non possono essere elaborati correttamente).
        new FixedBackOff(5000, 3);
        errorHandler.addNotRetryableExceptions(NotRetryableException.class);
        errorHandler.addRetryableExceptions(RetryableException.class);

        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) { // questo bean è necessario per poter utilizzare il DeadLetterPublishingRecoverer, che viene utilizzato per pubblicare i messaggi che causano errori su un topic di "dead letter" (un topic speciale utilizzato per memorizzare i messaggi che non possono essere elaborati correttamente).
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    ProducerFactory<String, Object> producerFactory() { // questo bean è necessario per poter utilizzare il KafkaTemplate,
                                                        // che viene utilizzato per pubblicare i messaggi su un topic di "dead letter" in caso di errori durante la ricezione dei messaggi.

        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, environment.getProperty("spring.kafka.consumer.bootstrap-servers"));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        return new DefaultKafkaProducerFactory<>(config);
    }
}
