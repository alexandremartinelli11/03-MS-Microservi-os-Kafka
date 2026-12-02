package br.edu.sensato.technical;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@SpringBootApplication
@EnableScheduling
public class TechnicalApplication {

    public static void main(String[] args) {
        SpringApplication.run(TechnicalApplication.class, args);
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        var errorHandler = new DefaultErrorHandler(new FixedBackOff(1_000, FixedBackOff.UNLIMITED_ATTEMPTS));
        errorHandler.addNotRetryableExceptions(JacksonException.class);
        return errorHandler;
    }
}
