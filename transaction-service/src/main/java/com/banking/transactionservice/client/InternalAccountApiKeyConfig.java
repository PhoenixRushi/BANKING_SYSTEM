package com.banking.transactionservice.client;

import feign.RequestInterceptor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class InternalAccountApiKeyConfig {

    @Bean
    public RequestInterceptor internalAccountApiKeyInterceptor(
            @Value("${internal.api-key:}") String internalApiKey) {
        return requestTemplate -> {
            if (internalApiKey == null || internalApiKey.isBlank()) {
                throw new IllegalStateException(
                        "INTERNAL_API_KEY must be configured for transaction-to-account calls");
            }
            requestTemplate.header("X-Internal-API-Key", internalApiKey);
        };
    }
}
