package com.banking.accountservice.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
public class AccountInternalApiKeyValidator {

    @Value("${internal.api-key:}")
    private String configuredApiKey;

    public void validate(String suppliedApiKey) {
        if (configuredApiKey == null || configuredApiKey.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Internal API key is not configured on the account service"
            );
        }

        if (suppliedApiKey == null || suppliedApiKey.isBlank()
                || !MessageDigest.isEqual(
                        configuredApiKey.getBytes(StandardCharsets.UTF_8),
                        suppliedApiKey.getBytes(StandardCharsets.UTF_8))) {
            throw new ResponseStatusException(
                    HttpStatus.FORBIDDEN,
                    "A valid internal API key is required"
            );
        }
    }
}
