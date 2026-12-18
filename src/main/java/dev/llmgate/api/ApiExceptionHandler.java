package dev.llmgate.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebInputException;

import dev.llmgate.api.dto.ErrorResponse;
import dev.llmgate.access.AccessException;
import dev.llmgate.provider.ProviderException;

/** Turns every failure into OpenAI's error JSON, so client SDKs raise their normal exceptions. */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(WebExchangeBindException.class)
    ResponseEntity<ErrorResponse> validation(WebExchangeBindException e) {
        String message = e.getFieldErrors().stream()
                .map(f -> f.getField() + " " + f.getDefaultMessage())
                .reduce((a, b) -> a + "; " + b)
                .orElse("Invalid request");
        return ResponseEntity.badRequest().body(ErrorResponse.of(message, "invalid_request_error", null));
    }

    @ExceptionHandler(ServerWebInputException.class)
    ResponseEntity<ErrorResponse> badInput(ServerWebInputException e) {
        return ResponseEntity.badRequest()
                .body(ErrorResponse.of("Could not parse request body: " + e.getReason(), "invalid_request_error", null));
    }

    /** Rate limit or budget: the client is told how long to wait, in the headers OpenAI SDKs read. */
    @ExceptionHandler(AccessException.class)
    ResponseEntity<ErrorResponse> access(AccessException e) {
        log.debug("rejected: {}", e.getMessage());
        return ResponseEntity.status(e.status()).headers(h -> {
            e.limits().writeTo(h);
            if (e.retryAfterSeconds() != null) {
                h.set("Retry-After", e.retryAfterSeconds().toString());
            } else {
                h.set("x-should-retry", "false"); // OpenAI SDKs otherwise retry every 429
            }
        }).body(ErrorResponse.of(e.getMessage(), e.openAiType(), e.openAiCode()));
    }

    @ExceptionHandler(ProviderException.class)
    ResponseEntity<ErrorResponse> provider(ProviderException e) {
        log.warn("provider={} status={} upstream={} message={}", e.provider(), e.status().value(),
                e.upstreamStatus(), e.getMessage());
        // Same type/code words OpenAI uses, so SDKs map them to the right exception class.
        String type = e.openAiType();
        String code = e.status() == org.springframework.http.HttpStatus.BAD_REQUEST ? null : e.openAiCode();
        return ResponseEntity.status(e.status())
                .header("X-LLMGate-Provider", e.provider())
                .body(ErrorResponse.of(e.getMessage(), type, code));
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<ErrorResponse> status(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatusCode())
                .body(ErrorResponse.of(e.getReason(), "invalid_request_error", null));
    }
}
