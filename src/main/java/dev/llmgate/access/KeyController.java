package dev.llmgate.access;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import com.fasterxml.jackson.annotation.JsonInclude;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * <pre>
 * POST   /admin/keys              {"name":"my-app","rpm":60,"tpm":20000,"monthlyBudgetUsd":5}; the key is shown once
 * GET    /admin/keys              every key with this month's usage
 * PUT    /admin/keys/{id}/limits  replaces all three limits; a missing one means "no limit"
 * DELETE /admin/keys/{id}         revoke
 * GET    /v1/usage                the calling key's own limits and usage
 * </pre>
 */
@RestController
public class KeyController {

    public record NewKey(@NotBlank @Size(max = 100) String name, @Positive Integer rpm, @Positive Integer tpm,
            @PositiveOrZero BigDecimal monthlyBudgetUsd) {
    }

    public record NewLimits(@Positive Integer rpm, @Positive Integer tpm, @PositiveOrZero BigDecimal monthlyBudgetUsd) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record KeyView(String id, String name, String prefix, String key, Integer rpm, Integer tpm,
            BigDecimal monthlyBudgetUsd, Instant createdAt, Instant revokedAt, Usage usage) {

        static KeyView of(ApiKey k, String secret, Usage usage) {
            return new KeyView(k.id(), k.name(), k.prefix(), secret, k.rpm(), k.tpm(), k.monthlyBudgetUsd(),
                    k.createdAt(), k.revokedAt(), usage);
        }
    }

    public record Usage(String month, long requests, long tokens, BigDecimal spentUsd) {
    }

    private final ApiKeyStore keys;

    public KeyController(ApiKeyStore keys) {
        this.keys = keys;
    }

    @PostMapping("/admin/keys")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<KeyView> create(@Valid @RequestBody NewKey k) {
        return keys.create(k.name(), k.rpm(), k.tpm(), k.monthlyBudgetUsd()).map(c -> KeyView.of(c.key(), c.secret(), null));
    }

    @GetMapping("/admin/keys")
    public Flux<KeyView> list() {
        YearMonth month = YearMonth.now(ZoneOffset.UTC);
        return keys.list(month).map(u -> view(u, month));
    }

    @PutMapping("/admin/keys/{id}/limits")
    public Mono<KeyView> limits(@PathVariable String id, @Valid @RequestBody NewLimits l) {
        return found(keys.setLimits(id, l.rpm(), l.tpm(), l.monthlyBudgetUsd()));
    }

    @DeleteMapping("/admin/keys/{id}")
    public Mono<KeyView> revoke(@PathVariable String id) {
        return found(keys.revoke(id));
    }

    @GetMapping("/v1/usage")
    public Mono<KeyView> own(@RequestAttribute(name = ApiKey.ATTRIBUTE, required = false) ApiKey key) {
        YearMonth month = YearMonth.now(ZoneOffset.UTC);
        return key == null ? Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND, "Access control is off"))
                : keys.list(month).filter(u -> u.key().id().equals(key.id())).next().map(u -> view(u, month));
    }

    private static KeyView view(ApiKeyStore.WithUsage u, YearMonth month) {
        return KeyView.of(u.key(), null, new Usage(month.toString(), u.requests(), u.tokens(), u.spentUsd()));
    }

    private static Mono<KeyView> found(Mono<ApiKey> key) {
        return key.map(k -> KeyView.of(k, null, null))
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No active key with this id")));
    }
}
