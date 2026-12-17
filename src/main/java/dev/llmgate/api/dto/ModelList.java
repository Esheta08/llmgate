package dev.llmgate.api.dto;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Response of GET /v1/models, in the OpenAI format. */
public record ModelList(String object, List<Model> data) {

    public record Model(String id, String object, long created, @JsonProperty("owned_by") String ownedBy) {
    }

    public static ModelList of(List<Model> models) {
        return new ModelList("list", models);
    }
}
