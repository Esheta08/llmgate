package dev.llmgate;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class LlmgateApplication {

	public static void main(String[] args) {
		SpringApplication.run(LlmgateApplication.class, args);
	}

}
