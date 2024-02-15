package com.simulator;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.simulator.config.KafkaProperties;

@EnableConfigurationProperties(value = { KafkaProperties.class })
@EnableScheduling
@SpringBootApplication
public class SpringbootKafkaProducerApplication {

	public static void main(String[] args) {
		new SpringApplicationBuilder(SpringbootKafkaProducerApplication.class)
				.web(WebApplicationType.NONE)
				.run(args);
	}

}

