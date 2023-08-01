package com.simulator;

import com.simulator.config.KafkaProperties;
import com.simulator.service.KafkaProducerService;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.annotation.EnableScheduling;
import lombok.extern.slf4j.Slf4j;

@SpringBootApplication
@EnableConfigurationProperties(value={KafkaProperties.class})
@EnableScheduling
@Slf4j
public class SpringbootKafkaProducerApplication {

	@Autowired
	private KafkaProducerService kafkaProducerService;

	public static void main(String[] args) {
        try (ConfigurableApplicationContext context = SpringApplication.run(SpringbootKafkaProducerApplication.class, args)) {
            int executionDuration = context.getEnvironment().getProperty("execution_duration", Integer.class, -1);
            if (executionDuration > -1) {
                Thread.sleep(executionDuration * 1000);
                log.info("Execution duration expired, terminating application! (execution_duration)");
                context.close();
				System.exit(0);
            }    
        } catch (Exception e) {
        }
    }
}
