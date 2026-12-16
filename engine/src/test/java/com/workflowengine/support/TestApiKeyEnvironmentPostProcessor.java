package com.workflowengine.support;

import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

/**
 * Installs the fixture bearer token for every engine test context.
 *
 * <p>A {@code src/test/resources/application.yml} would hide
 * {@code src/main/resources/application.yml}, because the classpath search
 * returns one file of that name. This processor adds
 * {@code workflow.auth.api-keys} in front of the packaged file instead, so
 * Kafka JSON serializers and the rest of the engine config stay in place.
 * The value is {@link TestCredentials#API_KEY}. It is not a deploy secret.
 *
 * <p>Registered from the test {@code META-INF/spring.factories}, which Spring
 * merges with the main file. Not a bean. Runs after config data is loaded.
 */
public class TestApiKeyEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    /**
     * Puts the fixture key ahead of packaged properties.
     *
     * @param environment test environment
     * @param application the engine or a worker started from an engine test
     */
    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        environment.getPropertySources().addFirst(new MapPropertySource(
                "testApiKey",
                Map.of("workflow.auth.api-keys", TestCredentials.API_KEY)));
    }

    /**
     * Runs after config-data loading so the fixture key wins over an empty default.
     *
     * @return lowest precedence
     */
    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
