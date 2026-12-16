package foodcards.adapter.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Загружает настройки из config-server и добавляет их в Environment
 * с приоритетом выше локальных файлов, но ниже переменных окружения:
 * env > config-server > application.yml.
 *
 * Активация: SYS_CONFIG_ENABLED=true или задан SYS_CONFIG_SERVER_URL.
 * Отключение: SYS_CONFIG_ENABLED=false (поведение как до интеграции).
 */
public class ConfigServerEnvironmentPostProcessor implements EnvironmentPostProcessor {

    private static final Logger log = LoggerFactory.getLogger(ConfigServerEnvironmentPostProcessor.class);

    private static final String APPLICATION = "app-adapter";
    private static final String PROPERTY_SOURCE_NAME = "sysConfigServer";
    private static final String DEFAULT_URL = "http://config-server:8080";

    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        String explicitUrl = setting(environment, "SYS_CONFIG_SERVER_URL", null);
        boolean enabledByFlag = Boolean.parseBoolean(setting(environment, "SYS_CONFIG_ENABLED", "false"));
        boolean enabled = !isFalse(setting(environment, "SYS_CONFIG_ENABLED", null))
                && (explicitUrl != null || enabledByFlag);

        if (!enabled) {
            log.info("config-server disabled (SYS_CONFIG_ENABLED/SYS_CONFIG_SERVER_URL not set), using local configuration");
            return;
        }

        String baseUrl = stripTrailingSlash(explicitUrl != null ? explicitUrl : DEFAULT_URL);
        String profile = setting(environment, "SYS_CONFIG_PROFILE", "docker");
        String app = setting(environment, "SYS_CONFIG_APPLICATION", APPLICATION);
        int retries = intSetting(environment, "SYS_CONFIG_RETRIES", 10);
        long delayMs = longSetting(environment, "SYS_CONFIG_RETRY_DELAY_MS", 3000);
        boolean failFast = !isFalse(setting(environment, "SYS_CONFIG_FAIL_FAST", "true"));

        String url = baseUrl + "/api/v1/config/" + app + "/" + profile;
        try {
            Map<String, Object> properties = fetch(url, retries, delayMs);
            if (properties.isEmpty()) {
                log.warn("config-server returned no properties for application '{}' profile '{}'", app, profile);
            } else {
                MapPropertySource source = new MapPropertySource(PROPERTY_SOURCE_NAME, properties);
                // Приоритет: env > config-server > локальные конфиги.
                if (environment.getPropertySources().contains("systemEnvironment")) {
                    environment.getPropertySources().addAfter("systemEnvironment", source);
                } else {
                    environment.getPropertySources().addFirst(source);
                }
                log.info("Loaded {} properties from {} (application={}, profile={})",
                        properties.size(), url, app, profile);
            }
        } catch (Exception e) {
            if (failFast) {
                throw new IllegalStateException("Failed to load configuration from " + url, e);
            }
            log.error("Failed to load configuration from {}. Continuing with local configuration", url, e);
        }
    }

    private Map<String, Object> fetch(String url, int retries, long delayMs) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= retries; attempt++) {
            try {
                return fetchOnce(url);
            } catch (Exception e) {
                last = e;
                log.warn("Attempt {}/{} to load config from {} failed: {}", attempt, retries, url, e.toString());
                if (attempt < retries && delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
        }
        throw last != null ? last : new IllegalStateException("Failed to fetch config: " + url);
    }

    private Map<String, Object> fetchOnce(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("config-server returned HTTP " + response.statusCode());
        }

        JsonNode root = new ObjectMapper().readTree(response.body());
        JsonNode propertiesNode = root.get("properties");
        Map<String, Object> result = new LinkedHashMap<>();
        if (propertiesNode != null && propertiesNode.isObject()) {
            propertiesNode.fields().forEachRemaining(entry -> {
                JsonNode value = entry.getValue();
                if (value != null && !value.isNull()) {
                    result.put(entry.getKey(), value.asText());
                }
            });
        }
        return result;
    }

    private static boolean isFalse(String value) {
        return value != null && "false".equalsIgnoreCase(value.trim());
    }

    private static String setting(ConfigurableEnvironment environment, String name, String defaultValue) {
        String value = System.getenv(name);
        if (value == null) {
            value = environment.getProperty(name);
        }
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return value.trim();
    }

    private static int intSetting(ConfigurableEnvironment environment, String name, int defaultValue) {
        String value = setting(environment, name, null);
        try {
            return value == null ? defaultValue : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static long longSetting(ConfigurableEnvironment environment, String name, long defaultValue) {
        String value = setting(environment, name, null);
        try {
            return value == null ? defaultValue : Long.parseLong(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static String stripTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }
}
