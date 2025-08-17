package com.abc.process.mining.journey;

import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main entry point for the Journey Stitcher Spring Boot application.
 * <p>
 * This application is responsible for:
 * <ul>
 *   <li>Bootstrapping the Spring ApplicationContext.</li>
 *   <li>Loading all Spring-managed beans, including Kafka listeners,
 *       Couchbase repositories, and service components.</li>
 *   <li>Starting the embedded web server (if configured).</li>
 * </ul>
 *
 * <p>Typical usage is to run this class directly from an IDE, or to
 * package the application into a JAR and execute with:</p>
 *
 * <pre>{@code
 *   java -jar stitcher-application.jar
 * }</pre>
 */
@SpringBootApplication
public class StitcherApplication {

    private static final Logger log = LoggerFactory.getLogger(StitcherApplication.class);

    /**
     * Application entry point. Delegates to
     * {@link SpringApplication#run(Class, String...)} to launch
     * the Stitcher service.
     *
     * @param args optional command-line arguments (e.g. profiles, overrides).
     */
    public static void main(String[] args) {
        log.info("Starting StitcherApplication...");
        SpringApplication.run(StitcherApplication.class, args);
        log.info("StitcherApplication started successfully.");
    }
}
