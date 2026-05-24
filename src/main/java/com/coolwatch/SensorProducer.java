package com.coolwatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.*;
import java.util.logging.*;

/**
 * SensorProducer
 * ==============
 * Java port of sensor_producer.py.
 *
 * Simulates an ESP32 with a DHT11 (temperature) and MQ-2 (gas) sensor.
 * Publishes one JSON message per sensor every 2 seconds to Kafka.
 *
 * Topics produced:
 *   • sensor-temperature
 *   • sensor-gas
 *
 * Run:
 *   mvn package -q
 *   java -cp target/iot-kafka-1.0.0.jar com.coolwatch.SensorProducer
 */
public class SensorProducer {

    // ── Config ────────────────────────────────────────────────────────────────
    private static final String  KAFKA_BROKER      = "localhost:9092";
    private static final String  TOPIC_TEMP        = "sensor-temperature";
    private static final String  TOPIC_GAS         = "sensor-gas";
    private static final String  SENSOR_ID         = "ESP32-S1";
    private static final long    PUBLISH_INTERVAL  = 2_000;   // ms

    // Simulation parameters (mirrors Python constants)
    private static final double  BASE_TEMP    = 26.0;
    private static final int     BASE_GAS     = 300;
    private static final double  TEMP_DRIFT   = 0.3;
    private static final int     GAS_DRIFT    = 15;
    private static final double  SPIKE_CHANCE = 0.04;

    // ── Logging ───────────────────────────────────────────────────────────────
    private static final Logger log = Logger.getLogger("PRODUCER");
    static {
        System.setProperty("java.util.logging.SimpleFormatter.format",
                "%1$tH:%1$tM:%1$tS [PRODUCER] %5$s%n");
        log.setUseParentHandlers(false);
        ConsoleHandler ch = new ConsoleHandler();
        ch.setFormatter(new SimpleFormatter());
        log.addHandler(ch);
    }

    // ── State ─────────────────────────────────────────────────────────────────
    private final Random         rng    = new Random();
    private final ObjectMapper   mapper = new ObjectMapper();
    private double               currentTemp = BASE_TEMP;
    private int                  currentGas  = BASE_GAS;
    private double               t           = 0.0;

    // ═════════════════════════════════════════════════════════════════════════
    // Entry point
    // ═════════════════════════════════════════════════════════════════════════

    public static void main(String[] args) {
        new SensorProducer().run();
    }

    private void run() {
        log.info("Starting IoT sensor simulator — ESP32 Environmental Monitor");
        log.info("Topics: " + TOPIC_TEMP + " | " + TOPIC_GAS);
        log.info("Publish interval: " + (PUBLISH_INTERVAL / 1000) + "s");

        KafkaProducer<String, String> producer = connectProducer();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Sensor producer stopped.");
            producer.close();
        }));

        try {
            while (true) {
                // Simulate sensor readings
                currentTemp = simulateTemperature(t, currentTemp);
                currentGas  = simulateGas(currentGas);
                t += PUBLISH_INTERVAL / 1000.0;

                Map<String, Object> fan     = determineFanStatus(currentTemp);
                Map<String, Object> tempMsg = buildTempMessage(currentTemp, fan);
                Map<String, Object> gasMsg  = buildGasMessage(currentGas);

                // Publish to Kafka
                producer.send(new ProducerRecord<>(TOPIC_TEMP, toJson(tempMsg)));
                producer.send(new ProducerRecord<>(TOPIC_GAS,  toJson(gasMsg)));
                producer.flush();

                log.info(String.format(
                    "Temp=%.1f°C [%s] | Gas=%dppm [%s] | Fan=%s (PWM %d%%)",
                    currentTemp, tempMsg.get("alert_level"),
                    currentGas,  gasMsg.get("alert_level"),
                    fan.get("status"), fan.get("pwm")
                ));

                Thread.sleep(PUBLISH_INTERVAL);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Kafka connection (with retry loop — mirrors connect_producer())
    // ═════════════════════════════════════════════════════════════════════════

    private KafkaProducer<String, String> connectProducer() {
        while (true) {
            try {
                Properties props = new Properties();
                props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,  KAFKA_BROKER);
                props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                          StringSerializer.class.getName());
                props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                          StringSerializer.class.getName());
                props.put(ProducerConfig.ACKS_CONFIG,    "all");
                props.put(ProducerConfig.RETRIES_CONFIG, 3);

                KafkaProducer<String, String> p = new KafkaProducer<>(props);
                log.info("Connected to Kafka broker at " + KAFKA_BROKER);
                return p;
            } catch (Exception e) {
                log.warning("Kafka not reachable. Retrying in 5s...");
                try { Thread.sleep(5_000); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Sensor simulation  (direct port of Python functions)
    // ═════════════════════════════════════════════════════════════════════════

    /**
     * Mirrors simulate_temperature():
     * slow sine-wave oscillation + random noise + occasional heat spike.
     */
    double simulateTemperature(double t, double current) {
        double cycle = 2.0 * Math.sin(t / 120.0);
        double noise = rng.nextDouble(-TEMP_DRIFT, TEMP_DRIFT);
        double spike = (rng.nextDouble() < SPIKE_CHANCE)
                       ? rng.nextDouble(5.0, 12.0) : 0.0;

        double next = current + (cycle * 0.05) + noise + spike;

        if (next > BASE_TEMP + 15) next -= 0.8;
        if (next < BASE_TEMP - 5)  next += 0.5;

        // Round to 1 decimal, clamp [18, 55]
        return Math.round(Math.max(18.0, Math.min(55.0, next)) * 10.0) / 10.0;
    }

    /**
     * Mirrors simulate_gas():
     * random noise + occasional smoke spike, drift back to baseline.
     */
    int simulateGas(int current) {
        int noise = rng.nextInt(-GAS_DRIFT, GAS_DRIFT + 1);
        int spike = (rng.nextDouble() < SPIKE_CHANCE)
                    ? rng.nextInt(200, 601) : 0;

        int next = current + noise + spike;

        if (next > BASE_GAS + 300) next -= 30;
        if (next < BASE_GAS - 50)  next += 10;

        return Math.max(100, Math.min(1500, next));
    }

    /**
     * Mirrors determine_fan_status():
     * OFF < 30°C | LOW 30–35°C | HIGH > 35°C
     */
    Map<String, Object> determineFanStatus(double temp) {
        if (temp < 30.0) {
            return Map.of("status", "OFF", "pwm", 0);
        } else if (temp < 35.0) {
            int pwm = (int) Math.min(50 + (temp - 30.0) * 10, 80);
            return Map.of("status", "LOW", "pwm", pwm);
        } else {
            int pwm = (int) Math.min(80 + (temp - 35.0) * 5, 100);
            return Map.of("status", "HIGH", "pwm", pwm);
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Message builders  (mirror build_temp_message / build_gas_message)
    // ═════════════════════════════════════════════════════════════════════════

    Map<String, Object> buildTempMessage(double temp, Map<String, Object> fan) {
        String level = temp > 40.0 ? "CRITICAL" : (temp > 30.0 ? "WARNING" : "OK");
        Map<String, Object> msg = new LinkedHashMap<>();
        msg.put("sensor_id",   SENSOR_ID);
        msg.put("sensor_type", "DHT11");
        msg.put("temperature", temp);
        msg.put("unit",        "C");
        msg.put("fan_status",  fan.get("status"));
        msg.put("fan_pwm",     fan.get("pwm"));
        msg.put("alert",       temp > 30.0);
        msg.put("alert_level", level);
        msg.put("timestamp",   Instant.now().toString());
        return msg;
    }

    Map<String, Object> buildGasMessage(int gas) {
        String level = gas > 700 ? "CRITICAL" : (gas > 400 ? "WARNING" : "OK");
        Map<String, Object> msg = new LinkedHashMap<>();
        msg.put("sensor_id",   SENSOR_ID);
        msg.put("sensor_type", "MQ-2");
        msg.put("gas_ppm",     gas);
        msg.put("alert",       gas > 400);
        msg.put("alert_level", level);
        msg.put("timestamp",   Instant.now().toString());
        return msg;
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private String toJson(Object obj) {
        try {
            return mapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("JSON serialisation failed", e);
        }
    }
}
