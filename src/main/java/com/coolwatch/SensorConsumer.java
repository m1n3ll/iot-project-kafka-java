package com.coolwatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;
import java.util.logging.*;

/**
 * SensorConsumer
 * ==============
 * Java port of sensor_consumer.py.
 *
 * Subscribes to "sensor-temperature" and "sensor-gas" Kafka topics,
 * persists every reading in SQLite, and writes a JSON snapshot file
 * (data/latest_snapshot.json) every second — exactly as the Python version.
 *
 * Run:
 *   java -cp target/iot-kafka-1.0.0.jar com.coolwatch.SensorConsumer
 */
public class SensorConsumer {

    // ── Config ────────────────────────────────────────────────────────────────
    private static final String KAFKA_BROKER   = "localhost:9092";
    private static final String TOPIC_TEMP     = "sensor-temperature";
    private static final String TOPIC_GAS      = "sensor-gas";
    private static final String CONSUMER_GROUP = "cooling-system-group";
    private static final Path   DB_PATH        = Path.of("data/sensor_data.db");
    private static final Path   SNAPSHOT_PATH  = Path.of("data/latest_snapshot.json");

    private static final double TEMP_WARNING  = 30.0;
    private static final double TEMP_CRITICAL = 40.0;
    private static final int    GAS_WARNING   = 400;
    private static final int    GAS_CRITICAL  = 700;
    private static final int    MAX_HISTORY   = 50;

    // ── Logging ───────────────────────────────────────────────────────────────
    private static final Logger log = Logger.getLogger("CONSUMER");
    static {
        System.setProperty("java.util.logging.SimpleFormatter.format",
                "%1$tH:%1$tM:%1$tS [CONSUMER] %5$s%n");
        log.setUseParentHandlers(false);
        ConsoleHandler ch = new ConsoleHandler();
        ch.setFormatter(new SimpleFormatter());
        log.addHandler(ch);
    }

    // ── In-memory state (mirrors Python _state dict) ──────────────────────────
    private final ReadWriteLock stateLock = new ReentrantReadWriteLock();
    private final LinkedList<Map<String, Object>> tempHistory  = new LinkedList<>();
    private final LinkedList<Map<String, Object>> gasHistory   = new LinkedList<>();
    private final LinkedList<Map<String, Object>> alertHistory = new LinkedList<>();
    private Map<String, Object> latestTemp = null;
    private Map<String, Object> latestGas  = null;

    private final ObjectMapper mapper = new ObjectMapper();

    // ═════════════════════════════════════════════════════════════════════════
    // Entry point
    // ═════════════════════════════════════════════════════════════════════════

    public static void main(String[] args) {
        new SensorConsumer().run();
    }

    private void run() {
        log.info("Starting IoT sensor consumer");

        // Ensure data/ directory exists
        try { Files.createDirectories(DB_PATH.getParent()); }
        catch (IOException e) { throw new RuntimeException(e); }

        // Init SQLite
        Connection db = connectDb();

        // Start background snapshot writer (mirrors snapshot_writer thread)
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(this::writeSnapshot, 1, 1, TimeUnit.SECONDS);
        log.info("Snapshot writer started → " + SNAPSHOT_PATH);

        // Start Kafka consumer loop
        KafkaConsumer<String, String> consumer = connectConsumer();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Consumer stopped.");
            consumer.wakeup();
            scheduler.shutdown();
            try { db.close(); } catch (SQLException ignored) {}
        }));

        try {
            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> data = mapper.readValue(record.value(), Map.class);

                    if (TOPIC_TEMP.equals(record.topic())) {
                        processTemperature(data, db);
                    } else if (TOPIC_GAS.equals(record.topic())) {
                        processGas(data, db);
                    }
                }
            }
        } catch (WakeupException e) {
            // Normal shutdown via wakeup()
        } catch (IOException e) {
            log.severe("JSON parse error: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Processing logic  (mirrors process_temperature / process_gas)
    // ═════════════════════════════════════════════════════════════════════════

    private void processTemperature(Map<String, Object> msg, Connection db) {
        double temp  = ((Number) msg.get("temperature")).doubleValue();
        String level = (String) msg.get("alert_level");
        String fan   = (String) msg.get("fan_status");
        int    pwm   = ((Number) msg.get("fan_pwm")).intValue();
        String ts    = (String) msg.get("timestamp");

        // Persist to SQLite
        storeTemperature(db, msg);

        // Build in-memory point
        Map<String, Object> point = new LinkedHashMap<>();
        point.put("time",  ts);
        point.put("value", temp);
        point.put("fan",   fan);
        point.put("pwm",   pwm);
        point.put("level", level);

        stateLock.writeLock().lock();
        try {
            tempHistory.addLast(point);
            if (tempHistory.size() > MAX_HISTORY) tempHistory.removeFirst();
            latestTemp = point;

            if (isAlert(level)) {
                Map<String, Object> alert = new LinkedHashMap<>();
                alert.put("type",    "temperature");
                alert.put("level",   level);
                alert.put("message", String.format(
                    "Temperature %s: %.1f°C — Fan %s (PWM %d%%)",
                    level.toLowerCase(), temp, fan, pwm));
                alert.put("value",   temp + "°C");
                alert.put("time",    ts);
                alertHistory.addFirst(alert);
                if (alertHistory.size() > 30) alertHistory.removeLast();
            }
        } finally {
            stateLock.writeLock().unlock();
        }

        if (isAlert(level)) {
            storeAlert(db, "temperature", level,
                    String.format("Temp %s: %.1f°C", level, temp),
                    temp + "°C");
            log.warning(String.format(
                "ALERT [%s] Temperature = %.1f°C | Fan = %s (%d%%)",
                level, temp, fan, pwm));
        } else {
            log.info(String.format("Temp = %.1f°C | Fan = %s (%d%%)", temp, fan, pwm));
        }
    }

    private void processGas(Map<String, Object> msg, Connection db) {
        int    ppm   = ((Number) msg.get("gas_ppm")).intValue();
        String level = (String) msg.get("alert_level");
        String ts    = (String) msg.get("timestamp");

        // Persist to SQLite
        storeGas(db, msg);

        // Build in-memory point
        Map<String, Object> point = new LinkedHashMap<>();
        point.put("time",  ts);
        point.put("value", ppm);
        point.put("level", level);

        stateLock.writeLock().lock();
        try {
            gasHistory.addLast(point);
            if (gasHistory.size() > MAX_HISTORY) gasHistory.removeFirst();
            latestGas = point;

            if (isAlert(level)) {
                Map<String, Object> alert = new LinkedHashMap<>();
                alert.put("type",    "gas");
                alert.put("level",   level);
                alert.put("message", String.format(
                    "Gas %s: %d ppm detected", level.toLowerCase(), ppm));
                alert.put("value",   ppm + " ppm");
                alert.put("time",    ts);
                alertHistory.addFirst(alert);
                if (alertHistory.size() > 30) alertHistory.removeLast();
            }
        } finally {
            stateLock.writeLock().unlock();
        }

        if (isAlert(level)) {
            storeAlert(db, "gas", level,
                    String.format("Gas %s: %d ppm", level, ppm),
                    ppm + " ppm");
            log.warning(String.format("ALERT [%s] Gas = %d ppm", level, ppm));
        } else {
            log.info(String.format("Gas = %d ppm", ppm));
        }
    }

    private boolean isAlert(String level) {
        return "WARNING".equals(level) || "CRITICAL".equals(level);
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Snapshot writer  (mirrors snapshot_writer() thread)
    // ═════════════════════════════════════════════════════════════════════════

    private void writeSnapshot() {
        try {
            Map<String, Object> snap = new LinkedHashMap<>();
            stateLock.readLock().lock();
            try {
                snap.put("temperature", new ArrayList<>(tempHistory));
                snap.put("gas",         new ArrayList<>(gasHistory));
                snap.put("alerts",      alertHistory.stream().limit(20).toList());
                snap.put("latest_temp", latestTemp);
                snap.put("latest_gas",  latestGas);
                snap.put("updated_at",  Instant.now().toString());
            } finally {
                stateLock.readLock().unlock();
            }
            Files.createDirectories(SNAPSHOT_PATH.getParent());
            Files.writeString(SNAPSHOT_PATH,
                    mapper.writerWithDefaultPrettyPrinter().writeValueAsString(snap));
        } catch (IOException e) {
            log.severe("Failed to write snapshot: " + e.getMessage());
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // SQLite helpers  (mirrors init_db / store_* functions)
    // ═════════════════════════════════════════════════════════════════════════

    private Connection connectDb() {
        try {
            Class.forName("org.sqlite.JDBC");
            Connection conn = DriverManager.getConnection(
                    "jdbc:sqlite:" + DB_PATH);
            initDb(conn);
            return conn;
        } catch (Exception e) {
            throw new RuntimeException("Cannot open SQLite: " + e.getMessage(), e);
        }
    }

    private void initDb(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS temperature_readings (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id   TEXT,
                    temperature REAL,
                    fan_status  TEXT,
                    fan_pwm     INTEGER,
                    alert_level TEXT,
                    recorded_at TEXT
                )
                """);
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS gas_readings (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id   TEXT,
                    gas_ppm     INTEGER,
                    alert_level TEXT,
                    recorded_at TEXT
                )
                """);
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS alerts (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_type TEXT,
                    alert_level TEXT,
                    message     TEXT,
                    value       TEXT,
                    created_at  TEXT
                )
                """);
        }
        log.info("Database initialised at " + DB_PATH);
    }

    private void storeTemperature(Connection conn, Map<String, Object> msg) {
        String sql = """
            INSERT INTO temperature_readings
                (sensor_id, temperature, fan_status, fan_pwm, alert_level, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, (String)  msg.get("sensor_id"));
            ps.setDouble(2, ((Number) msg.get("temperature")).doubleValue());
            ps.setString(3, (String)  msg.get("fan_status"));
            ps.setInt   (4, ((Number) msg.get("fan_pwm")).intValue());
            ps.setString(5, (String)  msg.get("alert_level"));
            ps.setString(6, (String)  msg.get("timestamp"));
            ps.executeUpdate();
        } catch (SQLException e) {
            log.severe("storeTemperature: " + e.getMessage());
        }
    }

    private void storeGas(Connection conn, Map<String, Object> msg) {
        String sql = """
            INSERT INTO gas_readings (sensor_id, gas_ppm, alert_level, recorded_at)
            VALUES (?, ?, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, (String)  msg.get("sensor_id"));
            ps.setInt   (2, ((Number) msg.get("gas_ppm")).intValue());
            ps.setString(3, (String)  msg.get("alert_level"));
            ps.setString(4, (String)  msg.get("timestamp"));
            ps.executeUpdate();
        } catch (SQLException e) {
            log.severe("storeGas: " + e.getMessage());
        }
    }

    private void storeAlert(Connection conn, String sensorType,
                             String level, String message, String value) {
        String sql = """
            INSERT INTO alerts (sensor_type, alert_level, message, value, created_at)
            VALUES (?, ?, ?, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, sensorType);
            ps.setString(2, level);
            ps.setString(3, message);
            ps.setString(4, value);
            ps.setString(5, Instant.now().toString());
            ps.executeUpdate();
        } catch (SQLException e) {
            log.severe("storeAlert: " + e.getMessage());
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    // Kafka connection  (with retry loop — mirrors connect_consumer())
    // ═════════════════════════════════════════════════════════════════════════

    private KafkaConsumer<String, String> connectConsumer() {
        while (true) {
            try {
                Properties props = new Properties();
                props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                          KAFKA_BROKER);
                props.put(ConsumerConfig.GROUP_ID_CONFIG,
                          CONSUMER_GROUP);
                props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                          "latest");
                props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                          "true");
                props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                          StringDeserializer.class.getName());
                props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                          StringDeserializer.class.getName());

                KafkaConsumer<String, String> c = new KafkaConsumer<>(props);
                c.subscribe(List.of(TOPIC_TEMP, TOPIC_GAS));
                log.info("Consumer connected. Listening on topics: "
                         + TOPIC_TEMP + ", " + TOPIC_GAS);
                return c;
            } catch (Exception e) {
                log.warning("Kafka not reachable. Retrying in 5s...");
                try { Thread.sleep(5_000); }
                catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
    }
}
