### 1 – Démarrer Kafka

```bash
docker-compose up -d
```

Attendre ~10 secondes que le broker soit prêt.

### 2 – Compiler

```bash
mvn package -q
```

Cela génère `target/iot-kafka-1.0.0.jar` (fat-JAR avec toutes les dépendances).

### 3 – Lancer le consommateur (terminal 1)

```bash
java -cp target/iot-kafka-1.0.0.jar com.coolwatch.SensorConsumer
```

### 4 – Lancer le producteur (terminal 2)

```bash
java -cp target/iot-kafka-1.0.0.jar com.coolwatch.SensorProducer
```

---

## Ce que vous verrez

**Producteur** (toutes les 2 secondes) :
```
18:32:01 [PRODUCER] Temp=27.4°C [OK] | Gas=312ppm [OK] | Fan=OFF (PWM 0%)
18:32:03 [PRODUCER] Temp=41.2°C [CRITICAL] | Gas=315ppm [OK] | Fan=HIGH (PWM 83%)
```

**Consommateur** (en temps réel) :
```
18:32:01 [CONSUMER] Temp = 27.4°C | Fan = OFF (0%)
18:32:03 [CONSUMER] ALERT [CRITICAL] Temperature = 41.2°C | Fan = HIGH (83%)
```

Les données sont sauvegardées dans :
- `data/sensor_data.db`   → base SQLite (tables : temperature_readings, gas_readings, alerts)
- `data/latest_snapshot.json` → snapshot JSON mis à jour chaque seconde

---

## Arrêter

```bash
# Arrêter les programmes Java : Ctrl+C dans chaque terminal
# Arrêter Kafka :
docker-compose down
```
