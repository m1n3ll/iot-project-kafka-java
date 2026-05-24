# CoolWatch – IoT Kafka (Java)

Mini-projet Technologies du Middleware – Université Blida 1  
Port Java pur du projet Python original.  
Pas de framework (pas de Spring) : uniquement **kafka-clients**, **Jackson** et **SQLite JDBC**.

---

## Structure du projet

```
iot-kafka-java/
├── pom.xml
├── docker-compose.yml
└── src/main/java/com/coolwatch/
    ├── SensorProducer.java   ← port de sensor_producer.py
    └── SensorConsumer.java   ← port de sensor_consumer.py
```

---

## Prérequis

| Outil       | Version minimale |
|-------------|-----------------|
| Java        | 21              |
| Maven       | 3.9             |
| Docker      | 24              |

---

## Lancer le projet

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
