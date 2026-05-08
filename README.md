# HW05 — Apache Kafka IoT Monitoring

## Step 1 — Create Kafka Topics

Created 3 topics with the `_ira` identifier:
- `building_sensors_ira` — raw sensor readings
- `temperature_alerts_ira` — high temperature alerts
- `humidity_alerts_ira` — out-of-range humidity alerts

![Step 1 - Topics created](p1.png)

---

## Step 2 — Sensor Data Generation

Two producers running simultaneously — Sensor 59 and Sensor 723 — each sending temperature and humidity readings every 2 seconds to `building_sensors_ira`.

**Sensor 59:**
![Step 2 - Sensor 59](p2_1.png)

**Sensor 723:**
![Step 2 - Sensor 723](p2_2.png)

---

## Step 3 & 4 — Processing & Forwarding Alerts

The processor reads from `building_sensors_ira`, checks each message against thresholds, and forwards alerts to the correct topic:
- temperature > 40°C → `temperature_alerts_ira`
- humidity > 80% or < 20% → `humidity_alerts_ira`

![Step 3&4 - Filtering and forwarding alerts](p4.png)

---

## Step 5 — Reading Alerts

The alert reader subscribes to both alert topics and prints formatted messages to the screen.

![Step 5 - Alert output](p5.png)
