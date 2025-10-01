# 🏗️ HomePulse - System Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           HOMEPULSE APPLICATION                                │
│                              (Node.js + Kafka)                                 │
└─────────────────────────────────────────────────────────────────────────────────┘

┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   PRODUCER      │    │   CONSUMER      │    │ STREAM PROCESSOR│    │   DASHBOARD     │
│   (producer.js) │    │  (consumer.js)  │    │(stream_processor│    │  (dashboard.js) │
│                 │    │                 │    │      .js)       │    │                 │
│ • Simulates     │    │ • Processes     │    │ • Real-time     │    │ • Web Interface │
│   devices       │    │   sensor data   │    │   analytics     │    │ • Live metrics  │
│ • Generates     │    │ • Creates       │    │ • Occupancy     │    │ • Alert display │
│   realistic     │    │   alerts        │    │   detection     │    │ • Data viz      │
│   sensor data   │    │ • Aggregates    │    │ • Energy        │    │                 │
│ • 8 device      │    │   analytics     │    │   efficiency    │    │                 │
│   types         │    │                 │    │ • Device health │    │                 │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │                      │
          │                      │                      │                      │
          ▼                      ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              KAFKA CLUSTER                                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐          │
│  │   TOPIC:    │  │   TOPIC:    │  │   TOPIC:    │  │   TOPIC:    │          │
│  │sensor-data  │  │   alerts    │  │  analytics  │  │   (others)  │          │
│  │             │  │             │  │             │  │             │          │
│  │ • Raw sensor│  │ • Generated │  │ • Processed │  │ • Future    │          │
│  │   data      │  │   alerts    │  │   insights  │  │   topics    │          │
│  │ • 8 devices │  │ • Warnings  │  │ • Metrics   │  │             │          │
│  │ • Real-time │  │ • Info      │  │ • Trends    │  │             │          │
│  │   streaming │  │ • Critical  │  │ • Patterns  │  │             │          │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘          │
└─────────────────────────────────────────────────────────────────────────────────┘
          ▲                      ▲                      ▲                      ▲
          │                      │                      │                      │
          │                      │                      │                      │
┌─────────┴───────┐    ┌─────────┴───────┐    ┌─────────┴───────┐    ┌─────────┴───────┐
│   DOCKER        │    │   DOCKER        │    │   DOCKER        │    │   DOCKER        │
│   INFRASTRUCTURE│    │   INFRASTRUCTURE│    │   INFRASTRUCTURE│    │   INFRASTRUCTURE│
│                 │    │                 │    │                 │    │                 │
│ • Zookeeper     │    │ • Zookeeper     │    │ • Zookeeper     │    │ • Zookeeper     │
│ • Kafka Broker  │    │ • Kafka Broker  │    │ • Kafka Broker  │    │ • Kafka Broker  │
│ • Kafka UI      │    │ • Kafka UI      │    │ • Kafka UI      │    │ • Kafka UI      │
│ • Port 2181     │    │ • Port 9092     │    │ • Port 8080     │    │ • Port 5000     │
└─────────────────┘    └─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Data Flow Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              DATA FLOW DIAGRAM                                 │
└─────────────────────────────────────────────────────────────────────────────────┘

1. DEVICE SIMULATION (producer.js)
   ┌─────────────────┐
   │ HomePulse       │
   │ Devices         │
   │                 │
   │ • Temperature   │ ──┐
   │ • Motion        │ ──┤
   │ • Door          │ ──┤
   │ • Humidity      │ ──┤
   │ • Light         │ ──┘
   └─────────────────┘
           │
           ▼
   ┌─────────────────┐
   │ KafkaJS         │
   │ Producer        │
   │                 │
   │ • JSON          │
   │ • Partitioned   │
   │ • Keyed by      │
   │   device_id     │
   └─────────────────┘
           │
           ▼
   ┌─────────────────┐
   │ KAFKA TOPIC     │
   │ sensor-data     │
   │                 │
   │ • Partition 0   │
   │ • Real-time     │
   │ • Persistent    │
   └─────────────────┘
           │
           ├─────────────────────────────────────────────────────────────────┐
           │                                                               │
           ▼                                                               ▼
   ┌─────────────────┐                                           ┌─────────────────┐
   │ CONSUMER        │                                           │ STREAM PROCESSOR│
   │ (consumer.js)   │                                           │ (stream_processor│
   │                 │                                           │      .js)       │
   │ • Processes     │                                           │                 │
   │   messages      │                                           │ • Real-time     │
   │ • Generates     │                                           │   analytics     │
   │   alerts        │                                           │ • Occupancy     │
   │ • Aggregates    │                                           │   detection     │
   │   data          │                                           │ • Energy        │
   └─────────────────┘                                           │   efficiency    │
           │                                                      │ • Device health │
           ▼                                                      └─────────────────┘
   ┌─────────────────┐                                                    │
   │ KAFKA TOPIC     │                                                    ▼
   │ alerts          │                                           ┌─────────────────┐
   │                 │                                           │ KAFKA TOPIC     │
   │ • High temp     │                                           │ analytics       │
   │ • Motion        │                                           │                 │
   │ • Door events   │                                           │ • Metrics       │
   └─────────────────┘                                           │ • Insights      │
           │                                                      │ • Trends        │
           ▼                                                      └─────────────────┘
   ┌─────────────────┐                                                    │
   │ DASHBOARD       │                                                    ▼
   │ (dashboard.js)  │                                           ┌─────────────────┐
   │                 │                                           │ DASHBOARD       │
   │ • Express.js    │                                           │ (dashboard.js)  │
   │ • Web UI        │                                           │                 │
   │ • Real-time     │                                           │ • Express.js    │
   │   updates       │                                           │ • Web UI        │
   │ • Alert display │                                           │ • Real-time     │
   └─────────────────┘                                           │   updates       │
                                                                 │ • Data viz      │
                                                                 └─────────────────┘
```

## Component Details

### 1. PRODUCER (producer.js)
```javascript
// Simulates 8 HomePulse devices
const devices = [
  { id: "temp_living_room", type: "temperature", location: "Living Room" },
  { id: "temp_bedroom", type: "temperature", location: "Bedroom" },
  { id: "motion_kitchen", type: "motion", location: "Kitchen" },
  { id: "motion_hallway", type: "motion", location: "Hallway" },
  { id: "door_front", type: "door", location: "Front Door" },
  { id: "door_back", type: "door", location: "Back Door" },
  { id: "humidity_bathroom", type: "humidity", location: "Bathroom" },
  { id: "light_living_room", type: "light", location: "Living Room" }
];

// Generates realistic sensor data
// Sends to Kafka topic: sensor-data
// Uses device_id as message key for partitioning
```

### 2. CONSUMER (consumer.js)
```javascript
// Consumes from: sensor-data topic
// Processes sensor data and generates alerts
// Sends alerts to: alerts topic
// Sends analytics to: analytics topic

// Alert Types:
// - HIGH_TEMPERATURE (temp > 24°C)
// - LOW_TEMPERATURE (temp < 19°C)
// - MOTION_DETECTED
// - DOOR_OPENED
```

### 3. STREAM PROCESSOR (stream_processor.js)
```javascript
// Consumes from: sensor-data topic
// Performs real-time analytics:
// - Temperature trend analysis
// - Room occupancy detection
// - Energy efficiency insights
// - Device health monitoring
// Sends processed data to: analytics topic
```

### 4. DASHBOARD (dashboard.js)
```javascript
// Express.js web server
// Consumes from: alerts and analytics topics
// Provides REST API endpoints:
// - /api/analytics
// - /api/alerts
// - /api/health
// Serves web interface at: http://localhost:5000
```

## Infrastructure Setup

### Docker Compose (docker-compose.yml)
```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    ports: ["2181:2181"]
    
  kafka:
    image: confluentinc/cp-kafka:7.4.0
    ports: ["9092:9092", "9101:9101"]
    depends_on: [zookeeper]
    
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports: ["8080:8080"]
    depends_on: [kafka]
```

## Configuration

### Environment Variables (.env)
```bash
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC_SENSOR_DATA=sensor-data
KAFKA_TOPIC_ALERTS=alerts
KAFKA_TOPIC_ANALYTICS=analytics
FLASK_HOST=0.0.0.0
FLASK_PORT=5000
```

### Package Dependencies (package.json)
```json
{
  "dependencies": {
    "kafkajs": "^2.2.4",
    "express": "^4.18.2",
    "dotenv": "^16.3.1",
    "cors": "^2.8.5",
    "moment": "^2.29.4"
  }
}
```

## Ports and Services

| Service | Port | Description |
|---------|------|-------------|
| Zookeeper | 2181 | Kafka coordination |
| Kafka | 9092 | Message broker |
| Kafka UI | 8080 | Web monitoring |
| Dashboard | 5000 | Web interface |

## Message Schema

### Sensor Data (sensor-data topic)
```json
{
  "device_id": "temp_living_room",
  "device_type": "temperature",
  "location": "Living Room",
  "value": 22.5,
  "unit": "°C",
  "timestamp": "2025-09-30T20:01:54.500Z"
}
```

### Alert (alerts topic)
```json
{
  "alert_type": "HIGH_TEMPERATURE",
  "severity": "WARNING",
  "message": "High temperature detected in Living Room: 25°C",
  "device_id": "temp_living_room",
  "location": "Living Room",
  "value": 25,
  "threshold": 24,
  "timestamp": "2025-09-30T20:01:54.500Z"
}
```

### Analytics (analytics topic)
```json
{
  "timestamp": "2025-09-30T20:01:54.500Z",
  "processingMetrics": {
    "totalMessagesProcessed": 150,
    "motionEventsCount": 25,
    "doorEventsCount": 30
  },
  "temperatureInsights": {
    "temp_living_room": {
      "location": "Living Room",
      "currentTemperature": 22.5,
      "trend": "stable",
      "activityLevel": "moderate_activity"
    }
  },
  "occupancyInsights": {
    "Living Room": {
      "occupancyStatus": "occupied",
      "motionEvents": 5,
      "doorEvents": 2
    }
  }
}
```

## How It All Works Together

1. **Startup**: Docker Compose starts Kafka infrastructure
2. **Producer**: Simulates HomePulse devices, sends data to Kafka
3. **Consumer**: Processes sensor data, generates alerts
4. **Stream Processor**: Performs real-time analytics
5. **Dashboard**: Consumes alerts/analytics, serves web interface
6. **Monitoring**: Kafka UI provides cluster monitoring

## Key Features

- **Real-time Processing**: Sub-second latency
- **Scalable**: Multiple consumers per topic
- **Fault Tolerant**: Kafka persistence and replication
- **Monitoring**: Built-in Kafka UI and custom dashboard
- **Extensible**: Easy to add new devices and analytics
