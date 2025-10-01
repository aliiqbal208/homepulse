# 💓 HomePulse

A real-time HomePulse monitoring system built with Apache Kafka, Node.js, and TypeScript. This project demonstrates event-driven architecture, real-time data processing, and microservices communication using Kafka as the message broker with full type safety.

## 🌟 Features

- **📡 Real-time Sensor Data** - Simulates HomePulse devices (temperature, motion, doors, lights)
- **🔄 Event-driven Processing** - Asynchronous message processing with Kafka
- **📊 Live Analytics** - Real-time data aggregation and insights
- **🚨 Smart Alerts** - Automated alert generation based on sensor thresholds
- **🌐 Web Dashboard** - Interactive dashboard with real-time updates
- **📤 Manual Event Sender** - Send custom events through the web interface
- **👁️ Live Message Viewer** - Real-time Kafka message monitoring
- **🐳 Docker Ready** - Complete Kafka infrastructure with Docker Compose
- **🔒 Type Safety** - Full TypeScript implementation with strict type checking

## 🛠️ Tech Stack

### **Backend & Core**
- **Node.js** (v14+) - JavaScript runtime
- **TypeScript** - Type-safe JavaScript with strict configuration
- **Apache Kafka** - Distributed event streaming platform
- **KafkaJS** - Official Kafka client for Node.js
- **Express.js** - Web application framework

### **Data & Messaging**
- **Kafka Topics** - Event streaming and message queuing
- **JSON** - Data serialization format
- **Real-time Processing** - Stream processing and analytics

### **Frontend & UI**
- **HTML5** - Modern web markup
- **CSS3** - Styling with gradients and animations
- **JavaScript (ES6+)** - Client-side functionality
- **Responsive Design** - Mobile-friendly interface

### **Infrastructure & DevOps**
- **Docker** - Containerization
- **Docker Compose** - Multi-container orchestration
- **Zookeeper** - Kafka coordination service
- **Kafka UI** - Web-based Kafka management

### **Development Tools**
- **TypeScript Compiler** - Type checking and compilation
- **ts-node** - TypeScript execution for development
- **Nodemon** - Auto-restart during development
- **ESLint** - Code linting (recommended)

### **Authentication & Security**
- **Session-based Auth** - Token-based authentication
- **CORS** - Cross-origin resource sharing
- **Input Validation** - Request validation and sanitization

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   HomePulse     │    │   Kafka Broker  │    │   Web Dashboard │
│   Devices       │───▶│   (Message      │───▶│   (Real-time    │
│   (Producer)    │    │    Broker)      │    │    Monitoring)  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │
                                ▼
                       ┌─────────────────┐
                       │   Data          │
                       │   Processors    │
                       │   (Consumers)   │
                       └─────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- **Node.js** (v14 or higher)
- **TypeScript** (v4.0+) - Installed automatically with dependencies
- **Docker** and **Docker Compose**
- **Git**

### 1. Clone the Repository

```bash
git clone https://github.com/yourusername/homepulse.git
cd homepulse
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Start Kafka Infrastructure

```bash
docker-compose up -d
```

### 4. Run the Application

```bash
# Start all components (recommended)
npm start

# Or start individual components
npm run producer            # Start sensor data simulation
npm run consumer            # Start data processing
npm run stream-processor    # Start real-time analytics
npm run dashboard           # Start web dashboard
npm run viewer              # Start terminal message viewer
npm run web-viewer          # Start web message viewer

# Legacy launcher (alternative)
npm run launcher
```

### 5. Access the Interfaces

- **🏠 Main Dashboard**: http://localhost:5000
  - **Login Credentials**: 
    - Username: `admin` | Password: `admin123`
    - Username: `user` | Password: `user123`
    - Username: `demo` | Password: `demo123`
- **👁️ Live Message Viewer**: http://localhost:3001
- **🔍 Kafka UI**: http://localhost:8080

## 🔐 Authentication

The dashboard is protected with a simple authentication system. Use any of these credentials to access:

| **Username** | **Password** | **Role** | **Description** |
|--------------|--------------|----------|-----------------|
| `admin` | `admin123` | Administrator | Full access to all features |
| `user` | `user123` | Regular User | Standard dashboard access |
| `demo` | `demo123` | Demo User | Limited access for testing |

> **Note**: These are hardcoded demo credentials. In production, implement proper user management and database storage.

## 📁 Project Structure

```
homepulse/
├── 📄 README.md                    # Project documentation
├── 📄 LICENSE                      # MIT License
├── 🚫 .gitignore                   # Git ignore rules
├── 📦 package.json                 # Node.js dependencies & scripts
├── 🐳 docker-compose.yml           # Kafka infrastructure
│
├── 📁 src/                         # Source code
│   ├── 📄 index.js                 # Main entry point
│   │
│   ├── 📁 components/              # Core Kafka components
│   │   ├── 📡 producer.js          # HomePulse device simulator
│   │   ├── 🔄 consumer.js          # Data processor and alert generator
│   │   └── 📊 stream_processor.js  # Real-time analytics engine
│   │
│   ├── 📁 services/                # Web services and viewers
│   │   ├── 🌐 dashboard.js         # Web dashboard server
│   │   ├── 👁️ kafka_realtime_viewer.js  # Terminal message viewer
│   │   └── 🌐 kafka_web_viewer.js  # Web-based message viewer
│   │
│   ├── 📁 config/                  # Configuration files
│   │   └── ⚙️ config.js            # Application configuration
│   │
│   └── 📁 public/                  # Static web assets
│       └── 📄 dashboard.html       # Dashboard frontend
│
├── 📁 scripts/                     # Utility scripts
│   └── 🚀 run_all.js               # Legacy launcher script
│
└── 📁 docs/                        # Documentation
    ├── 🏗️ ARCHITECTURE.md          # System architecture
    └── 📁 PROJECT_STRUCTURE.md     # Project structure guide
```

## 🔧 Components

### 📡 Producer (`producer.js`)
- Simulates HomePulse devices (temperature, motion, doors, lights, humidity)
- Sends sensor data to Kafka topics
- Configurable device types and locations
- Realistic data patterns and intervals

### 🔄 Consumer (`consumer.js`)
- Processes incoming sensor data
- Generates smart alerts based on thresholds
- Maintains device health metrics
- Publishes processed data to analytics topic

### 📊 Stream Processor (`stream_processor.js`)
- Real-time data aggregation
- Window-based analytics (temperature trends, occupancy patterns)
- Energy usage calculations
- Device health monitoring

### 🌐 Dashboard (`dashboard.js`)
- Web-based monitoring interface
- Real-time data visualization
- Manual event sender
- System status monitoring
- Auto-refresh capabilities

### 👁️ Message Viewers
- **Terminal Viewer**: `node kafka_realtime_viewer.js`
- **Web Viewer**: http://localhost:3001
- Live message monitoring from all Kafka topics
- Message filtering and search

## 🎯 Use Cases

- **🏠 HomePulse Monitoring** - Real-time sensor data processing
- **📊 IoT Analytics** - Data aggregation and insights
- **🚨 Alert Systems** - Automated notification generation
- **🔄 Event-driven Architecture** - Microservices communication
- **📈 Real-time Dashboards** - Live data visualization
- **🧪 Kafka Learning** - Hands-on Kafka experience

## 🛠️ Configuration

### Environment Variables

```bash
# Kafka Configuration
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC_SENSOR_DATA=sensor-data
KAFKA_TOPIC_ALERTS=alerts
KAFKA_TOPIC_ANALYTICS=analytics

# Dashboard Configuration
FLASK_HOST=0.0.0.0
FLASK_PORT=5000
```

### Device Configuration

Edit `producer.js` to customize:
- Device types and locations
- Data generation intervals
- Sensor value ranges
- Alert thresholds

## 📊 Monitoring

### Kafka Topics

- **`sensor-data`** - Raw sensor readings
- **`alerts`** - Generated alerts and notifications
- **`analytics`** - Processed analytics data

### Metrics Available

- Message throughput
- Processing latency
- Alert generation rate
- Device health status
- Temperature trends
- Occupancy patterns

## 🔍 Troubleshooting

### Common Issues

1. **Kafka Connection Refused**
   ```bash
   # Check if Kafka is running
   docker ps
   
   # Restart Kafka
   docker-compose down && docker-compose up -d
   ```

2. **Port Already in Use**
   ```bash
   # Kill processes on port 5000
   lsof -ti:5000 | xargs kill -9
   ```

3. **Consumer Group Issues**
   ```bash
   # Reset consumer groups
   docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets --to-earliest --group smart-home-processor --topic sensor-data --execute
   ```

## 🚀 Advanced Usage

### Custom Event Sending

Use the web dashboard to send custom events:

1. Open http://localhost:5000
2. Select topic from dropdown
3. Load template or write custom JSON
4. Add optional event key
5. Send event to Kafka

### Scaling the System

- **Multiple Consumers**: Run multiple consumer instances
- **Partitioning**: Increase topic partitions for parallel processing
- **Load Balancing**: Distribute consumers across partitions

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Apache Kafka** - Distributed streaming platform
- **KafkaJS** - Node.js Kafka client
- **Express.js** - Web framework
- **Docker** - Containerization platform

## 📞 Support

If you have any questions or need help:

- 📧 Create an issue on GitHub
- 📖 Check the [Architecture Guide](ARCHITECTURE.md)
- 🔍 Review the troubleshooting section

---

**Happy Streaming! 💓**

*Built with ❤️ using Apache Kafka and Node.js*