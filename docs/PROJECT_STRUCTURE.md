# 📁 Project Structure

This document explains the modular folder structure of the HomePulse project.

## 🏗️ Directory Layout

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
├── 📁 docs/                        # Documentation
│   ├── 🏗️ ARCHITECTURE.md          # System architecture
│   └── 📁 PROJECT_STRUCTURE.md     # This file
│
├── 📁 examples/                    # Example usage (empty)
├── 📁 tests/                       # Test files (empty)
└── 📁 node_modules/                # Dependencies
```

## 🎯 Component Organization

### 📁 `src/components/` - Core Kafka Components
These are the main business logic components that handle Kafka operations:

- **`producer.js`** - Simulates HomePulse devices and sends sensor data to Kafka
- **`consumer.js`** - Processes sensor data, generates alerts, and maintains analytics
- **`stream_processor.js`** - Performs real-time stream processing and analytics

### 📁 `src/services/` - Web Services
These provide user interfaces and external access points:

- **`dashboard.js`** - Main web dashboard with real-time monitoring
- **`kafka_realtime_viewer.js`** - Terminal-based message viewer
- **`kafka_web_viewer.js`** - Web-based message viewer

### 📁 `src/config/` - Configuration
Centralized configuration management:

- **`config.js`** - All application configuration (Kafka brokers, topics, ports, etc.)

### 📁 `src/public/` - Static Assets
Frontend assets for web interfaces:

- **`dashboard.html`** - Main dashboard HTML interface

## 🔧 Class-Based Architecture

Each component is implemented as a class with consistent methods:

```javascript
class ComponentName {
  constructor() {
    // Initialize configuration and state
  }

  async start() {
    // Start the component
  }

  async stop() {
    // Gracefully stop the component
  }
}
```

## 🚀 Entry Points

### Main Application
```bash
npm start                    # Start all components
node src/index.js           # Direct execution
```

### Individual Components
```bash
npm run producer            # Start only producer
npm run consumer            # Start only consumer
npm run stream-processor    # Start only stream processor
npm run dashboard           # Start only dashboard
npm run viewer              # Start terminal viewer
npm run web-viewer          # Start web viewer
```

### Legacy Launcher
```bash
npm run launcher            # Use legacy run_all.js script
```

## 📦 Module Dependencies

```
src/index.js
├── components/producer.js
├── components/consumer.js
├── components/stream_processor.js
├── services/dashboard.js
├── services/kafka_realtime_viewer.js
└── services/kafka_web_viewer.js

All components depend on:
└── config/config.js
```

## 🎯 Benefits of This Structure

### ✅ **Modularity**
- Each component is self-contained
- Easy to test individual components
- Clear separation of concerns

### ✅ **Maintainability**
- Consistent class structure
- Centralized configuration
- Easy to add new components

### ✅ **Scalability**
- Components can be deployed independently
- Easy to add new services
- Clear dependency management

### ✅ **Developer Experience**
- Intuitive folder structure
- Consistent naming conventions
- Easy to navigate and understand

## 🔄 Adding New Components

To add a new component:

1. **Create the component file** in appropriate folder:
   - `src/components/` for Kafka components
   - `src/services/` for web services

2. **Follow the class pattern**:
   ```javascript
   class NewComponent {
     constructor() { /* setup */ }
     async start() { /* start logic */ }
     async stop() { /* cleanup */ }
   }
   ```

3. **Update package.json** scripts if needed

4. **Import in src/index.js** if it should start automatically

## 🎉 Best Practices

- **Keep components focused** - Each component should have a single responsibility
- **Use consistent naming** - Follow the established patterns
- **Handle errors gracefully** - Always include try/catch blocks
- **Document your code** - Add JSDoc comments for methods
- **Test individually** - Each component should work standalone
