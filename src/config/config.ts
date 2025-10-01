/**
 * Configuration for HomePulse Kafka Application
 */

export interface Config {
  KAFKA_BROKERS: string[];
  KAFKA_TOPIC_SENSOR_DATA: string;
  KAFKA_TOPIC_ALERTS: string;
  KAFKA_TOPIC_ANALYTICS: string;
  FLASK_PORT: number;
  DASHBOARD_PORT: number;
  WEB_VIEWER_PORT: number;
  PRODUCER_INTERVAL: number;
  SIMULATION_DURATION: number;
  LOG_EVERY_N_MESSAGES: number;
}

const config: Config = {
  // Kafka Configuration
  KAFKA_BROKERS: ['localhost:9092'],
  KAFKA_TOPIC_SENSOR_DATA: 'sensor-data',
  KAFKA_TOPIC_ALERTS: 'alerts',
  KAFKA_TOPIC_ANALYTICS: 'analytics',

  // Server Ports
  FLASK_PORT: 5000,
  DASHBOARD_PORT: 5000,
  WEB_VIEWER_PORT: 3001,

  // Simulation Settings
  PRODUCER_INTERVAL: 5000, // 10 seconds
  SIMULATION_DURATION: 5, // 5 minutes
  LOG_EVERY_N_MESSAGES: 1, // Log every 3rd message instead of every message
};

export default config;
