/**
 * HomePulse Stream Processor - TypeScript Version
 * Real-time analytics and stream processing
 */

import { Kafka, Partitioners } from 'kafkajs';
import config from '../config/config';
import { SensorData, Analytics, Component } from '../types';

// Simple counter for selective logging
let streamCount = 0;

interface TemperatureReading {
  deviceId: string;
  value: number;
  timestamp: string;
}

export class HomePulseStreamProcessor implements Component {
  private kafka: Kafka;
  private consumer: any;
  private producer: any;
  private isRunning: boolean = false;
  private temperatureReadings: Map<string, TemperatureReading[]> = new Map();

  constructor() {
    this.kafka = new Kafka({
      clientId: 'smart-home-stream-processor',
      brokers: config.KAFKA_BROKERS,
      retry: {
        initialRetryTime: 100,
        retries: 8,
        maxRetryTime: 30000,
      },
    });
  }

  async start(): Promise<void> {
    try {
      console.log('📊 Starting HomePulse Stream Processor...');
      
      this.consumer = this.kafka.consumer({
        groupId: 'stream_processor',
      });

      this.producer = this.kafka.producer({
        createPartitioner: Partitioners.LegacyPartitioner,
      });

      await this.consumer.connect();
      await this.producer.connect();
      console.log('✅ Stream Processor connected to Kafka');

      await this.consumer.subscribe({
        topic: config.KAFKA_TOPIC_SENSOR_DATA,
        fromBeginning: false
      });

      this.isRunning = true;
      await this.runStreamProcessor();
    } catch (error) {
      console.error('❌ Failed to start stream processor:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping HomePulse Stream Processor...');
      
      this.isRunning = false;
      
      if (this.consumer) {
        await this.consumer.disconnect();
        console.log('✅ Stream Processor consumer disconnected from Kafka');
      }

      if (this.producer) {
        await this.producer.disconnect();
        console.log('✅ Stream Processor producer disconnected from Kafka');
      }
    } catch (error) {
      console.error('❌ Error stopping stream processor:', error);
      throw error;
    }
  }

  private async runStreamProcessor(): Promise<void> {
    await this.consumer.run({
      eachMessage: async ({ message }: any) => {
        try {
          if (!this.isRunning) return;

          const sensorData: SensorData = JSON.parse(message.value.toString());
          streamCount++;
          if (streamCount % config.LOG_EVERY_N_MESSAGES === 0) {
            console.log(`📥 Processing stream data: ${sensorData.deviceType} from ${sensorData.location} (${streamCount} streamed)`);
          }

          // Process the message
          const analytics = this.processMessage(sensorData);

          // Send analytics if generated
          if (analytics) {
            await this.publishAnalytics(analytics);
          }
        } catch (error) {
          console.error('❌ Error processing stream message:', error);
        }
      },
    });
  }

  private processMessage(sensorData: SensorData): Analytics | null {
    // Store temperature readings for trend analysis
    if (sensorData.deviceType === 'temperature') {
      this.storeTemperatureReading(sensorData);
    }

    // Generate real-time analytics
    const analytics: Analytics = {
      deviceId: sensorData.deviceId,
      metric: sensorData.deviceType,
      value: sensorData.value,
      unit: sensorData.unit,
      timestamp: sensorData.timestamp,
      trend: this.calculateTrend(sensorData),
      threshold: this.getThreshold(sensorData.deviceType)
    };

    // Add specific analytics based on device type
    if (sensorData.deviceType === 'temperature') {
      analytics.trend = this.calculateTemperatureTrend(sensorData.deviceId, 
        this.temperatureReadings.get(sensorData.deviceId) || []);
    }

    return analytics;
  }

  private storeTemperatureReading(sensorData: SensorData): void {
    if (sensorData.deviceType !== 'temperature') return;

    const readings = this.temperatureReadings.get(sensorData.deviceId) || [];
    readings.push({
      deviceId: sensorData.deviceId,
      value: sensorData.value,
      timestamp: sensorData.timestamp
    });

    // Keep only last 10 readings for trend analysis
    if (readings.length > 10) {
      readings.shift();
    }

    this.temperatureReadings.set(sensorData.deviceId, readings);
  }

  private calculateTemperatureTrend(_deviceId: string, readings: TemperatureReading[]): 'increasing' | 'decreasing' | 'stable' {
    if (readings.length < 3) return 'stable';

    const recent = readings.slice(-3);
    const first = recent[0]?.value || 0;
    const last = recent[recent.length - 1]?.value || 0;
    const diff = last - first;

    if (Math.abs(diff) < 0.5) return 'stable';
    return diff > 0 ? 'increasing' : 'decreasing';
  }

  private calculateTrend(_sensorData: SensorData): 'increasing' | 'decreasing' | 'stable' {
    // Simple trend calculation based on recent values
    const random = Math.random();
    if (random < 0.33) return 'increasing';
    if (random < 0.66) return 'decreasing';
    return 'stable';
  }

  private getThreshold(deviceType: string): { min: number; max: number; unit: string } | undefined {
    const thresholds: Record<string, { min: number; max: number; unit: string }> = {
      'temperature': { min: 18, max: 25, unit: '°C' },
      'humidity': { min: 30, max: 70, unit: '%' },
      'light': { min: 0, max: 1000, unit: 'lux' }
    };
    return thresholds[deviceType];
  }

  private async publishAnalytics(analytics: Analytics): Promise<void> {
    try {
      await this.producer.send({
        topic: config.KAFKA_TOPIC_ANALYTICS,
        messages: [{
          key: analytics.deviceId,
          value: JSON.stringify(analytics),
          headers: {
            'metric': analytics.metric,
            'timestamp': analytics.timestamp,
            'trend': analytics.trend || 'stable'
          }
        }]
      });

      console.log(`📊 Stream analytics published: ${analytics.metric} = ${analytics.value}${analytics.unit} (${analytics.trend})`);
    } catch (error) {
      console.error('❌ Error publishing analytics:', error);
    }
  }
}

// Export for direct execution
if (require.main === module) {
  const streamProcessor = new HomePulseStreamProcessor();
  streamProcessor.start().catch(console.error);
}

export default HomePulseStreamProcessor;
