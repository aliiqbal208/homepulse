/**
 * HomePulse Producer - TypeScript Version
 * Simulates HomePulse devices and sends sensor data to Kafka
 */

import { Kafka, Partitioners } from 'kafkajs';
import config from '../config/config';
import { SensorData, Component } from '../types';

// Simple counter for selective logging
let messageCount = 0;

interface Device {
  id: string;
  type: 'temperature' | 'motion' | 'light' | 'humidity' | 'door' | 'window';
  location: string;
  minValue: number;
  maxValue: number;
  unit: string;
}

export class HomePulseProducer implements Component {
  private kafka: Kafka;
  private producer: any;
  private isRunning: boolean = false;
  private intervalId: NodeJS.Timeout | null = null;

  private devices: Device[] = [
    { id: 'temp-001', type: 'temperature', location: 'Living Room', minValue: 18, maxValue: 25, unit: '°C' },
    { id: 'temp-002', type: 'temperature', location: 'Bedroom', minValue: 16, maxValue: 22, unit: '°C' },
    { id: 'motion-001', type: 'motion', location: 'Living Room', minValue: 0, maxValue: 1, unit: 'detected' },
    { id: 'motion-002', type: 'motion', location: 'Kitchen', minValue: 0, maxValue: 1, unit: 'detected' },
    { id: 'light-001', type: 'light', location: 'Living Room', minValue: 0, maxValue: 1000, unit: 'lux' },
    { id: 'light-002', type: 'light', location: 'Bedroom', minValue: 0, maxValue: 1000, unit: 'lux' },
    { id: 'humidity-001', type: 'humidity', location: 'Living Room', minValue: 30, maxValue: 70, unit: '%' },
    { id: 'door-001', type: 'door', location: 'Front Door', minValue: 0, maxValue: 1, unit: 'open' },
    { id: 'window-001', type: 'window', location: 'Living Room', minValue: 0, maxValue: 1, unit: 'open' },
    { id: 'window-002', type: 'window', location: 'Bedroom', minValue: 0, maxValue: 1, unit: 'open' }
  ];

  constructor() {
    this.kafka = new Kafka({
      clientId: 'smart-home-producer',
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
      console.log('🏠 Starting HomePulse Producer...');
      
      this.producer = this.kafka.producer({
        createPartitioner: Partitioners.LegacyPartitioner,
      });

      await this.producer.connect();
      console.log('✅ Producer connected to Kafka');

      this.isRunning = true;
      this.startSimulation();
      
      console.log('🏠 Starting HomePulse Simulation for 5 minutes...');
    } catch (error) {
      console.error('❌ Failed to start producer:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping HomePulse Producer...');
      
      this.isRunning = false;
      
      if (this.intervalId) {
        clearInterval(this.intervalId);
        this.intervalId = null;
      }

      if (this.producer) {
        await this.producer.disconnect();
        console.log('✅ Producer disconnected from Kafka');
      }
    } catch (error) {
      console.error('❌ Error stopping producer:', error);
      throw error;
    }
  }

  private startSimulation(): void {
    this.intervalId = setInterval(async () => {
      if (!this.isRunning) return;

      try {
        const device = this.devices[Math.floor(Math.random() * this.devices.length)];
        if (!device) return;
        
        const sensorData = this.generateSensorData(device);
        
        await this.producer.send({
          topic: config.KAFKA_TOPIC_SENSOR_DATA,
          messages: [{
            key: device.id,
            value: JSON.stringify(sensorData),
            headers: {
              'device-type': device.type,
              'location': device.location,
              'timestamp': sensorData.timestamp
            }
          }]
        });

        messageCount++;
        if (messageCount % config.LOG_EVERY_N_MESSAGES === 0) {
          console.log(`📡 Sent ${device.type} data from ${device.location}: ${sensorData.value}${sensorData.unit} (${messageCount} messages sent)`);
        }
      } catch (error) {
        console.error('❌ Error sending message:', error);
      }
    }, config.PRODUCER_INTERVAL);
  }

  private generateSensorData(device: Device): SensorData {
    const now = new Date();
    const value = Math.random() * (device.maxValue - device.minValue) + device.minValue;
    
    // Add some realistic variations
    let adjustedValue = value;
    if (device.type === 'temperature') {
      // Temperature varies throughout the day
      const hour = now.getHours();
      const dailyVariation = Math.sin((hour - 6) * Math.PI / 12) * 2;
      adjustedValue = value + dailyVariation;
    } else if (device.type === 'motion') {
      // Motion is more likely during certain hours
      const hour = now.getHours();
      const motionProbability = (hour >= 6 && hour <= 23) ? 0.3 : 0.1;
      adjustedValue = Math.random() < motionProbability ? 1 : 0;
    } else if (device.type === 'light') {
      // Light levels vary with time of day
      const hour = now.getHours();
      const lightVariation = Math.sin((hour - 6) * Math.PI / 12) * 200 + 100;
      adjustedValue = Math.max(0, lightVariation + (Math.random() - 0.5) * 100);
    }

    return {
      deviceId: device.id,
      deviceType: device.type,
      location: device.location,
      value: Math.round(adjustedValue * 100) / 100,
      unit: device.unit,
      timestamp: now.toISOString(),
      status: 'active',
      batteryLevel: Math.floor(Math.random() * 40) + 60, // 60-100%
      signalStrength: Math.floor(Math.random() * 30) + 70 // 70-100%
    };
  }

  async runSimulation(durationMinutes: number = 5): Promise<void> {
    console.log(`🏠 Running simulation for ${durationMinutes} minutes...`);
    
    await this.start();
    
    setTimeout(async () => {
      console.log('⏰ Simulation time completed');
      await this.stop();
    }, durationMinutes * 60 * 1000);
  }
}

// Export for direct execution
if (require.main === module) {
  const producer = new HomePulseProducer();
  producer.runSimulation(5).catch(console.error);
}

export default HomePulseProducer;
