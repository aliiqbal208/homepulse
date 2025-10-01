/**
 * Kafka Real-time Message Viewer - TypeScript Version
 * Terminal-based real-time Kafka message viewer
 */

import { Kafka } from 'kafkajs';
import config from '../config/config';
import { Component } from '../types';

export class KafkaRealtimeViewer implements Component {
  private kafka: Kafka;
  private consumer: any;
  private isRunning: boolean = false;

  constructor() {
    this.kafka = new Kafka({
      clientId: 'kafka-realtime-viewer',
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
      console.log('👁️ Starting Kafka Real-time Viewer...');
      
      this.consumer = this.kafka.consumer({
        groupId: 'realtime-viewer',
      });

      await this.consumer.connect();
      console.log('✅ Real-time Viewer connected to Kafka');

      // Subscribe to all topics
      await this.consumer.subscribe({
        topics: [
          config.KAFKA_TOPIC_SENSOR_DATA,
          config.KAFKA_TOPIC_ALERTS,
          config.KAFKA_TOPIC_ANALYTICS
        ],
        fromBeginning: false
      });

      this.isRunning = true;
      await this.runViewer();
    } catch (error) {
      console.error('❌ Failed to start real-time viewer:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping Kafka Real-time Viewer...');
      
      this.isRunning = false;
      
      if (this.consumer) {
        await this.consumer.disconnect();
        console.log('✅ Real-time Viewer disconnected from Kafka');
      }
    } catch (error) {
      console.error('❌ Error stopping real-time viewer:', error);
      throw error;
    }
  }

  private async runViewer(): Promise<void> {
    console.log('📡 Listening for messages... (Press Ctrl+C to stop)');
    console.log('=' .repeat(80));

    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }: any) => {
        if (!this.isRunning) return;

        const timestamp = new Date().toLocaleTimeString();
        const key = message.key ? message.key.toString() : 'N/A';
        const value = message.value.toString();

        console.log(`\n[${timestamp}] Topic: ${topic} | Partition: ${partition} | Key: ${key}`);
        console.log('─'.repeat(80));
        
        try {
          const parsedValue = JSON.parse(value);
          console.log(JSON.stringify(parsedValue, null, 2));
        } catch {
          console.log(value);
        }
        
        console.log('─'.repeat(80));
      },
    });
  }
}

// Export for direct execution
if (require.main === module) {
  const viewer = new KafkaRealtimeViewer();
  viewer.start().catch(console.error);
}

export default KafkaRealtimeViewer;
