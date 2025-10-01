/**
 * Kafka Web Message Viewer - TypeScript Version
 * Web-based real-time Kafka message viewer
 */

import express, { Request, Response } from 'express';
import { Kafka } from 'kafkajs';
import config from '../config/config';
import path from 'path';
import { Component } from '../types';

interface Message {
  topic: string;
  partition: number;
  offset: string;
  key?: string;
  value: any;
  timestamp: string;
  headers?: Record<string, string> | undefined;
}

export class KafkaWebViewer implements Component {
  private app: express.Application;
  private PORT: number;
  private kafka: Kafka;
  private consumer: any;
  private isRunning: boolean = false;
  private messages: Message[] = [];
  private maxMessages: number = 1000;

  constructor() {
    this.app = express();
    this.PORT = config.WEB_VIEWER_PORT;

    this.kafka = new Kafka({
      clientId: 'kafka-web-viewer',
      brokers: config.KAFKA_BROKERS,
      retry: {
        initialRetryTime: 100,
        retries: 8,
        maxRetryTime: 30000,
      },
    });

    this.setupRoutes();
  }

  private setupRoutes(): void {
    // Serve static files
    this.app.use(express.static(path.join(__dirname, '../public')));

    // CORS middleware
    this.app.use((req: Request, res: Response, next) => {
      res.header('Access-Control-Allow-Origin', '*');
      res.header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
      res.header('Access-Control-Allow-Headers', 'Origin, X-Requested-With, Content-Type, Accept');
      if (req.method === 'OPTIONS') {
        res.sendStatus(200);
      } else {
        next();
      }
    });

    // API routes
    this.app.get('/api/messages', (req: Request, res: Response) => {
      const limit = parseInt(req.query['limit'] as string) || 50;
      const topic = req.query['topic'] as string;
      
      let filteredMessages = this.messages;
      
      if (topic) {
        filteredMessages = this.messages.filter(msg => msg.topic === topic);
      }
      
      const messages = filteredMessages
        .slice(-limit)
        .reverse(); // Most recent first
      
      res.json({
        messages,
        total: filteredMessages.length,
        topics: [...new Set(this.messages.map(msg => msg.topic))]
      });
    });

    this.app.get('/api/health', (_req: Request, res: Response) => {
      res.json({
        status: 'healthy',
        kafka_connected: this.isRunning,
        messages_count: this.messages.length,
        topics: [...new Set(this.messages.map(msg => msg.topic))]
      });
    });

    // Serve the web viewer
    this.app.get('/', (_req: Request, res: Response) => {
      res.sendFile(path.join(__dirname, '../public/kafka_web_viewer.html'));
    });
  }

  async start(): Promise<void> {
    try {
      console.log('🌐 Starting Kafka Web Viewer...');
      
      // Start the web server
      this.app.listen(this.PORT, () => {
        console.log(`👁️ Web Viewer available at: http://localhost:${this.PORT}`);
      });

      // Start Kafka consumer
      await this.startConsumer();
    } catch (error) {
      console.error('❌ Failed to start web viewer:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping Kafka Web Viewer...');
      
      this.isRunning = false;
      
      if (this.consumer) {
        await this.consumer.disconnect();
        console.log('✅ Web Viewer consumer disconnected from Kafka');
      }
    } catch (error) {
      console.error('❌ Error stopping web viewer:', error);
      throw error;
    }
  }

  private async startConsumer(): Promise<void> {
    try {
      this.consumer = this.kafka.consumer({
        groupId: 'web-viewer',
      });

      await this.consumer.connect();
      console.log('✅ Web Viewer connected to Kafka');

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
      await this.runConsumer();
    } catch (error) {
      console.error('❌ Error starting consumer:', error);
      throw error;
    }
  }

  private async runConsumer(): Promise<void> {
    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }: any) => {
        if (!this.isRunning) return;

        try {
          const messageData: Message = {
            topic,
            partition,
            offset: message.offset,
            key: message.key ? message.key.toString() : undefined,
            value: this.parseMessageValue(message.value.toString()),
            timestamp: new Date().toISOString(),
            headers: message.headers ? Object.fromEntries(
              Object.entries(message.headers).map(([k, v]) => [k, (v as any).toString()])
            ) : undefined
          };

          // Add message to the list
          this.messages.push(messageData);

          // Keep only the most recent messages
          if (this.messages.length > this.maxMessages) {
            this.messages.shift();
          }

          console.log(`📨 Received message from ${topic}: ${JSON.stringify(messageData.value).substring(0, 100)}...`);
        } catch (error) {
          console.error('❌ Error processing message:', error);
        }
      },
    });
  }

  private parseMessageValue(value: string): any {
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }
}

// Export for direct execution
if (require.main === module) {
  const webViewer = new KafkaWebViewer();
  webViewer.start().catch(console.error);
}

export default KafkaWebViewer;
