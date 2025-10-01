/**
 * HomePulse Consumer - TypeScript Version
 * Processes sensor data and generates alerts
 */

import { Kafka, Partitioners } from 'kafkajs';
import config from '../config/config';
import { SensorData, Alert, Analytics, Component } from '../types';

// Simple counter for selective logging
let processCount = 0;

export class HomePulseConsumer implements Component {
  private kafka: Kafka;
  private consumer: any;
  private producer: any;
  private isRunning: boolean = false;
  private groupId: string;

  constructor(groupId: string = 'smart-home-processor') {
    this.groupId = groupId;
    this.kafka = new Kafka({
      clientId: 'smart-home-consumer',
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
      console.log('🔄 Starting HomePulse Consumer...');
      
      this.consumer = this.kafka.consumer({
        groupId: this.groupId,
      });

      this.producer = this.kafka.producer({
        createPartitioner: Partitioners.LegacyPartitioner,
      });

      await this.consumer.connect();
      await this.producer.connect();
      console.log('✅ Consumer connected to Kafka');

      await this.consumer.subscribe({
        topic: config.KAFKA_TOPIC_SENSOR_DATA,
        fromBeginning: false
      });

      this.isRunning = true;
      await this.runConsumer();
    } catch (error) {
      console.error('❌ Failed to start consumer:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping HomePulse Consumer...');
      
      this.isRunning = false;
      
      if (this.consumer) {
        await this.consumer.disconnect();
        console.log('✅ Consumer disconnected from Kafka');
      }

      if (this.producer) {
        await this.producer.disconnect();
        console.log('✅ Producer disconnected from Kafka');
      }
    } catch (error) {
      console.error('❌ Error stopping consumer:', error);
      throw error;
    }
  }

  private async runConsumer(): Promise<void> {
    await this.consumer.run({
      eachMessage: async ({ message }: any) => {
        try {
          if (!this.isRunning) return;

          const sensorData: SensorData = JSON.parse(message.value.toString());
          processCount++;
          if (processCount % config.LOG_EVERY_N_MESSAGES === 0) {
            console.log(`📥 Processing ${sensorData.deviceType} data from ${sensorData.location}: ${sensorData.value}${sensorData.unit} (${processCount} processed)`);
          }

          // Process sensor data
          const processedData = this.processSensorData(sensorData);

          // Send analytics
          if (processedData.analytics) {
            await this.sendAnalytics(processedData.analytics);
          }

          // Send alerts
          if (processedData.alerts && processedData.alerts.length > 0) {
            for (const alert of processedData.alerts) {
              await this.sendAlert(alert);
            }
          }
        } catch (error) {
          console.error('❌ Error processing message:', error);
        }
      },
    });
  }

  private processSensorData(sensorData: SensorData): { analytics?: Analytics | undefined; alerts?: Alert[] | undefined } {
    const alerts: Alert[] = [];
    let analytics: Analytics | undefined;

    // Generate analytics
    analytics = {
      deviceId: sensorData.deviceId,
      metric: sensorData.deviceType,
      value: sensorData.value,
      unit: sensorData.unit,
      timestamp: sensorData.timestamp,
      trend: this.calculateTrend(sensorData.deviceType),
      threshold: this.getThreshold(sensorData.deviceType)
    };

    // Generate alerts based on sensor type and values
    if (sensorData.deviceType === 'temperature') {
      if (sensorData.value > 30) {
        alerts.push(this.generateAlert('temperature', 'high', 
          `High temperature detected: ${sensorData.value}${sensorData.unit}`, 
          sensorData.deviceId, sensorData.location));
      } else if (sensorData.value < 10) {
        alerts.push(this.generateAlert('temperature', 'high', 
          `Low temperature detected: ${sensorData.value}${sensorData.unit}`, 
          sensorData.deviceId, sensorData.location));
      }
    } else if (sensorData.deviceType === 'motion') {
      if (sensorData.value === 1) {
        alerts.push(this.generateAlert('motion', 'medium', 
          `Motion detected in ${sensorData.location}`, 
          sensorData.deviceId, sensorData.location));
      }
    } else if (sensorData.deviceType === 'door' || sensorData.deviceType === 'window') {
      if (sensorData.value === 1) {
        alerts.push(this.generateAlert('security', 'high', 
          `${sensorData.deviceType} opened in ${sensorData.location}`, 
          sensorData.deviceId, sensorData.location));
      }
    } else if (sensorData.deviceType === 'humidity') {
      if (sensorData.value > 80) {
        alerts.push(this.generateAlert('maintenance', 'medium', 
          `High humidity detected: ${sensorData.value}${sensorData.unit}`, 
          sensorData.deviceId, sensorData.location));
      }
    }

    // Check battery level
    if (sensorData.batteryLevel && sensorData.batteryLevel < 20) {
      alerts.push(this.generateAlert('maintenance', 'low', 
        `Low battery: ${sensorData.batteryLevel}%`, 
        sensorData.deviceId, sensorData.location));
    }

    return { analytics, alerts: alerts.length > 0 ? alerts : undefined };
  }

  private calculateTrend(_deviceType: string): 'increasing' | 'decreasing' | 'stable' {
    // Simple trend calculation - in real implementation, you'd store historical data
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

  private generateAlert(type: string, severity: 'low' | 'medium' | 'high' | 'critical', 
                       message: string, deviceId: string, location: string): Alert {
    return {
      id: `alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      type: type as any,
      severity,
      message,
      deviceId,
      location,
      timestamp: new Date().toISOString(),
      acknowledged: false,
      resolved: false
    };
  }

  private async sendAlert(alert: Alert): Promise<void> {
    try {
      await this.producer.send({
        topic: config.KAFKA_TOPIC_ALERTS,
        messages: [{
          key: alert.deviceId,
          value: JSON.stringify(alert),
          headers: {
            'alert-type': alert.type,
            'severity': alert.severity,
            'timestamp': alert.timestamp
          }
        }]
      });

      console.log(`🚨 Alert sent: ${alert.message}`);
    } catch (error) {
      console.error('❌ Error sending alert:', error);
    }
  }

  private async sendAnalytics(analytics: Analytics): Promise<void> {
    try {
      await this.producer.send({
        topic: config.KAFKA_TOPIC_ANALYTICS,
        messages: [{
          key: analytics.deviceId,
          value: JSON.stringify(analytics),
          headers: {
            'metric': analytics.metric,
            'timestamp': analytics.timestamp
          }
        }]
      });

      console.log(`📊 Analytics sent: ${analytics.metric} = ${analytics.value}${analytics.unit}`);
    } catch (error) {
      console.error('❌ Error sending analytics:', error);
    }
  }
}

// Export for direct execution
if (require.main === module) {
  const consumer = new HomePulseConsumer();
  consumer.start().catch(console.error);
}

export default HomePulseConsumer;
