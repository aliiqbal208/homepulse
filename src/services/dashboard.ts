/**
 * Express.js Web Dashboard for HomePulse Application - TypeScript Version
 * Provides a web interface to view real-time data and analytics
 */

import express, { Request, Response, NextFunction } from 'express';
import { Kafka, Partitioners } from 'kafkajs';
import config from '../config/config';
import authService from '../utils/auth';
import path from 'path';
import { 
  DashboardData, 
  Analytics, 
  Alert, 
  SensorData, 
  Component, 
  LoginResponse, 
  ManualEvent,
  StatusResponse
} from '../types';

export class Dashboard implements Component {
  private app: express.Application;
  private PORT: number;
  private kafka: Kafka;
  private analyticsConsumer: any;
  private alertsConsumer: any;
  private sensorConsumer: any;
  private producer: any;
  private isConsumersRunning: boolean = false;
  private isSimulationRunning: boolean = false;
  private simulationComponents: Map<string, Component> = new Map();
  private dashboardData: DashboardData = {
    analytics: {},
    alerts: [],
    sensorData: [],
    lastUpdated: new Date().toISOString()
  };

  constructor() {
    this.app = express();
    this.PORT = config.DASHBOARD_PORT;

    this.kafka = new Kafka({
      clientId: 'dashboard-service',
      brokers: config.KAFKA_BROKERS,
      retry: {
        initialRetryTime: 100,
        retries: 8,
        maxRetryTime: 30000,
      },
    });

    this.setupMiddleware();
    this.setupRoutes();
  }

  private setupMiddleware(): void {
    // Body parsing middleware
    this.app.use(express.json());
    this.app.use(express.urlencoded({ extended: true }));

    // CORS middleware
    this.app.use((req: Request, res: Response, next: NextFunction) => {
      res.header('Access-Control-Allow-Origin', '*');
      res.header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
      res.header('Access-Control-Allow-Headers', 'Origin, X-Requested-With, Content-Type, Accept, Authorization');
      if (req.method === 'OPTIONS') {
        res.sendStatus(200);
      } else {
        next();
      }
    });

    // Authentication middleware
    const authenticateToken = (req: Request, res: Response, next: NextFunction): void => {
      const token = req.headers.authorization?.split(' ')[1] || 
                   req.query['token'] as string || 
                   req.body['token'];
      
      if (!token) {
        res.status(401).json({ message: 'Access token required' });
        return;
      }

      const user = authService.validateSession(token);
      if (!user) {
        // Stop simulation if token is invalid/expired
        if (this.isSimulationRunning) {
          this.stopSimulation().catch(error => {
            console.error('Error stopping simulation on token validation failure:', error);
          });
        }
        res.status(401).json({ message: 'Invalid or expired token' });
        return;
      }

      req.user = user;
      next();
    };

    // Store middleware for use in routes
    (this as any).authenticateToken = authenticateToken;
  }

  private setupRoutes(): void {
    // Public routes (no authentication required)
    this.app.get('/', (_req: Request, res: Response) => {
      res.sendFile(path.join(__dirname, '../public/login.html'));
    });

    this.app.get('/login', (_req: Request, res: Response) => {
      res.sendFile(path.join(__dirname, '../public/login.html'));
    });

    // Authentication routes
    this.app.post('/api/auth/login', (req: Request, res: Response) => {
      const { username, password } = req.body;
      
      if (!username || !password) {
        res.status(400).json({ message: 'Username and password are required' });
        return;
      }

      const user = authService.authenticate(username, password);
      if (!user) {
        res.status(401).json({ message: 'Invalid username or password' });
        return;
      }

      const token = authService.createSession(user);
      
      const response: LoginResponse = {
        success: true,
        message: 'Login successful',
        token,
        user
      };

      res.json(response);
    });

    this.app.post('/api/auth/logout', async (req: Request, res: Response) => {
      const token = req.headers.authorization?.split(' ')[1];
      if (token) {
        authService.destroySession(token);
      }
      
      // Stop simulation if running
      if (this.isSimulationRunning) {
        try {
          await this.stopSimulation();
          console.log('🛑 Simulation stopped due to logout');
        } catch (error) {
          console.error('Error stopping simulation on logout:', error);
        }
      }
      
      res.json({ success: true, message: 'Logged out successfully' });
    });

    this.app.get('/api/auth/me', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json({ user: _req.user });
    });

    // Protected routes (authentication required)
    this.app.get('/dashboard', (_req: Request, res: Response) => {
      res.sendFile(path.join(__dirname, '../public/dashboard.html'));
    });

    // Protected API routes (authentication required)
    this.app.get('/api/analytics', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json(this.dashboardData.analytics);
    });

    this.app.get('/api/alerts', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json(this.dashboardData.alerts);
    });

    this.app.get('/api/sensor-data', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json(this.dashboardData.sensorData);
    });

    this.app.get('/api/status', (this as any).authenticateToken, (req: Request, res: Response) => {
      const response: StatusResponse = {
        status: 'healthy',
        consumers_running: this.isConsumersRunning,
        last_updated: this.dashboardData.lastUpdated,
        data_counts: {
          analytics: Object.keys(this.dashboardData.analytics).length,
          alerts: this.dashboardData.alerts.length,
          sensor_data: this.dashboardData.sensorData.length
        },
        user: req.user
      };
      res.json(response);
    });

    this.app.get('/api/health', (_req: Request, res: Response) => {
      res.json({
        status: 'healthy',
        kafka_connected: true,
        topics: [config.KAFKA_TOPIC_ANALYTICS, config.KAFKA_TOPIC_ALERTS]
      });
    });

    // Manual event sender endpoint (protected)
    this.app.post('/api/send-event', (this as any).authenticateToken, async (req: Request, res: Response) => {
      try {
        const { topic, key, payload }: ManualEvent = req.body;
        
        if (!topic || !payload) {
          res.status(400).json({ 
            success: false, 
            error: 'Topic and payload are required' 
          });
          return;
        }

        if (!this.producer) {
          res.status(500).json({ 
            success: false, 
            error: 'Producer not available' 
          });
          return;
        }

        const result = await this.producer.send({
          topic,
          messages: [{
            key: key || null,
            value: JSON.stringify(payload),
            headers: {
              'source': 'manual',
              'timestamp': new Date().toISOString()
            }
          }]
        });

        res.json({
          success: true,
          message: 'Event sent successfully',
          topic: result[0].topicName,
          partition: result[0].partition,
          offset: result[0].messages[0].offset
        });
      } catch (error: any) {
        console.error('Error sending manual event:', error);
        res.status(500).json({
          success: false,
          error: error.message,
          details: error.message
        });
      }
    });

    // Get available topics and event templates (protected)
    this.app.get('/api/event-templates', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json({
        topics: [
          { value: config.KAFKA_TOPIC_SENSOR_DATA, label: 'Sensor Data' },
          { value: config.KAFKA_TOPIC_ALERTS, label: 'Alerts' },
          { value: config.KAFKA_TOPIC_ANALYTICS, label: 'Analytics' }
        ],
        templates: {
          'sensor-data': {
            name: 'Temperature Sensor',
            description: 'Sample temperature sensor data',
            topic: config.KAFKA_TOPIC_SENSOR_DATA,
            payload: {
              deviceId: 'temp-001',
              deviceType: 'temperature',
              location: 'Living Room',
              value: 22.5,
              unit: '°C',
              timestamp: new Date().toISOString(),
              status: 'active',
              batteryLevel: 85,
              signalStrength: 92
            }
          },
          'alert': {
            name: 'High Temperature Alert',
            description: 'Sample high temperature alert',
            topic: config.KAFKA_TOPIC_ALERTS,
            payload: {
              id: 'alert-' + Date.now(),
              type: 'temperature',
              severity: 'high',
              message: 'High temperature detected: 30.5°C',
              deviceId: 'temp-001',
              location: 'Living Room',
              timestamp: new Date().toISOString(),
              acknowledged: false,
              resolved: false
            }
          },
          'analytics': {
            name: 'Temperature Analytics',
            description: 'Sample temperature analytics',
            topic: config.KAFKA_TOPIC_ANALYTICS,
            payload: {
              deviceId: 'temp-001',
              metric: 'temperature',
              value: 22.5,
              unit: '°C',
              timestamp: new Date().toISOString(),
              trend: 'stable',
              threshold: { min: 18, max: 25, unit: '°C' }
            }
          }
        }
      });
    });

    // Simulation control endpoints (protected)
    this.app.post('/api/simulation/start', (this as any).authenticateToken, async (_req: Request, res: Response) => {
      try {
        if (this.isSimulationRunning) {
          return res.status(400).json({ 
            success: false, 
            message: 'Simulation is already running' 
          });
        }

        await this.startSimulation();
        return res.json({ 
          success: true, 
          message: 'Simulation started successfully',
          status: 'running'
        });
      } catch (error) {
        console.error('Error starting simulation:', error);
        return res.status(500).json({ 
          success: false, 
          message: 'Failed to start simulation',
          error: error instanceof Error ? error.message : 'Unknown error'
        });
      }
    });

    this.app.post('/api/simulation/stop', (this as any).authenticateToken, async (_req: Request, res: Response) => {
      try {
        if (!this.isSimulationRunning) {
          return res.status(400).json({ 
            success: false, 
            message: 'Simulation is not running' 
          });
        }

        await this.stopSimulation();
        return res.json({ 
          success: true, 
          message: 'Simulation stopped successfully',
          status: 'stopped'
        });
      } catch (error) {
        console.error('Error stopping simulation:', error);
        return res.status(500).json({ 
          success: false, 
          message: 'Failed to stop simulation',
          error: error instanceof Error ? error.message : 'Unknown error'
        });
      }
    });

    this.app.get('/api/simulation/status', (this as any).authenticateToken, (_req: Request, res: Response) => {
      res.json({
        isRunning: this.isSimulationRunning,
        status: this.isSimulationRunning ? 'running' : 'stopped',
        components: Array.from(this.simulationComponents.keys()),
        lastUpdated: new Date().toISOString()
      });
    });
  }

  async start(): Promise<void> {
    try {
      console.log('🌐 Starting HomePulse Dashboard...');
      
      // Start the web server
      this.app.listen(this.PORT, () => {
        console.log(`📊 Dashboard available at: http://localhost:${this.PORT}`);
        console.log('Press Ctrl+C to stop');
      });

      // Start Kafka consumers
      await this.startConsumers();
      
      console.log('🔄 Starting continuous data consumers...');
    } catch (error) {
      console.error('❌ Failed to start dashboard:', error);
      throw error;
    }
  }

  async stop(): Promise<void> {
    try {
      console.log('🛑 Stopping Dashboard...');
      
      this.isConsumersRunning = false;
      
      if (this.analyticsConsumer) {
        await this.analyticsConsumer.disconnect();
      }
      if (this.alertsConsumer) {
        await this.alertsConsumer.disconnect();
      }
      if (this.sensorConsumer) {
        await this.sensorConsumer.disconnect();
      }
      if (this.producer) {
        await this.producer.disconnect();
      }
      
      console.log('✅ Dashboard stopped');
    } catch (error) {
      console.error('❌ Error stopping dashboard:', error);
      throw error;
    }
  }

  private async startConsumers(): Promise<void> {
    try {
      // Create producer for manual events
      this.producer = this.kafka.producer({
        createPartitioner: Partitioners.LegacyPartitioner,
      });
      await this.producer.connect();

      // Analytics consumer
      this.analyticsConsumer = this.kafka.consumer({
        groupId: 'dashboard-analytics',
      });
      await this.analyticsConsumer.connect();
      await this.analyticsConsumer.subscribe({
        topic: config.KAFKA_TOPIC_ANALYTICS,
        fromBeginning: false
      });

      // Alerts consumer
      this.alertsConsumer = this.kafka.consumer({
        groupId: 'dashboard-alerts',
      });
      await this.alertsConsumer.connect();
      await this.alertsConsumer.subscribe({
        topic: config.KAFKA_TOPIC_ALERTS,
        fromBeginning: false
      });

      // Sensor data consumer
      this.sensorConsumer = this.kafka.consumer({
        groupId: 'dashboard-sensor',
      });
      await this.sensorConsumer.connect();
      await this.sensorConsumer.subscribe({
        topic: config.KAFKA_TOPIC_SENSOR_DATA,
        fromBeginning: false
      });

      // Start consuming messages
      await this.analyticsConsumer.run({
        eachMessage: async ({ message }: any) => {
          try {
            const analytics: Analytics = JSON.parse(message.value.toString());
            this.updateAnalytics(analytics);
          } catch (error) {
            console.error('Error processing analytics message:', error);
          }
        },
      });

      await this.alertsConsumer.run({
        eachMessage: async ({ message }: any) => {
          try {
            const alert: Alert = JSON.parse(message.value.toString());
            this.updateAlerts(alert);
          } catch (error) {
            console.error('Error processing alert message:', error);
          }
        },
      });

      await this.sensorConsumer.run({
        eachMessage: async ({ message }: any) => {
          try {
            const sensorData: SensorData = JSON.parse(message.value.toString());
            this.updateSensorData(sensorData);
          } catch (error) {
            console.error('Error processing sensor message:', error);
          }
        },
      });

      this.isConsumersRunning = true;
      console.log('✅ All consumers started successfully');
    } catch (error) {
      console.error('❌ Error starting consumers:', error);
      throw error;
    }
  }

  private updateAnalytics(analytics: Analytics): void {
    if (!this.dashboardData.analytics[analytics.deviceId]) {
      this.dashboardData.analytics[analytics.deviceId] = [];
    }
    
    const deviceAnalytics = this.dashboardData.analytics[analytics.deviceId];
    if (deviceAnalytics) {
      deviceAnalytics.push(analytics);
      
      // Keep only last 50 analytics per device
      if (deviceAnalytics.length > 50) {
        deviceAnalytics.shift();
      }
    }
    
    this.dashboardData.lastUpdated = new Date().toISOString();
  }

  private updateAlerts(alert: Alert): void {
    this.dashboardData.alerts.unshift(alert);
    
    // Keep only last 100 alerts
    if (this.dashboardData.alerts.length > 100) {
      this.dashboardData.alerts.pop();
    }
    
    this.dashboardData.lastUpdated = new Date().toISOString();
  }

  private updateSensorData(sensorData: SensorData): void {
    this.dashboardData.sensorData.unshift(sensorData);
    
    // Keep only last 200 sensor readings
    if (this.dashboardData.sensorData.length > 200) {
      this.dashboardData.sensorData.pop();
    }
    
    this.dashboardData.lastUpdated = new Date().toISOString();
  }

  // Simulation control methods
  private async startSimulation(): Promise<void> {
    try {
      console.log('🚀 Starting simulation components...');
      
      // Import and start components dynamically
      const { HomePulseProducer } = await import('../components/producer');
      const { HomePulseConsumer } = await import('../components/consumer');
      const { HomePulseStreamProcessor } = await import('../components/stream_processor');

      // Create component instances
      const producer = new HomePulseProducer();
      const consumer = new HomePulseConsumer();
      const streamProcessor = new HomePulseStreamProcessor();

      // Start components
      await producer.start();
      await consumer.start();
      await streamProcessor.start();

      // Store references for stopping later
      this.simulationComponents.set('producer', producer);
      this.simulationComponents.set('consumer', consumer);
      this.simulationComponents.set('streamProcessor', streamProcessor);

      this.isSimulationRunning = true;
      console.log('✅ Simulation started successfully');
    } catch (error) {
      console.error('❌ Error starting simulation:', error);
      throw error;
    }
  }

  private async stopSimulation(): Promise<void> {
    try {
      console.log('🛑 Stopping simulation components...');
      
      // Stop all components
      for (const [name, component] of this.simulationComponents) {
        try {
          await component.stop();
          console.log(`✅ Stopped ${name}`);
        } catch (error) {
          console.error(`❌ Error stopping ${name}:`, error);
        }
      }

      // Clear component references
      this.simulationComponents.clear();
      this.isSimulationRunning = false;
      
      console.log('✅ Simulation stopped successfully');
    } catch (error) {
      console.error('❌ Error stopping simulation:', error);
      throw error;
    }
  }
}

// Export for direct execution
if (require.main === module) {
  const dashboard = new Dashboard();
  dashboard.start().catch(console.error);
}

export default Dashboard;
