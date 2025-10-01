/**
 * TypeScript type definitions for HomePulse
 */

// Kafka message types
export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: string;
  key?: string;
  value: string;
  timestamp: string;
  headers?: Record<string, string>;
}

// Sensor data types
export interface SensorData {
  deviceId: string;
  deviceType: 'temperature' | 'motion' | 'light' | 'humidity' | 'door' | 'window';
  location: string;
  value: number;
  unit: string;
  timestamp: string;
  status: 'active' | 'inactive' | 'error';
  batteryLevel?: number;
  signalStrength?: number;
}

// Alert types
export interface Alert {
  id: string;
  type: 'temperature' | 'motion' | 'security' | 'maintenance' | 'system';
  severity: 'low' | 'medium' | 'high' | 'critical';
  message: string;
  deviceId: string;
  location: string;
  timestamp: string;
  acknowledged: boolean;
  resolved: boolean;
}

// Analytics types
export interface Analytics {
  deviceId: string;
  metric: string;
  value: number;
  unit: string;
  timestamp: string;
  trend?: 'increasing' | 'decreasing' | 'stable';
  threshold?: {
    min: number;
    max: number;
    unit: string;
  } | undefined;
}

// User types
export interface User {
  username: string;
  role: 'admin' | 'user' | 'demo';
  name: string;
}

export interface Session {
  user: User;
  createdAt: Date;
  expiresAt: Date;
}

// Dashboard data types
export interface DashboardData {
  analytics: Record<string, Analytics[]>;
  alerts: Alert[];
  sensorData: SensorData[];
  lastUpdated: string;
}

// Event template types
export interface EventTemplate {
  name: string;
  description: string;
  topic: string;
  payload: Record<string, any>;
  key?: string;
}

// API response types
export interface ApiResponse<T = any> {
  success: boolean;
  message?: string;
  data?: T;
  error?: string;
}

export interface LoginResponse {
  success: boolean;
  message: string;
  token: string;
  user: User;
}

// Kafka configuration types
export interface KafkaConfig {
  clientId: string;
  brokers: string[];
  retry: {
    initialRetryTime: number;
    retries: number;
    maxRetryTime: number;
  };
  createPartitioner: any;
}

// Component lifecycle types
export interface Component {
  start(): Promise<void>;
  stop(): Promise<void>;
}

// Manual event sender types
export interface ManualEvent {
  topic: string;
  key?: string;
  payload: Record<string, any>;
}

// Status types
export interface StatusResponse {
  status: 'healthy' | 'unhealthy';
  consumers_running: boolean;
  last_updated: string;
  data_counts: {
    analytics: number;
    alerts: number;
    sensor_data: number;
  };
  user?: User | undefined;
}

// Express Request extension
declare global {
  namespace Express {
    interface Request {
      user?: User;
    }
  }
}
