/**
 * Master script to run all Kafka applications - TypeScript Version
 * This script helps you start all components of the HomePulse system
 */

import { spawn, ChildProcess } from 'child_process';
import path from 'path';

interface ProcessInfo {
  name: string;
  process: ChildProcess;
}

function runCommand(command: string, args: string[], name: string, background: boolean = false): ChildProcess {
  /** Run a command in a subprocess */
  console.log(`🚀 Starting ${name}...`);
  
  const child = spawn(command, args, {
    stdio: background ? 'inherit' : 'pipe',
    shell: true
  });

  if (!background) {
    child.stdout?.on('data', (data) => {
      console.log(`[${name}] ${data.toString().trim()}`);
    });

    child.stderr?.on('data', (data) => {
      console.error(`[${name}] ${data.toString().trim()}`);
    });

    child.on('close', (code) => {
      console.log(`✅ ${name} finished with code ${code}`);
    });
  } else {
    console.log(`✅ ${name} started in background (PID: ${child.pid})`);
  }

  return child;
}

async function checkKafkaRunning(): Promise<boolean> {
  return new Promise((resolve) => {
    const checkProcess = spawn('docker', ['ps', '--filter', 'name=kafka', '--format', '{{.Names}}'], {
      stdio: 'pipe'
    });

    let output = '';
    checkProcess.stdout?.on('data', (data) => {
      output += data.toString();
    });

    checkProcess.on('close', (code) => {
      resolve(output.includes('kafka') && code === 0);
    });

    checkProcess.on('error', () => {
      resolve(false);
    });
  });
}

async function main(): Promise<void> {
  console.log('💓 HomePulse Application Launcher (TypeScript)');
  console.log('=' .repeat(50));
  
  // Check if Kafka is running
  const kafkaRunning = await checkKafkaRunning();
  if (!kafkaRunning) {
    console.log('❌ Kafka is not running. Please start it with: docker-compose up -d');
    process.exit(1);
  }
  
  console.log('✅ Kafka is running!');
  console.log('\nChoose what to run:');
  console.log('1. Producer only (simulate sensor data)');
  console.log('2. Consumer only (process sensor data)');
  console.log('3. Stream Processor only (real-time analytics)');
  console.log('4. Dashboard only (web interface)');
  console.log('5. Real-time Message Viewer (terminal)');
  console.log('6. Real-time Web Viewer (browser)');
  console.log('7. Run all components (recommended)');
  console.log('8. Exit');
  
  console.log('\n🌟 Running all components...');
  console.log('This will start all applications in separate processes.');
  console.log('Press Ctrl+C to stop individual components.\n');

  const processes: ProcessInfo[] = [];

  try {
    // Start Producer
    const producerProcess = runCommand('npx', ['ts-node', path.join(__dirname, '../src/components/producer.ts')], 'Producer', true);
    processes.push({ name: 'Producer', process: producerProcess });

    // Start Consumer
    const consumerProcess = runCommand('npx', ['ts-node', path.join(__dirname, '../src/components/consumer.ts')], 'Consumer', true);
    processes.push({ name: 'Consumer', process: consumerProcess });

    // Start Stream Processor
    const streamProcess = runCommand('npx', ['ts-node', path.join(__dirname, '../src/components/stream_processor.ts')], 'Stream Processor', true);
    processes.push({ name: 'Stream Processor', process: streamProcess });

    // Start Dashboard
    const dashboardProcess = runCommand('npx', ['ts-node', path.join(__dirname, '../src/services/dashboard.ts')], 'Dashboard', true);
    processes.push({ name: 'Dashboard', process: dashboardProcess });

    console.log('\n🎉 All components started! (4 processes)');
    console.log('\n📊 Dashboard: http://localhost:5000');
    console.log('🔍 Kafka UI: http://localhost:8080');
    console.log('\nPress Ctrl+C to stop all processes...');

    // Handle graceful shutdown
    process.on('SIGINT', () => {
      console.log('\n🛑 Stopping all processes...');
      processes.forEach(({ name, process }) => {
        console.log(`Stopping ${name}...`);
        process.kill('SIGTERM');
      });
      process.exit(0);
    });

    // Keep the main process alive
    await new Promise(() => {});

  } catch (error) {
    console.error('❌ Error starting components:', error);
    process.exit(1);
  }
}

// Run the main function
if (require.main === module) {
  main().catch(console.error);
}

export default main;
