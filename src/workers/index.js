require('dotenv').config();
const queueManager = require('../queues/emailQueue');
const EmailWorker = require('./emailWorker');
const EventWorker = require('./eventWorker');
const { initDatabase } = require('../config/database');

class WorkerManager {
  constructor() {
    this.emailWorker = new EmailWorker();
    this.eventWorker = new EventWorker();
    this.isShuttingDown = false;
  }

  async start() {
    try {
      await initDatabase();
      
      await queueManager.initialize();

      queueManager.emailQueue.process('send-email', 
        parseInt(process.env.MAX_CONCURRENT_JOBS) || 50,
        async (job) => {
          return await this.emailWorker.processEmailJob(job);
        }
      );

      queueManager.emailQueue.process('configure-rate-limit', 1, async (job) => {
        return await this.emailWorker.configureRateLimit();
      });

      queueManager.eventQueue.process('process-event',
        20, // Concorrencia de processor
        async (job) => {
          return await this.eventWorker.processEventJob(job);
        }
      );

      queueManager.emailQueue.on('error', (error) => {
        console.error('Email queue error:', error);
      });

      queueManager.emailQueue.on('failed', (job, error) => {
        console.error(`Email job ${job.id} failed:`, error.message);
      });

      queueManager.eventQueue.on('error', (error) => {
        console.error('Event queue error:', error);
      });

      queueManager.eventQueue.on('failed', (job, error) => {
        console.error(`Event job ${job.id} failed:`, error.message);
      });

      // Success logging
      queueManager.emailQueue.on('completed', (job) => {
        console.log(`Email job ${job.id} completed successfully`);
      });

      queueManager.eventQueue.on('completed', (job) => {
        console.log(`Event job ${job.id} completed successfully`);
      });

      queueManager.emailQueue.on('progress', (job, progress) => {
        console.log(`Email job ${job.id} is ${progress}% complete`);
      });

      process.on('SIGTERM', () => this.shutdown());
      process.on('SIGINT', () => this.shutdown());

      setInterval(async () => {
        try {
          const stats = await queueManager.getQueueStats();
          console.log('Queue stats:', JSON.stringify(stats, null, 2));
        } catch (error) {
          console.error('Health check failed:', error.message);
        }
      }, 60000); 

      console.log('Worker manager started successfully');
      console.log(`Processing emails with ${process.env.MAX_CONCURRENT_JOBS || 50} concurrent jobs`);
      
    } catch (error) {
      console.error('Failed to start worker manager:', error);
      process.exit(1);
    }
  }

  async shutdown() {
    if (this.isShuttingDown) return;
    this.isShuttingDown = true;

    console.log('Shutting down worker manager...');

    try {
      await Promise.all([
        queueManager.emailQueue?.close(),
        queueManager.eventQueue?.close()
      ]);

      await this.eventWorker.shutdown();

      console.log('Worker manager shut down successfully');
      process.exit(0);
    } catch (error) {
      console.error('Error during shutdown:', error);
      process.exit(1);
    }
  }
}

// Start the worker manager
const workerManager = new WorkerManager();
workerManager.start();