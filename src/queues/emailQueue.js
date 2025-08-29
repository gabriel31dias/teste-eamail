const Bull = require('bull');
const { connectRedis } = require('../config/redis');

class EmailQueueManager {
  constructor() {
    this.emailQueue = null;
    this.eventQueue = null;
  }

  async initialize() {
    await connectRedis();
    
    this.emailQueue = new Bull('email processing', {
      redis: {
        port: 6379,
        host: '127.0.0.1',
      },
      defaultJobOptions: {
        removeOnComplete: 100,
        removeOnFail: 50,
        attempts: 3,
        backoff: {
          type: 'exponential',
          delay: 2000,
        },
        delay: 0,
      },
    });

    this.eventQueue = new Bull('event processing', {
      redis: {
        port: 6379,
        host: '127.0.0.1',
      },
      defaultJobOptions: {
        removeOnComplete: 200,
        removeOnFail: 100,
        attempts: 2,
        backoff: {
          type: 'fixed',
          delay: 1000,
        },
      },
    });

    await this.emailQueue.add('configure-rate-limit', {}, {
      repeat: { cron: '*/1 * * * *' }, 
      jobId: 'rate-limit-config'
    });

    console.log('Queue manager initialized');
    return this;
  }

  async addEmailJob(emailData, options = {}) {
    const jobOptions = {
      priority: options.priority || 0,
      delay: options.delay || 0,
      jobId: emailData.id, 
      ...options
    };

    try {
      const job = await this.emailQueue.add('send-email', emailData, jobOptions);
      return job;
    } catch (error) {
      if (error.message.includes('Job with id already exists')) {
        console.log(`Email job ${emailData.id} already exists - skipping duplicate`);
        return null;
      }
      throw error;
    }
  }

  async addEventJob(eventData, options = {}) {
    const job = await this.eventQueue.add('process-event', eventData, {
      priority: options.priority || 0,
      delay: options.delay || 0,
      ...options
    });
    return job;
  }

  async addBulkEmails(emailsData, options = {}) {
    const jobs = emailsData.map((email, index) => ({
      name: 'send-email',
      data: email,
      opts: {
        priority: options.priority || 0,
        delay: (options.staggerDelay || 0) * index,
        jobId: email.id,
        ...options
      }
    }));

    const bulkJobs = await this.emailQueue.addBulk(jobs);
    return bulkJobs;
  }

  async getQueueStats() {
    const [emailStats, eventStats] = await Promise.all([
      this.getQueueInfo(this.emailQueue),
      this.getQueueInfo(this.eventQueue)
    ]);

    return {
      email: emailStats,
      event: eventStats
    };
  }

  async getQueueInfo(queue) {
    const [waiting, active, completed, failed, delayed] = await Promise.all([
      queue.getWaiting(),
      queue.getActive(),
      queue.getCompleted(),
      queue.getFailed(),
      queue.getDelayed()
    ]);

    return {
      waiting: waiting.length,
      active: active.length,
      completed: completed.length,
      failed: failed.length,
      delayed: delayed.length
    };
  }

  async pauseQueue(queueName) {
    const queue = queueName === 'email' ? this.emailQueue : this.eventQueue;
    await queue.pause();
  }

  async resumeQueue(queueName) {
    const queue = queueName === 'email' ? this.emailQueue : this.eventQueue;
    await queue.resume();
  }

  async cleanQueue(queueName, grace = 24 * 60 * 60 * 1000) { // 24 hours
    const queue = queueName === 'email' ? this.emailQueue : this.eventQueue;
    await queue.clean(grace, 'completed');
    await queue.clean(grace, 'failed');
  }
}

module.exports = new EmailQueueManager();