require('dotenv').config();
const express = require('express');
const cors = require('cors');
const rateLimit = require('express-rate-limit');
const { initDatabase } = require('./config/database');
const { connectRedis } = require('./config/redis');
const queueManager = require('./queues/emailQueue');
const { EmailProvider } = require('./services/emailProvider');

const emailRoutes = require('./routes/emailRoutes');
const analyticsRoutes = require('./routes/analyticsRoutes');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(cors());

const limiter = rateLimit({
  windowMs: 60 * 1000, // 1 minute
  max: parseInt(process.env.RATE_LIMIT_PER_MINUTE) || 1000,
  message: {
    success: false,
    error: 'Too many requests, please try again later'
  },
  standardHeaders: true,
  legacyHeaders: false,
});

app.use('/api', limiter);

app.use('/api/emails/webhook', express.raw({ type: 'application/json', limit: '1mb' }));
app.use('/api/emails/send-bulk', express.json({ limit: '10mb' }));
app.use(express.json({ limit: '1mb' }));
app.use(express.urlencoded({ extended: true }));

app.use((req, res, next) => {
  const start = Date.now();
  
  res.on('finish', () => {
    const duration = Date.now() - start;
    console.log(
      `${req.method} ${req.originalUrl} - ${res.statusCode} - ${duration}ms - ${req.ip}`
    );
  });
  
  next();
});

app.get('/health', async (req, res) => {
  try {
    const { pool } = require('./config/database');
    await pool.query('SELECT 1');

    const { redisClient } = require('./config/redis');
    await redisClient.ping();

    const emailProvider = new EmailProvider();
    const providerStatus = await emailProvider.getProviderStatus();

    const queueStats = await queueManager.getQueueStats();

    res.json({
      success: true,
      timestamp: new Date().toISOString(),
      uptime: process.uptime(),
      memory: process.memoryUsage(),
      services: {
        database: 'healthy',
        redis: 'healthy',
        email_providers: providerStatus,
        queues: queueStats
      }
    });

  } catch (error) {
    console.error('Health check failed:', error.message);
    res.status(503).json({
      success: false,
      error: 'Service unhealthy',
      details: error.message
    });
  }
});

// Endpoint de monitoramento
app.get('/admin/stats', async (req, res) => {
  try {
    const { pool } = require('./config/database');
    
    const statsResult = await pool.query(`
      SELECT 
        -- Email counts by status
        COUNT(CASE WHEN status = 'pending' THEN 1 END) as pending_emails,
        COUNT(CASE WHEN status = 'processing' THEN 1 END) as processing_emails,
        COUNT(CASE WHEN status = 'sent' THEN 1 END) as sent_emails,
        COUNT(CASE WHEN status = 'delivered' THEN 1 END) as delivered_emails,
        COUNT(CASE WHEN status = 'bounced' THEN 1 END) as bounced_emails,
        COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed_emails,
        
        -- Counts by time ranges
        COUNT(CASE WHEN created_at >= NOW() - INTERVAL '1 hour' THEN 1 END) as last_hour,
        COUNT(CASE WHEN created_at >= NOW() - INTERVAL '24 hours' THEN 1 END) as last_24h,
        COUNT(CASE WHEN created_at >= NOW() - INTERVAL '7 days' THEN 1 END) as last_7d,
        
        -- Performance metrics
        AVG(EXTRACT(EPOCH FROM (sent_at - created_at))) as avg_queue_time_seconds,
        MAX(retry_count) as max_retries_used
      FROM emails
      WHERE created_at >= NOW() - INTERVAL '7 days'
    `);

    const queueStats = await queueManager.getQueueStats();
    const systemMetrics = {
      uptime: process.uptime(),
      memory: process.memoryUsage(),
      cpu_usage: process.cpuUsage(),
      node_version: process.version,
      env: process.env.NODE_ENV
    };

    res.json({
      success: true,
      timestamp: new Date().toISOString(),
      email_stats: statsResult.rows[0],
      queue_stats: queueStats,
      system_metrics: systemMetrics
    });

  } catch (error) {
    console.error('Admin stats error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Failed to get system stats'
    });
  }
});

app.post('/admin/queue/:action', async (req, res) => {
  try {
    const { action } = req.params;
    const { queue_name } = req.body;

    if (!['pause', 'resume', 'clean'].includes(action)) {
      return res.status(400).json({
        success: false,
        error: 'Invalid action. Use: pause, resume, clean'
      });
    }

    if (!['email', 'event'].includes(queue_name)) {
      return res.status(400).json({
        success: false,
        error: 'Invalid queue_name. Use: email, event'
      });
    }

    let result;
    switch (action) {
      case 'pause':
        await queueManager.pauseQueue(queue_name);
        result = `${queue_name} queue paused`;
        break;
      case 'resume':
        await queueManager.resumeQueue(queue_name);
        result = `${queue_name} queue resumed`;
        break;
      case 'clean':
        await queueManager.cleanQueue(queue_name);
        result = `${queue_name} queue cleaned`;
        break;
    }

    res.json({
      success: true,
      message: result,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    console.error('Queue management error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Queue management failed'
    });
  }
});

app.use('/api/emails', emailRoutes);
app.use('/api/analytics', analyticsRoutes);

app.use('*', (req, res) => {
  res.status(404).json({
    success: false,
    error: 'Endpoint not found'
  });
});

app.use((err, req, res, next) => {
  console.error('Unhandled error:', err);
  
  res.status(500).json({
    success: false,
    error: process.env.NODE_ENV === 'production' 
      ? 'Internal server error' 
      : err.message
  });
});

process.on('SIGTERM', async () => {
  console.log('Received SIGTERM, shutting down gracefully...');
  
  const server = app.listen(PORT);
  server.close(() => {
    console.log('HTTP server closed');
    process.exit(0);
  });
});

process.on('SIGINT', async () => {
  console.log('Received SIGINT, shutting down gracefully...');
  
  const server = app.listen(PORT);
  server.close(() => {
    console.log('HTTP server closed');
    process.exit(0);
  });
});

async function startServer() {
  try {
    await initDatabase();
    console.log('Database initialized');

    await connectRedis();
    console.log('Redis connected');

    await queueManager.initialize();
    console.log('Queue manager initialized');

    app.listen(PORT, () => {
      console.log(`Email service API running on port ${PORT}`);
      console.log(`Environment: ${process.env.NODE_ENV || 'development'}`);
      console.log(`Health check: http://localhost:${PORT}/health`);
    });

  } catch (error) {
    console.error('Failed to start server:', error);
    process.exit(1);
  }
}

startServer();