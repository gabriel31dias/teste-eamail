const { Pool } = require('pg');

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

const initDatabase = async () => {
  const client = await pool.connect();
  try {
    // Emails table with idempotency
    await client.query(`
      CREATE TABLE IF NOT EXISTS emails (
        id UUID PRIMARY KEY,
        campaign_id VARCHAR(255),
        recipient_email VARCHAR(255) NOT NULL,
        subject VARCHAR(500),
        template_id VARCHAR(255),
        template_data JSONB,
        status VARCHAR(50) DEFAULT 'pending',
        provider VARCHAR(50),
        external_id VARCHAR(255),
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        sent_at TIMESTAMP WITH TIME ZONE,
        delivered_at TIMESTAMP WITH TIME ZONE,
        bounced_at TIMESTAMP WITH TIME ZONE,
        opened_at TIMESTAMP WITH TIME ZONE,
        clicked_at TIMESTAMP WITH TIME ZONE,
        unsubscribed_at TIMESTAMP WITH TIME ZONE,
        sequence_number BIGSERIAL,
        retry_count INTEGER DEFAULT 0,
        error_message TEXT
      );
    `);

    // Events table for tracking
    await client.query(`
      CREATE TABLE IF NOT EXISTS email_events (
        id UUID PRIMARY KEY,
        email_id UUID REFERENCES emails(id),
        event_type VARCHAR(50) NOT NULL,
        event_data JSONB,
        timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        ip_address INET,
        user_agent TEXT,
        processed BOOLEAN DEFAULT FALSE
      );
    `);

    // Indexes for performance
    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_emails_status ON emails(status);
      CREATE INDEX IF NOT EXISTS idx_emails_created_at ON emails(created_at);
      CREATE INDEX IF NOT EXISTS idx_emails_campaign_id ON emails(campaign_id);
      CREATE INDEX IF NOT EXISTS idx_events_email_id ON email_events(email_id);
      CREATE INDEX IF NOT EXISTS idx_events_timestamp ON email_events(timestamp);
    `);

    console.log('Database initialized successfully');
  } finally {
    client.release();
  }
};

module.exports = {
  pool,
  initDatabase
};