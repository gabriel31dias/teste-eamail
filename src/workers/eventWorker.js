const { pool } = require('../config/database');

class EventWorker {
  constructor() {
    this.batchSize = 1000;
    this.batchTimeout = 5000; 
    this.eventBatch = [];
    this.batchTimer = null;
  }

  async processEventJob(job) {
    const eventData = job.data;
    
    try {
      this.eventBatch.push({
        id: this.generateUUID(),
        email_id: eventData.email_id,
        event_type: eventData.event_type,
        event_data: eventData.event_data || {},
        timestamp: new Date(),
        ip_address: eventData.ip_address || null,
        user_agent: eventData.user_agent || null
      });

      if (this.eventBatch.length >= this.batchSize) {
        await this.processBatch();
      } else if (!this.batchTimer) {
        // Set timer to process batch if it's not full
        this.batchTimer = setTimeout(() => {
          this.processBatch();
        }, this.batchTimeout);
      }

      // Update email status based on event type
      await this.updateEmailFromEvent(eventData);

      console.log(`Event processed: ${eventData.event_type} for email ${eventData.email_id}`);
      return { success: true };

    } catch (error) {
      console.error(`Failed to process event:`, error.message);
      throw error;
    }
  }

  async processBatch() {
    if (this.eventBatch.length === 0) return;

    const batch = [...this.eventBatch];
    this.eventBatch = [];
    
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }

    const client = await pool.connect();
    try {
      await client.query('BEGIN');

      // Bulk insert events
      const placeholders = batch.map((_, index) => {
        const base = index * 7;
        return `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7})`;
      }).join(', ');

      const values = batch.flatMap(event => [
        event.id,
        event.email_id,
        event.event_type,
        JSON.stringify(event.event_data),
        event.timestamp,
        event.ip_address,
        event.user_agent
      ]);

      const insertQuery = `
        INSERT INTO email_events (id, email_id, event_type, event_data, timestamp, ip_address, user_agent)
        VALUES ${placeholders}
        ON CONFLICT (id) DO NOTHING
      `;

      await client.query(insertQuery, values);
      await client.query('COMMIT');

      console.log(`Processed batch of ${batch.length} events`);

    } catch (error) {
      await client.query('ROLLBACK');
      console.error('Failed to process event batch:', error.message);
      // Re-add failed events to batch for retry
      this.eventBatch.unshift(...batch);
      throw error;
    } finally {
      client.release();
    }
  }

  async updateEmailFromEvent(eventData) {
    const client = await pool.connect();
    try {
      const { email_id, event_type } = eventData;
      const timestamp = new Date();

      let updateQuery = '';
      let values = [email_id];

      switch (event_type) {
        case 'delivered':
          updateQuery = `
            UPDATE emails 
            SET status = 'delivered', delivered_at = $2 
            WHERE id = $1 AND status IN ('sent', 'processing')
          `;
          values.push(timestamp);
          break;

        case 'bounced':
          updateQuery = `
            UPDATE emails 
            SET status = 'bounced', bounced_at = $2 
            WHERE id = $1
          `;
          values.push(timestamp);
          break;

        case 'opened':
          updateQuery = `
            UPDATE emails 
            SET opened_at = COALESCE(opened_at, $2)
            WHERE id = $1
          `;
          values.push(timestamp);
          break;

        case 'clicked':
          updateQuery = `
            UPDATE emails 
            SET clicked_at = COALESCE(clicked_at, $2)
            WHERE id = $1
          `;
          values.push(timestamp);
          break;

        case 'unsubscribed':
          updateQuery = `
            UPDATE emails 
            SET unsubscribed_at = $2 
            WHERE id = $1
          `;
          values.push(timestamp);
          break;

        case 'spam_complaint':
          updateQuery = `
            UPDATE emails 
            SET status = 'spam_complaint'
            WHERE id = $1
          `;
          break;
      }

      if (updateQuery) {
        await client.query(updateQuery, values);
      }

    } finally {
      client.release();
    }
  }

  generateUUID() {
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
      const r = Math.random() * 16 | 0;
      const v = c == 'x' ? r : (r & 0x3 | 0x8);
      return v.toString(16);
    });
  }

  async shutdown() {
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
    }
    if (this.eventBatch.length > 0) {
      await this.processBatch();
    }
  }
}

module.exports = EventWorker;