const { pool } = require('../config/database');
const { EmailProvider } = require('../services/emailProvider');
const queueManager = require('../queues/emailQueue');

class EmailWorker {
  constructor() {
    this.emailProvider = new EmailProvider();
    this.rateLimiter = new Map();
    this.maxRatePerDomain = 100;
    this.maxRetries = 3;
  }

  async processEmailJob(job) {
    const { id, recipient_email, subject, template_data, campaign_id } = job.data;
    
    try {

      const domain = recipient_email.split('@')[1];
      if (!this.checkRateLimit(domain)) {
        throw new Error(`Rate limit exceeded for domain: ${domain}`);
      }

      await this.updateEmailStatus(id, 'processing');

      const result = await this.emailProvider.sendEmail({
        to: recipient_email,
        subject,
        templateData: template_data,
        campaignId: campaign_id,
        emailId: id
      });

      if (result.success) {
        await this.updateEmailStatus(id, 'sent', {
          provider: result.provider,
          external_id: result.messageId,
          sent_at: new Date()
        });

        await queueManager.addEventJob({
          email_id: id,
          event_type: 'sent',
          event_data: { provider: result.provider, messageId: result.messageId }
        });

        console.log(`Email ${id} sent successfully to ${recipient_email}`);
        return { success: true, messageId: result.messageId };
        
      } else {
        throw new Error(result.error || 'Failed to send email');
      }

    } catch (error) {
      console.error(`Failed to send email ${id}:`, error.message);
      
      const retryCount = (job.opts.attempts || 1) - (job.attemptsMade || 0);
      
      if (retryCount > 0) {
        await this.updateEmailStatus(id, 'retry', {
          retry_count: job.attemptsMade + 1,
          error_message: error.message
        });
      } else {
        await this.updateEmailStatus(id, 'failed', {
          error_message: error.message,
          retry_count: job.attemptsMade
        });

        await queueManager.addEventJob({
          email_id: id,
          event_type: 'failed',
          event_data: { error: error.message, attempts: job.attemptsMade }
        });
      }
      
      throw error;
    }
  }

  // essa funcao ela seta o rate limit configurado
  checkRateLimit(domain) {
    const now = Date.now();
    const minute = Math.floor(now / 60000);
    const key = `${domain}:${minute}`;
    
    const current = this.rateLimiter.get(key) || 0;
    if (current >= this.maxRatePerDomain) {
      return false;
    }
    
    this.rateLimiter.set(key, current + 1);
      
    // quando ele chega em mil entrada ele limpa o cache
    if (this.rateLimiter.size > 1000) {
      const currentMinute = Math.floor(Date.now() / 60000);
      for (const [k] of this.rateLimiter) {
        const keyMinute = parseInt(k.split(':')[1]);
        if (keyMinute < currentMinute - 5) {
          this.rateLimiter.delete(k);
        }
      }
    }
    
    return true;
  }

  async updateEmailStatus(emailId, status, additionalData = {}) {
    const client = await pool.connect();
    try {
      const updateFields = ['status = $2'];
      const values = [emailId, status];
      let paramIndex = 3;

      Object.keys(additionalData).forEach(key => {
        updateFields.push(`${key} = $${paramIndex}`);
        values.push(additionalData[key]);
        paramIndex++;
      });

      const query = `
        UPDATE emails 
        SET ${updateFields.join(', ')}
        WHERE id = $1
      `;

      await client.query(query, values);
    } finally {
      client.release();
    }
  }

  // baseado no total de email rejeitados, demilimitamos o rete limit por dominio
  async configureRateLimit() {
    const now = new Date();
    const oneHourAgo = new Date(now.getTime() - 60 * 60 * 1000);

    const client = await pool.connect();
    try {
      const result = await client.query(`
        SELECT 
          COUNT(*) as total,
          COUNT(CASE WHEN status = 'bounced' THEN 1 END) as bounced
        FROM emails 
        WHERE created_at > $1
      `, [oneHourAgo]);

      const { total, bounced } = result.rows[0];
      const bounceRate = total > 0 ? bounced / total : 0;

      if (bounceRate > 0.05) {
        this.maxRatePerDomain = Math.max(50, this.maxRatePerDomain * 0.8);
      } else if (bounceRate < 0.02) { 
        this.maxRatePerDomain = Math.min(200, this.maxRatePerDomain * 1.1);
      }

    } finally {
      client.release();
    }
  }
}

module.exports = EmailWorker;