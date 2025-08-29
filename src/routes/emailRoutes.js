const express = require('express');
const { v4: uuidv4 } = require('uuid');
const Joi = require('joi');
const queueManager = require('../queues/emailQueue');
const { pool } = require('../config/database');
const WebhookHandler = require('../services/webhookHandler');

const router = express.Router();
const webhookHandler = new WebhookHandler();

const sendEmailSchema = Joi.object({
  recipient_email: Joi.string().email().required(),
  subject: Joi.string().max(500).required(),
  template_id: Joi.string().optional(),
  template_data: Joi.object().optional(),
  campaign_id: Joi.string().optional(),
  priority: Joi.number().min(0).max(10).default(0),
  send_at: Joi.date().optional()
});

const bulkEmailSchema = Joi.object({
  emails: Joi.array().items(sendEmailSchema).min(1).max(10000).required(),
  campaign_id: Joi.string().required(),
  stagger_delay: Joi.number().min(0).default(100) // ms between emails
});

// Endpoint pra envio de email
router.post('/send', async (req, res) => {
  try {
    const { error, value } = sendEmailSchema.validate(req.body);
    if (error) {
      return res.status(400).json({
        success: false,
        error: error.details[0].message
      });
    }

    const emailId = uuidv4();
    const emailData = {
      id: emailId,
      ...value,
      status: 'pending',
      created_at: new Date()
    };

    // Salava no banco o id
    const client = await pool.connect();
    try {
      const insertQuery = `
        INSERT INTO emails (
          id, campaign_id, recipient_email, subject, template_id, 
          template_data, status, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (id) DO NOTHING
        RETURNING id
      `;
      
      const result = await client.query(insertQuery, [
        emailData.id,
        emailData.campaign_id,
        emailData.recipient_email,
        emailData.subject,
        emailData.template_id,
        JSON.stringify(emailData.template_data || {}),
        emailData.status,
        emailData.created_at
      ]);

      if (result.rows.length === 0) {
        return res.status(409).json({
          success: false,
          error: 'Email with this ID already exists'
        });
      }

    } finally {
      client.release();
    }

    const delay = value.send_at ? 
      new Date(value.send_at).getTime() - Date.now() : 0;

    const job = await queueManager.addEmailJob(emailData, {
      priority: value.priority || 0,
      delay: Math.max(0, delay)
    });

    res.status(201).json({
      success: true,
      data: {
        email_id: emailId,
        job_id: job?.id,
        status: 'queued',
        send_at: value.send_at || new Date()
      }
    });

  } catch (error) {
    console.error('Send email error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

router.post('/send-bulk', async (req, res) => {
  try {
    const { error, value } = bulkEmailSchema.validate(req.body);
    if (error) {
      return res.status(400).json({
        success: false,
        error: error.details[0].message
      });
    }

    const emailsData = value.emails.map(email => ({
      id: uuidv4(),
      ...email,
      campaign_id: value.campaign_id,
      status: 'pending',
      created_at: new Date()
    }));

    const client = await pool.connect();
    try {
      await client.query('BEGIN');

      const placeholders = emailsData.map((_, index) => {
        const base = index * 8;
        return `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7}, $${base + 8})`;
      }).join(', ');

      const values = emailsData.flatMap(email => [
        email.id,
        email.campaign_id,
        email.recipient_email,
        email.subject,
        email.template_id || null,
        JSON.stringify(email.template_data || {}),
        email.status,
        email.created_at
      ]);

      const insertQuery = `
        INSERT INTO emails (
          id, campaign_id, recipient_email, subject, template_id,
          template_data, status, created_at
        ) VALUES ${placeholders}
        ON CONFLICT (id) DO NOTHING
      `;

      await client.query(insertQuery, values);
      await client.query('COMMIT');

    } catch (dbError) {
      await client.query('ROLLBACK');
      throw dbError;
    } finally {
      client.release();
    }

    const jobs = await queueManager.addBulkEmails(emailsData, {
      staggerDelay: value.stagger_delay
    });

    res.status(201).json({
      success: true,
      data: {
        campaign_id: value.campaign_id,
        total_emails: emailsData.length,
        queued_jobs: jobs.length,
        status: 'bulk_queued'
      }
    });

  } catch (error) {
    console.error('Bulk send error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

router.get('/status/:emailId', async (req, res) => {
  try {
    const { emailId } = req.params;

    const client = await pool.connect();
    try {
      const result = await client.query(`
        SELECT 
          e.*,
          COALESCE(
            JSON_AGG(
              JSON_BUILD_OBJECT(
                'event_type', ev.event_type,
                'timestamp', ev.timestamp,
                'event_data', ev.event_data
              ) ORDER BY ev.timestamp DESC
            ) FILTER (WHERE ev.id IS NOT NULL),
            '[]'::json
          ) as events
        FROM emails e
        LEFT JOIN email_events ev ON e.id = ev.email_id
        WHERE e.id = $1
        GROUP BY e.id
      `, [emailId]);

      if (result.rows.length === 0) {
        return res.status(404).json({
          success: false,
          error: 'Email not found'
        });
      }

      const email = result.rows[0];
      res.json({
        success: true,
        data: {
          ...email,
          template_data: JSON.parse(email.template_data || '{}'),
          events: email.events
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Get status error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

router.get('/campaign/:campaignId', async (req, res) => {
  try {
    const { campaignId } = req.params;
    const page = parseInt(req.query.page) || 1;
    const limit = Math.min(parseInt(req.query.limit) || 50, 100);
    const offset = (page - 1) * limit;
    const status = req.query.status;

    let whereClause = 'WHERE campaign_id = $1';
    let params = [campaignId];
    let paramIndex = 2;

    if (status) {
      whereClause += ` AND status = $${paramIndex}`;
      params.push(status);
      paramIndex++;
    }

    const client = await pool.connect();
    try {
      const countResult = await client.query(`
        SELECT COUNT(*) as total
        FROM emails
        ${whereClause}
      `, params);

      const totalEmails = parseInt(countResult.rows[0].total);
      const totalPages = Math.ceil(totalEmails / limit);

      const emailsResult = await client.query(`
        SELECT 
          id, recipient_email, subject, status, created_at,
          sent_at, delivered_at, opened_at, clicked_at, retry_count
        FROM emails
        ${whereClause}
        ORDER BY sequence_number DESC
        LIMIT $${paramIndex} OFFSET $${paramIndex + 1}
      `, [...params, limit, offset]);

      const statsResult = await client.query(`
        SELECT 
          status,
          COUNT(*) as count
        FROM emails
        WHERE campaign_id = $1
        GROUP BY status
      `, [campaignId]);

      const stats = statsResult.rows.reduce((acc, row) => {
        acc[row.status] = parseInt(row.count);
        return acc;
      }, {});

      res.json({
        success: true,
        data: {
          emails: emailsResult.rows,
          pagination: {
            current_page: page,
            total_pages: totalPages,
            total_items: totalEmails,
            items_per_page: limit,
            has_next: page < totalPages,
            has_prev: page > 1
          },
          campaign_stats: stats
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Get campaign error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

// Webhook endpoints
router.post('/webhook/:provider', express.raw({ type: 'application/json' }), async (req, res) => {
  try {
    const { provider } = req.params;
    const payload = req.body;

    const result = await webhookHandler.handleWebhook(
      provider,
      payload,
      req.headers
    );

    res.status(200).json(result);

  } catch (error) {
    console.error(`Webhook error for ${req.params.provider}:`, error.message);
    res.status(400).json({
      success: false,
      error: error.message
    });
  }
});

// rota pro evento open
router.get('/track/open/:emailId', async (req, res) => {
  const { emailId } = req.params;

  try {
    await queueManager.addEventJob({
      email_id: emailId,
      event_type: 'opened',
      ip_address: req.ip,
      user_agent: req.get('User-Agent')
    }, { priority: 3 });

    const pixel = Buffer.from([
      0x47, 0x49, 0x46, 0x38, 0x39, 0x61, 0x01, 0x00, 0x01, 0x00,
      0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x21,
      0xF9, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, 0x2C, 0x00, 0x00,
      0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x02, 0x02, 0x04,
      0x01, 0x00, 0x3B
    ]);

    res.set('Content-Type', 'image/gif');
    res.set('Cache-Control', 'no-cache, no-store, must-revalidate');
    res.send(pixel);

  } catch (error) {
    console.error('Tracking error:', error.message);
    res.status(200).send();
  }
});

// rota pro evento click
router.get('/track/click/:emailId', async (req, res) => {
  const { emailId } = req.params;
  const targetUrl = req.query.url;

  try {
    await queueManager.addEventJob({
      email_id: emailId,
      event_type: 'clicked',
      event_data: { url: targetUrl },
      ip_address: req.ip,
      user_agent: req.get('User-Agent')
    }, { priority: 3 });

    if (targetUrl) {
      res.redirect(decodeURIComponent(targetUrl));
    } else {
      res.status(400).send('Missing URL parameter');
    }

  } catch (error) {
    console.error('Click tracking error:', error.message);
    res.status(302).redirect(targetUrl || '/');
  }
});

module.exports = router;