const express = require('express');
const { pool } = require('../config/database');

const router = express.Router();

router.get('/emails', async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = Math.min(parseInt(req.query.limit) || 50, 100);
    const offset = (page - 1) * limit;
    
    const {
      campaign_id,
      status,
      date_from,
      date_to,
      recipient_email
    } = req.query;

    let whereConditions = [];
    let params = [];
    let paramIndex = 1;

    if (campaign_id) {
      whereConditions.push(`campaign_id = $${paramIndex++}`);
      params.push(campaign_id);
    }

    if (status) {
      whereConditions.push(`status = $${paramIndex++}`);
      params.push(status);
    }

    if (date_from) {
      whereConditions.push(`created_at >= $${paramIndex++}`);
      params.push(new Date(date_from));
    }

    if (date_to) {
      whereConditions.push(`created_at <= $${paramIndex++}`);
      params.push(new Date(date_to));
    }

    if (recipient_email) {
      whereConditions.push(`recipient_email ILIKE $${paramIndex++}`);
      params.push(`%${recipient_email}%`);
    }

    const whereClause = whereConditions.length > 0 ? 
      `WHERE ${whereConditions.join(' AND ')}` : '';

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
          e.id,
          e.campaign_id,
          e.recipient_email,
          e.subject,
          e.status,
          e.provider,
          e.created_at,
          e.sent_at,
          e.delivered_at,
          e.opened_at,
          e.clicked_at,
          e.bounced_at,
          e.unsubscribed_at,
          e.retry_count,
          e.error_message,
          -- Event counts
          COUNT(CASE WHEN ev.event_type = 'opened' THEN 1 END) as open_count,
          COUNT(CASE WHEN ev.event_type = 'clicked' THEN 1 END) as click_count
        FROM emails e
        LEFT JOIN email_events ev ON e.id = ev.email_id
        ${whereClause}
        GROUP BY e.id
        ORDER BY e.sequence_number DESC
        LIMIT $${paramIndex++} OFFSET $${paramIndex++}
      `, [...params, limit, offset]);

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
          }
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Analytics emails error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

router.get('/campaigns', async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = Math.min(parseInt(req.query.limit) || 20, 50);
    const offset = (page - 1) * limit;
    
    const { date_from, date_to } = req.query;

    let dateFilter = '';
    let params = [];
    let paramIndex = 1;

    if (date_from || date_to) {
      const conditions = [];
      if (date_from) {
        conditions.push(`created_at >= $${paramIndex++}`);
        params.push(new Date(date_from));
      }
      if (date_to) {
        conditions.push(`created_at <= $${paramIndex++}`);
        params.push(new Date(date_to));
      }
      dateFilter = `WHERE ${conditions.join(' AND ')}`;
    }

    const client = await pool.connect();
    try {
      // Get campaign statistics
      const campaignsResult = await client.query(`
        SELECT 
          campaign_id,
          COUNT(*) as total_emails,
          COUNT(CASE WHEN status = 'sent' THEN 1 END) as sent,
          COUNT(CASE WHEN status = 'delivered' THEN 1 END) as delivered,
          COUNT(CASE WHEN status = 'bounced' THEN 1 END) as bounced,
          COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed,
          COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END) as opened,
          COUNT(CASE WHEN clicked_at IS NOT NULL THEN 1 END) as clicked,
          COUNT(CASE WHEN unsubscribed_at IS NOT NULL THEN 1 END) as unsubscribed,
          MIN(created_at) as first_sent,
          MAX(created_at) as last_sent,
          -- Calculate rates
          CASE 
            WHEN COUNT(CASE WHEN status IN ('sent', 'delivered') THEN 1 END) > 0 
            THEN ROUND(
              (COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END)::numeric / 
               COUNT(CASE WHEN status IN ('sent', 'delivered') THEN 1 END)::numeric) * 100, 2
            )
            ELSE 0
          END as open_rate,
          CASE 
            WHEN COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END) > 0 
            THEN ROUND(
              (COUNT(CASE WHEN clicked_at IS NOT NULL THEN 1 END)::numeric / 
               COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END)::numeric) * 100, 2
            )
            ELSE 0
          END as click_through_rate,
          CASE 
            WHEN COUNT(*) > 0 
            THEN ROUND(
              (COUNT(CASE WHEN status = 'bounced' THEN 1 END)::numeric / 
               COUNT(*)::numeric) * 100, 2
            )
            ELSE 0
          END as bounce_rate
        FROM emails
        ${dateFilter}
        GROUP BY campaign_id
        HAVING campaign_id IS NOT NULL
        ORDER BY first_sent DESC
        LIMIT $${paramIndex++} OFFSET $${paramIndex++}
      `, [...params, limit, offset]);

      // Get total campaigns count
      const countResult = await client.query(`
        SELECT COUNT(DISTINCT campaign_id) as total
        FROM emails
        ${dateFilter}
        AND campaign_id IS NOT NULL
      `, params.slice(0, -2)); // Remove limit and offset params

      const totalCampaigns = parseInt(countResult.rows[0].total);
      const totalPages = Math.ceil(totalCampaigns / limit);

      res.json({
        success: true,
        data: {
          campaigns: campaignsResult.rows,
          pagination: {
            current_page: page,
            total_pages: totalPages,
            total_items: totalCampaigns,
            items_per_page: limit,
            has_next: page < totalPages,
            has_prev: page > 1
          }
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Analytics campaigns error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

// Get global email statistics
router.get('/stats', async (req, res) => {
  try {
    const { date_from, date_to, campaign_id } = req.query;

    let dateFilter = '';
    let params = [];
    let paramIndex = 1;

    const conditions = [];
    if (date_from) {
      conditions.push(`created_at >= $${paramIndex++}`);
      params.push(new Date(date_from));
    }
    if (date_to) {
      conditions.push(`created_at <= $${paramIndex++}`);
      params.push(new Date(date_to));
    }
    if (campaign_id) {
      conditions.push(`campaign_id = $${paramIndex++}`);
      params.push(campaign_id);
    }

    if (conditions.length > 0) {
      dateFilter = `WHERE ${conditions.join(' AND ')}`;
    }

    const client = await pool.connect();
    try {
      // Get overall statistics
      const statsResult = await client.query(`
        SELECT 
          COUNT(*) as total_emails,
          COUNT(CASE WHEN status = 'pending' THEN 1 END) as pending,
          COUNT(CASE WHEN status = 'processing' THEN 1 END) as processing,
          COUNT(CASE WHEN status = 'sent' THEN 1 END) as sent,
          COUNT(CASE WHEN status = 'delivered' THEN 1 END) as delivered,
          COUNT(CASE WHEN status = 'bounced' THEN 1 END) as bounced,
          COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed,
          COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END) as total_opens,
          COUNT(CASE WHEN clicked_at IS NOT NULL THEN 1 END) as total_clicks,
          COUNT(CASE WHEN unsubscribed_at IS NOT NULL THEN 1 END) as total_unsubscribes,
          COUNT(DISTINCT CASE WHEN opened_at IS NOT NULL THEN id END) as unique_opens,
          COUNT(DISTINCT CASE WHEN clicked_at IS NOT NULL THEN id END) as unique_clicks,
          -- Provider breakdown
          COUNT(CASE WHEN provider = 'ses' THEN 1 END) as ses_emails,
          COUNT(CASE WHEN provider = 'sendgrid' THEN 1 END) as sendgrid_emails,
          COUNT(CASE WHEN provider = 'smtp' THEN 1 END) as smtp_emails
        FROM emails
        ${dateFilter}
      `, params);

      // Get hourly breakdown for the last 24 hours
      const hourlyResult = await client.query(`
        SELECT 
          DATE_TRUNC('hour', created_at) as hour,
          COUNT(*) as emails_sent,
          COUNT(CASE WHEN status = 'delivered' THEN 1 END) as delivered,
          COUNT(CASE WHEN opened_at IS NOT NULL THEN 1 END) as opened,
          COUNT(CASE WHEN clicked_at IS NOT NULL THEN 1 END) as clicked
        FROM emails
        WHERE created_at >= NOW() - INTERVAL '24 hours'
        ${campaign_id ? 'AND campaign_id = $' + (params.length + 1) : ''}
        GROUP BY DATE_TRUNC('hour', created_at)
        ORDER BY hour DESC
        LIMIT 24
      `, campaign_id ? [...params, campaign_id] : params);

      // Get top domains by delivery issues
      const domainsResult = await client.query(`
        SELECT 
          SPLIT_PART(recipient_email, '@', 2) as domain,
          COUNT(*) as total,
          COUNT(CASE WHEN status = 'bounced' THEN 1 END) as bounced,
          ROUND(
            (COUNT(CASE WHEN status = 'bounced' THEN 1 END)::numeric / COUNT(*)::numeric) * 100, 2
          ) as bounce_rate
        FROM emails
        ${dateFilter}
        GROUP BY SPLIT_PART(recipient_email, '@', 2)
        HAVING COUNT(*) > 10
        ORDER BY bounce_rate DESC, total DESC
        LIMIT 10
      `, params);

      const stats = statsResult.rows[0];
      
      // Calculate rates
      const deliveryRate = stats.total_emails > 0 ? 
        ((stats.delivered / stats.total_emails) * 100).toFixed(2) : 0;
      
      const openRate = (stats.sent + stats.delivered) > 0 ? 
        ((stats.unique_opens / (stats.sent + stats.delivered)) * 100).toFixed(2) : 0;
      
      const clickRate = stats.unique_opens > 0 ? 
        ((stats.unique_clicks / stats.unique_opens) * 100).toFixed(2) : 0;

      const bounceRate = stats.total_emails > 0 ? 
        ((stats.bounced / stats.total_emails) * 100).toFixed(2) : 0;

      res.json({
        success: true,
        data: {
          overview: {
            ...stats,
            delivery_rate: parseFloat(deliveryRate),
            open_rate: parseFloat(openRate),
            click_through_rate: parseFloat(clickRate),
            bounce_rate: parseFloat(bounceRate)
          },
          hourly_breakdown: hourlyResult.rows,
          top_domains: domainsResult.rows
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Analytics stats error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

// Get events with pagination
router.get('/events', async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = Math.min(parseInt(req.query.limit) || 50, 200);
    const offset = (page - 1) * limit;
    
    const { email_id, event_type, date_from, date_to } = req.query;

    let whereConditions = [];
    let params = [];
    let paramIndex = 1;

    if (email_id) {
      whereConditions.push(`ev.email_id = $${paramIndex++}`);
      params.push(email_id);
    }

    if (event_type) {
      whereConditions.push(`ev.event_type = $${paramIndex++}`);
      params.push(event_type);
    }

    if (date_from) {
      whereConditions.push(`ev.timestamp >= $${paramIndex++}`);
      params.push(new Date(date_from));
    }

    if (date_to) {
      whereConditions.push(`ev.timestamp <= $${paramIndex++}`);
      params.push(new Date(date_to));
    }

    const whereClause = whereConditions.length > 0 ? 
      `WHERE ${whereConditions.join(' AND ')}` : '';

    const client = await pool.connect();
    try {
      // Get total count
      const countResult = await client.query(`
        SELECT COUNT(*) as total
        FROM email_events ev
        ${whereClause}
      `, params);

      const totalEvents = parseInt(countResult.rows[0].total);
      const totalPages = Math.ceil(totalEvents / limit);

      // Get paginated events
      const eventsResult = await client.query(`
        SELECT 
          ev.id,
          ev.email_id,
          ev.event_type,
          ev.event_data,
          ev.timestamp,
          ev.ip_address,
          ev.user_agent,
          e.recipient_email,
          e.campaign_id,
          e.subject
        FROM email_events ev
        LEFT JOIN emails e ON ev.email_id = e.id
        ${whereClause}
        ORDER BY ev.timestamp DESC
        LIMIT $${paramIndex++} OFFSET $${paramIndex++}
      `, [...params, limit, offset]);

      res.json({
        success: true,
        data: {
          events: eventsResult.rows,
          pagination: {
            current_page: page,
            total_pages: totalPages,
            total_items: totalEvents,
            items_per_page: limit,
            has_next: page < totalPages,
            has_prev: page > 1
          }
        }
      });

    } finally {
      client.release();
    }

  } catch (error) {
    console.error('Analytics events error:', error.message);
    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

module.exports = router;