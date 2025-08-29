const queueManager = require('../queues/emailQueue');
const crypto = require('crypto');

class WebhookHandler {
  constructor() {
    this.providers = {
      ses: this.handleSESWebhook.bind(this),
      sendgrid: this.handleSendGridWebhook.bind(this),
      mailgun: this.handleMailgunWebhook.bind(this)
    };
  }

  async handleWebhook(provider, payload, headers) {
    try {
      if (!this.providers[provider]) {
        throw new Error(`Unknown provider: ${provider}`);
      }

      // Verify webhook signature
      if (!this.verifySignature(provider, payload, headers)) {
        throw new Error('Invalid webhook signature');
      }

      const events = await this.providers[provider](payload);
      
      // Queue events for processing
      for (const event of events) {
        await queueManager.addEventJob(event, { priority: 5 });
      }

      return { success: true, processed: events.length };
    } catch (error) {
      console.error(`Webhook error for ${provider}:`, error.message);
      throw error;
    }
  }

  async handleSESWebhook(payload) {
    const events = [];
    
    if (payload.Type === 'Notification') {
      const message = JSON.parse(payload.Message);
      
      if (message.eventType === 'delivery') {
        events.push({
          email_id: this.extractEmailId(message.mail.tags),
          event_type: 'delivered',
          event_data: {
            timestamp: message.delivery.timestamp,
            smtpResponse: message.delivery.smtpResponse
          }
        });
      } else if (message.eventType === 'bounce') {
        events.push({
          email_id: this.extractEmailId(message.mail.tags),
          event_type: 'bounced',
          event_data: {
            bounceType: message.bounce.bounceType,
            bounceSubType: message.bounce.bounceSubType,
            reason: message.bounce.bouncedRecipients[0]?.diagnosticCode
          }
        });
      } else if (message.eventType === 'complaint') {
        events.push({
          email_id: this.extractEmailId(message.mail.tags),
          event_type: 'spam_complaint',
          event_data: {
            complaintFeedbackType: message.complaint.complaintFeedbackType
          }
        });
      }
    }

    return events;
  }

  async handleSendGridWebhook(payload) {
    const events = [];
    
    payload.forEach(event => {
      const emailId = event.unique_arg_email_id || event.email_id;
      
      if (!emailId) return;

      let eventType = event.event;
      
      // Map SendGrid events to our event types
      switch (event.event) {
        case 'delivered':
          eventType = 'delivered';
          break;
        case 'bounce':
        case 'blocked':
          eventType = 'bounced';
          break;
        case 'open':
          eventType = 'opened';
          break;
        case 'click':
          eventType = 'clicked';
          break;
        case 'spamreport':
          eventType = 'spam_complaint';
          break;
        case 'unsubscribe':
          eventType = 'unsubscribed';
          break;
        default:
          return;
      }

      events.push({
        email_id: emailId,
        event_type: eventType,
        event_data: {
          timestamp: event.timestamp,
          email: event.email,
          reason: event.reason,
          url: event.url,
          ip: event.ip,
          useragent: event.useragent
        },
        ip_address: event.ip,
        user_agent: event.useragent
      });
    });

    return events;
  }

  async handleMailgunWebhook(payload) {
    const events = [];
    
    const eventData = payload['event-data'] || payload;
    const emailId = eventData.tags?.email_id || eventData['user-variables']?.email_id;
    
    if (!emailId) return events;

    let eventType = eventData.event;
    
    switch (eventData.event) {
      case 'delivered':
        eventType = 'delivered';
        break;
      case 'failed':
      case 'bounced':
        eventType = 'bounced';
        break;
      case 'opened':
        eventType = 'opened';
        break;
      case 'clicked':
        eventType = 'clicked';
        break;
      case 'complained':
        eventType = 'spam_complaint';
        break;
      case 'unsubscribed':
        eventType = 'unsubscribed';
        break;
      default:
        return events;
    }

    events.push({
      email_id: emailId,
      event_type: eventType,
      event_data: {
        timestamp: eventData.timestamp,
        recipient: eventData.recipient,
        reason: eventData.reason || eventData['delivery-status']?.message,
        url: eventData.url,
        ip: eventData['client-info']?.['client-ip'],
        userAgent: eventData['client-info']?.['user-agent']
      },
      ip_address: eventData['client-info']?.['client-ip'],
      user_agent: eventData['client-info']?.['user-agent']
    });

    return events;
  }

  verifySignature(provider, payload, headers) {
    try {
      switch (provider) {
        case 'ses':
          // AWS SNS signature verification
          return this.verifySNSSignature(payload, headers);
        
        case 'sendgrid':
          // SendGrid signature verification
          const signature = headers['x-twilio-email-event-webhook-signature'];
          const timestamp = headers['x-twilio-email-event-webhook-timestamp'];
          return this.verifySendGridSignature(payload, signature, timestamp);
        
        case 'mailgun':
          // Mailgun signature verification
          const mgSignature = headers['x-mailgun-signature-256'];
          const mgTimestamp = headers['x-mailgun-timestamp'];
          const mgToken = headers['x-mailgun-token'];
          return this.verifyMailgunSignature(payload, mgSignature, mgTimestamp, mgToken);
        
        default:
          return true; // Skip verification for unknown providers
      }
    } catch (error) {
      console.error(`Signature verification failed for ${provider}:`, error.message);
      return false;
    }
  }

  verifySNSSignature(payload, headers) {
    // Simplified SNS verification - implement full verification in production
    return headers['x-amz-sns-message-type'] === 'Notification';
  }

  verifySendGridSignature(payload, signature, timestamp) {
    if (!process.env.SENDGRID_WEBHOOK_SECRET) return true;
    
    const expectedSignature = crypto
      .createHmac('sha256', process.env.SENDGRID_WEBHOOK_SECRET)
      .update(timestamp + payload)
      .digest('base64');
    
    return signature === expectedSignature;
  }

  verifyMailgunSignature(payload, signature, timestamp, token) {
    if (!process.env.MAILGUN_WEBHOOK_SECRET) return true;
    
    const expectedSignature = crypto
      .createHmac('sha256', process.env.MAILGUN_WEBHOOK_SECRET)
      .update(timestamp + token)
      .digest('hex');
    
    return signature === expectedSignature;
  }

  extractEmailId(tags) {
    if (!tags) return null;
    
    if (typeof tags === 'object') {
      return tags.email_id || tags['email-id'];
    }
    
    if (typeof tags === 'string') {
      const match = tags.match(/email_id:([^,]+)/);
      return match ? match[1] : null;
    }
    
    return null;
  }
}

module.exports = WebhookHandler;