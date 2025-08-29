const nodemailer = require('nodemailer');

class EmailProvider {
  constructor() {
    this.providers = {
      ses: this.createSESTransporter(),
      sendgrid: this.createSendGridTransporter(),
      smtp: this.createSMTPTransporter()
    };
    this.currentProvider = 'ses';
    this.failoverCounts = new Map();
    this.circuitBreaker = new Map();
  }

  createSESTransporter() {
    return nodemailer.createTransporter({
      SES: {
        accessKeyId: process.env.AWS_SES_ACCESS_KEY,
        secretAccessKey: process.env.AWS_SES_SECRET_KEY,
        region: process.env.AWS_SES_REGION || 'us-east-1'
      }
    });
  }

  createSendGridTransporter() {
    return nodemailer.createTransporter({
      service: 'SendGrid',
      auth: {
        user: 'apikey',
        pass: process.env.SENDGRID_API_KEY
      }
    });
  }

  createSMTPTransporter() {
    return nodemailer.createTransporter({
      host: process.env.SMTP_HOST || 'localhost',
      port: process.env.SMTP_PORT || 587,
      secure: process.env.SMTP_SECURE === 'true',
      auth: {
        user: process.env.SMTP_USER,
        pass: process.env.SMTP_PASS
      }
    });
  }

  async sendEmail(emailData) {
    const { to, subject, templateData, campaignId, emailId } = emailData;
    
    let provider = this.selectProvider();
    let attempts = 0;
    const maxAttempts = Object.keys(this.providers).length;

    while (attempts < maxAttempts) {
      try {
        if (this.isCircuitBreakerOpen(provider)) {
          provider = this.getNextProvider(provider);
          attempts++;
          continue;
        }

        const transporter = this.providers[provider];
        if (!transporter) {
          throw new Error(`Provider ${provider} not configured`);
        }

        const mailOptions = {
          from: process.env.FROM_EMAIL || 'noreply@example.com',
          to,
          subject,
          html: this.renderTemplate(templateData),
          headers: {
            'X-Campaign-ID': campaignId,
            'X-Email-ID': emailId,
            'X-Provider': provider
          }
        };

        const result = await transporter.sendMail(mailOptions);
        
        this.failoverCounts.delete(provider);
        this.closeCircuitBreaker(provider);

        return {
          success: true,
          messageId: result.messageId,
          provider,
          response: result.response
        };

      } catch (error) {
        console.error(`Provider ${provider} failed:`, error.message);
        
        this.recordFailure(provider);
        
        if (this.shouldOpenCircuitBreaker(provider)) {
          this.openCircuitBreaker(provider);
        }

        provider = this.getNextProvider(provider);
        attempts++;

        if (attempts >= maxAttempts) {
          return {
            success: false,
            error: `All email providers failed. Last error: ${error.message}`,
            provider: null
          };
        }
      }
    }
  }

  selectProvider() {
    const providers = Object.keys(this.providers);
    const availableProviders = providers.filter(p => !this.isCircuitBreakerOpen(p));
    
    if (availableProviders.length === 0) {
      return this.currentProvider;
    }
    
    return availableProviders[Math.floor(Math.random() * availableProviders.length)];
  }

  getNextProvider(currentProvider) {
    const providers = Object.keys(this.providers);
    const currentIndex = providers.indexOf(currentProvider);
    return providers[(currentIndex + 1) % providers.length];
  }

  recordFailure(provider) {
    const current = this.failoverCounts.get(provider) || 0;
    this.failoverCounts.set(provider, current + 1);
  }

  shouldOpenCircuitBreaker(provider) {
    const failures = this.failoverCounts.get(provider) || 0;
    return failures >= 5;
  }

  openCircuitBreaker(provider) {
    this.circuitBreaker.set(provider, {
      opened: Date.now(),
      timeout: 60000 // 1 minute
    });
    console.log(`Circuit breaker opened for provider: ${provider}`);
  }

  closeCircuitBreaker(provider) {
    this.circuitBreaker.delete(provider);
  }

  isCircuitBreakerOpen(provider) {
    const breaker = this.circuitBreaker.get(provider);
    if (!breaker) return false;

    const now = Date.now();
    if (now - breaker.opened > breaker.timeout) {
      this.closeCircuitBreaker(provider);
      return false;
    }

    return true;
  }

  renderTemplate(templateData) {
    let html = templateData.html || '<p>Hello {{name}}</p>';
    
    Object.keys(templateData).forEach(key => {
      const regex = new RegExp(`{{${key}}}`, 'g');
      html = html.replace(regex, templateData[key] || '');
    });

    html += `<img src="${process.env.TRACKING_URL || 'http://localhost:3000'}/track/open/{{email_id}}" width="1" height="1" style="display:none;" />`;
    
    return html;
  }

  async getProviderStatus() {
    const status = {};
    
    for (const [name, transporter] of Object.entries(this.providers)) {
      try {
        await transporter.verify();
        status[name] = {
          healthy: true,
          circuitBreaker: this.isCircuitBreakerOpen(name),
          failures: this.failoverCounts.get(name) || 0
        };
      } catch (error) {
        status[name] = {
          healthy: false,
          error: error.message,
          circuitBreaker: this.isCircuitBreakerOpen(name),
          failures: this.failoverCounts.get(name) || 0
        };
      }
    }

    return status;
  }
}

module.exports = { EmailProvider };