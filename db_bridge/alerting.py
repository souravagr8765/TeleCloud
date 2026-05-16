import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

class Alerter:
    def __init__(self, smtp_config):
        self.config = smtp_config
        self.enabled = all(key in self.config for key in ['user', 'password', 'recipient'])

    def send_alert(self, provider_name, error_message):
        if not self.enabled:
            print(f"SMTP alerting not configured. Provider '{provider_name}' is down: {error_message}")
            return

        try:
            msg = MIMEMultipart()
            msg['From'] = self.config['user']
            msg['To'] = self.config['recipient']
            msg['Subject'] = f"Database Provider Down: {provider_name}"

            body = f"The database provider '{provider_name}' is unreachable.\n\nError: {error_message}\n\nThe script will continue with remaining providers."
            msg.attach(MIMEText(body, 'plain'))

            server = smtplib.SMTP(self.config.get('server', 'smtp.gmail.com'), self.config.get('port', 587))
            server.starttls()
            server.login(self.config['user'], self.config['password'])
            server.send_message(msg)
            server.quit()
            print(f"Alert email sent for {provider_name}")
        except Exception as e:
            print(f"Failed to send alert email for {provider_name}: {e}")
