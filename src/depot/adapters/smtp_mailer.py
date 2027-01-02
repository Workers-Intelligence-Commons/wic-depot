"""Pure SMTP adapter implementing the EmailSender port (zero database dependency)."""

import smtplib
from dataclasses import dataclass
from email.message import EmailMessage

from ..ports.auth_provider import ProviderError
from ..telemetry import call


@dataclass(frozen=True)
class SmtpConfig:
    host: str
    port: int = 587
    sender: str = "noreply@localhost"
    username: str | None = None
    password: str | None = None
    use_tls: bool = True
    timeout: float = 10.0


class SmtpEmailSender:
    """Delivers short-lived email OTP codes over SMTP."""

    def __init__(self, config: SmtpConfig):
        self.config = config

    def send_otp(self, email: str, code: str, ttl_minutes: int) -> None:
        msg = EmailMessage()
        msg["Subject"] = "Your wic-depot verification code"
        msg["From"] = self.config.sender
        msg["To"] = email
        msg.set_content(
            f"Your wic-depot verification code is: {code}\n"
            f"It expires in {ttl_minutes} minutes.\n"
        )
        try:
            with (
                call("smtp", "send"),
                smtplib.SMTP(self.config.host, self.config.port, timeout=self.config.timeout) as client,
            ):
                if self.config.use_tls:
                    client.starttls()
                if self.config.username and self.config.password:
                    client.login(self.config.username, self.config.password)
                client.send_message(msg)
        except (OSError, smtplib.SMTPException) as error:
            raise ProviderError(f"failed to send verification email: {error}") from error
