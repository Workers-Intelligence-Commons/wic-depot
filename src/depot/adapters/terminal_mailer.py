"""Terminal adapter implementing the EmailSender port, for a depot that runs on its user's own machine."""

from ..domain.lines import say


class TerminalEmailSender:
    """Prints email OTP codes on standard output, outside the logging system, whose records may leave the machine."""

    def send_otp(self, email: str, code: str, ttl_minutes: int) -> None:
        say(f"sign-in code for {email}: {code} (expires in {ttl_minutes} minutes)")
