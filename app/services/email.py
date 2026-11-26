import asyncio
import logging
import smtplib
from email.message import EmailMessage
from html import escape
from urllib.parse import urljoin

import httpx

from app.config import settings

log = logging.getLogger(__name__)


async def send_admin_credentials(email: str, password: str, token: str) -> bool:
    try:
        accept_url = urljoin(settings.public_url.rstrip("/") + "/", f"accept/{token}")
        if settings.brevo_api_key:
            return await _send_brevo(email, password, accept_url)
        return await asyncio.to_thread(_send_smtp, email, password, accept_url)
    except Exception:
        log.exception("Could not send admin credentials email")
        return False


async def _send_brevo(email: str, password: str, accept_url: str) -> bool:
    if not settings.brevo_sender:
        log.error("BREVO_SENDER is required when BREVO_API_KEY is configured")
        return False
    html = _message_html(email, password, accept_url)
    text = (
        f"Bienvenue / مرحباً\n\nE-mail : {email}\nMot de passe temporaire : {password}\n"
        f"Lien d'activation : {accept_url}"
    )
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.post(
            "https://api.brevo.com/v3/smtp/email",
            headers={"api-key": settings.brevo_api_key},
            json={
                "sender": {"email": settings.brevo_sender},
                "to": [{"email": email}],
                "subject": "Activation de votre compte administrateur",
                "textContent": text,
                "htmlContent": html,
            },
        )
    if not response.is_success:
        log.error("Brevo rejected admin credentials email (HTTP %s)", response.status_code)
    return response.is_success


def _send_smtp(email: str, password: str, accept_url: str) -> bool:
    if not settings.smtp_host or not settings.brevo_sender:
        log.error("SMTP_HOST and BREVO_SENDER are required for SMTP fallback")
        return False
    message = EmailMessage()
    message["Subject"] = "Activation de votre compte administrateur"
    message["From"] = settings.brevo_sender
    message["To"] = email
    message.set_content(
        f"Bienvenue / مرحباً\n\nE-mail : {email}\nMot de passe temporaire : {password}\n"
        f"Lien d'activation : {accept_url}"
    )
    message.add_alternative(_message_html(email, password, accept_url), subtype="html")
    if settings.smtp_port == 465:
        smtp = smtplib.SMTP_SSL(settings.smtp_host, settings.smtp_port, timeout=10)
    else:
        smtp = smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=10)
    try:
        if settings.smtp_port != 465:
            smtp.starttls()
        if settings.smtp_username:
            smtp.login(settings.smtp_username, settings.smtp_password)
        smtp.send_message(message)
    finally:
        smtp.quit()
    return True


def _message_html(email: str, password: str, accept_url: str) -> str:
    safe_email = escape(email)
    safe_password = escape(password)
    safe_url = escape(accept_url, quote=True)
    return (
        "<html><body>"
        "<div lang='fr' dir='ltr'><h2>Bienvenue</h2>"
        "<p>Votre compte administrateur est prêt à être activé.</p>"
        f"<p>E-mail : {safe_email}</p>"
        f"<p>Mot de passe temporaire : <strong>{safe_password}</strong></p>"
        f"<p><a href='{safe_url}'>Activer mon compte</a></p></div>"
        "<hr>"
        "<div lang='ar' dir='rtl'><h2>مرحباً</h2>"
        "<p>حسابك كمسؤول جاهز للتفعيل.</p>"
        f"<p>البريد الإلكتروني: {safe_email}</p>"
        f"<p>كلمة المرور المؤقتة: <strong>{safe_password}</strong></p>"
        f"<p><a href='{safe_url}'>تفعيل الحساب</a></p></div>"
        "</body></html>"
    )
