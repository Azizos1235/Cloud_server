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
    accept_url = urljoin(settings.public_url.rstrip("/") + "/", f"accept/{token}")
    safe_email = escape(email)
    safe_password = escape(password)
    safe_url = escape(accept_url, quote=True)
    text = (
        f"Bienvenue / مرحباً\n\nE-mail : {email}\n"
        f"Mot de passe temporaire : {password}\nLien d'activation : {accept_url}"
    )
    html = (
        "<html><body><div lang='fr' dir='ltr'><h2>Bienvenue</h2>"
        "<p>Votre compte administrateur est prêt à être activé.</p>"
        f"<p>E-mail : {safe_email}</p>"
        f"<p>Mot de passe temporaire : <strong>{safe_password}</strong></p>"
        f"<p><a href='{safe_url}'>Activer mon compte</a></p></div>"
        "<hr><div lang='ar' dir='rtl'><h2>مرحباً</h2>"
        "<p>حسابك كمسؤول جاهز للتفعيل.</p>"
        f"<p>البريد الإلكتروني: {safe_email}</p>"
        f"<p>كلمة المرور المؤقتة: <strong>{safe_password}</strong></p>"
        f"<p><a href='{safe_url}'>تفعيل الحساب</a></p></div></body></html>"
    )
    return await _deliver(email, "Activation de votre compte administrateur", text, html)


async def send_temporary_password(email: str, password: str) -> bool:
    safe_password = escape(password)
    text = (
        "Un mot de passe temporaire a été créé pour votre compte administrateur.\n"
        f"Mot de passe temporaire : {password}\n"
        "Vous devrez le modifier à votre prochaine connexion."
    )
    html = (
        "<html><body><p>Un mot de passe temporaire a été créé pour votre "
        "compte administrateur.</p>"
        f"<p>Mot de passe temporaire : <strong>{safe_password}</strong></p>"
        "<p>Vous devrez le modifier à votre prochaine connexion.</p></body></html>"
    )
    return await _deliver(email, "Mot de passe temporaire", text, html)


async def send_request_status(
    email: str,
    *,
    approved: bool,
    request_type: str,
    reason: str | None = None,
) -> bool:
    status = "approuvée" if approved else "refusée"
    text = f"Votre demande ({request_type}) a été {status}."
    if reason:
        text += f"\nMotif : {reason}"
    html = f"<html><body><p>{escape(text).replace(chr(10), '<br>')}</p></body></html>"
    return await _deliver(email, "Mise à jour de votre demande", text, html)


async def _deliver(email: str, subject: str, text: str, html: str) -> bool:
    try:
        if settings.brevo_api_key:
            if not settings.brevo_sender:
                log.error("BREVO_SENDER is required when BREVO_API_KEY is configured")
                return False
            async with httpx.AsyncClient(timeout=10) as client:
                response = await client.post(
                    "https://api.brevo.com/v3/smtp/email",
                    headers={"api-key": settings.brevo_api_key},
                    json={
                        "sender": {"email": settings.brevo_sender},
                        "to": [{"email": email}],
                        "subject": subject,
                        "textContent": text,
                        "htmlContent": html,
                    },
                )
            if not response.is_success:
                log.error("Email provider rejected message (HTTP %s)", response.status_code)
            return response.is_success
        if not settings.smtp_host or not settings.brevo_sender:
            log.error("SMTP_HOST and BREVO_SENDER are required to send email")
            return False
        await asyncio.to_thread(_send_smtp, email, subject, text, html)
        return True
    except Exception as error:
        log.error("Email delivery failed (%s)", type(error).__name__)
        return False


def _send_smtp(email: str, subject: str, text: str, html: str) -> None:
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = settings.brevo_sender
    message["To"] = email
    message.set_content(text)
    message.add_alternative(html, subtype="html")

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
