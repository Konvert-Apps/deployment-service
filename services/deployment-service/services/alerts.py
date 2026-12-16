"""Best-effort operational alerts for the onboarding worker."""

import os
import smtplib
import ssl
import threading
from dataclasses import dataclass
from email.message import EmailMessage
from queue import Empty, Full, Queue

import requests

from shared.utils.logger import get_logger


logger = get_logger("deployment-service.alerts")
QUEUE_SIZE = 100
MAX_ACTIVE_FAILURES = 2048


@dataclass(frozen=True)
class AlertEvent:
    kind: str
    component: str
    reason: str
    brand_id: str = ""
    brand_name: str = ""
    job_id: str = ""
    rollback_status: str = ""

    @property
    def needs_cleanup(self) -> bool:
        return self.rollback_status in ("partial", "unverified")


class AlertDispatcher:
    def __init__(self):
        self._environment = os.getenv("ALERT_ENV_LABEL", "").strip()
        self._slack_url = os.getenv("SLACK_ALERTS_WEBHOOK_URL", "").strip()
        if os.getenv("SLACK_ALERTS_SWITCH", "true").strip().lower() != "true":
            self._slack_url = ""
        self._sender = os.getenv("ALERT_EMAIL_FROM", "").strip()
        self._recipients = [
            address.strip() for address in os.getenv("ALERT_EMAIL_TO", "").split(",") if address.strip()
        ]
        if os.getenv("EMAIL_ALERTS_SWITCH", "true").strip().lower() != "true":
            self._recipients = []
        self._gmail_password = os.getenv("GMAIL_APP_PASS", "").strip()
        self._region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        self._ses = None
        self._queue: Queue[AlertEvent] = Queue(maxsize=QUEUE_SIZE)
        self._stopping = threading.Event()
        self._lock = threading.Lock()
        self._active: dict[tuple[str, str, str, str], bool] = {}
        self._thread = None

    def start(self) -> None:
        if self._slack_url or (self._sender and self._recipients):
            self._thread = threading.Thread(target=self._run, name="onboarding-alerts", daemon=True)
            self._thread.start()

    def close(self, timeout: float = 20) -> None:
        with self._lock:
            self._stopping.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    def report(self, event: AlertEvent) -> None:
        key = (event.brand_id, event.component, event.kind, event.reason)
        with self._lock:
            if key in self._active and (self._active[key] or not event.needs_cleanup):
                logger.info("ALERT_DEDUPED kind=%s component=%s job_id=%s", event.kind, event.component, event.job_id)
                return
            if self._enqueue(event):
                if key not in self._active and len(self._active) >= MAX_ACTIVE_FAILURES:
                    self._active.pop(next(iter(self._active)))
                self._active[key] = event.needs_cleanup

    def recover(self, *, brand_id="", brand_name="", job_id="", component="onboarding") -> None:
        with self._lock:
            keys = [
                key for key in self._active
                if key[0] == brand_id and (brand_id or key[1] == component)
            ]
            if not keys:
                return
            reason = "Onboarding completed successfully." if brand_id else "The worker operation resumed."
            if self._enqueue(AlertEvent("RECOVERED", component, reason, brand_id, brand_name, job_id)):
                for key in keys:
                    del self._active[key]

    def _enqueue(self, event: AlertEvent) -> bool:
        if self._stopping.is_set():
            return False
        if self._thread:
            try:
                self._queue.put_nowait(event)
            except Full:
                logger.error("ALERT_QUEUE_FULL kind=%s component=%s job_id=%s", event.kind, event.component, event.job_id)
                return False
        logger.info(
            "ALERT_EMITTED kind=%s component=%s job_id=%s rollback=%s delivery=%s",
            event.kind, event.component, event.job_id, event.rollback_status, "queued" if self._thread else "log only",
        )
        return True

    def _run(self) -> None:
        while not self._stopping.is_set() or not self._queue.empty():
            try:
                event = self._queue.get(timeout=0.2)
            except Empty:
                continue
            self._deliver(event)

    def _deliver(self, event: AlertEvent) -> None:
        title = event.kind.replace("_", " ").title()
        if event.needs_cleanup:
            title = f"Cleanup needs attention - {title}"
        subject = f"[DEPLOYMENT-SERVICE] {title}"
        fields = (
            ("Environment", self._environment), ("Component", event.component),
            ("Brand", event.brand_name), ("Brand ID", event.brand_id), ("Job ID", event.job_id),
            ("Reason", event.reason), ("Rollback", event.rollback_status),
        )
        body = "\n".join(
            f"{label}: {' '.join(str(value).split())[:500]}" for label, value in fields if value
        )
        if self._sender and self._recipients:
            try:
                self._send_email(subject, body)
                logger.info("ALERT_EMAIL_SENT kind=%s job_id=%s", event.kind, event.job_id)
            except Exception as exc:
                logger.error("ALERT_EMAIL_FAILED error=%s", type(exc).__name__)
        if self._slack_url:
            try:
                response = requests.post(
                    self._slack_url,
                    json={"text": f"{subject}\n{body}", "mrkdwn": False},
                    timeout=5,
                    allow_redirects=False,
                )
                if 200 <= response.status_code < 300:
                    logger.info("ALERT_SLACK_SENT kind=%s job_id=%s", event.kind, event.job_id)
                else:
                    logger.error("ALERT_SLACK_FAILED status=%s", response.status_code)
            except Exception as exc:
                logger.error("ALERT_SLACK_FAILED error=%s", type(exc).__name__)

    def _send_email(self, subject: str, body: str) -> None:
        if self._gmail_password:
            message = EmailMessage()
            message["Subject"] = subject
            message["From"] = self._sender
            message["To"] = ", ".join(self._recipients)
            message.set_content(body)
            with smtplib.SMTP("smtp.gmail.com", 587, timeout=10) as server:
                server.starttls(context=ssl.create_default_context())
                server.login(self._sender, self._gmail_password)
                refused = server.send_message(message)
            if refused:
                logger.warning("ALERT_EMAIL_PARTIAL refused_recipients=%s", len(refused))
            return

        if self._ses is None:
            import boto3
            from botocore.config import Config

            self._ses = boto3.client(
                "ses", region_name=self._region,
                config=Config(connect_timeout=5, read_timeout=5, retries={"total_max_attempts": 2}),
            )
        self._ses.send_email(
            Source=self._sender,
            Destination={"ToAddresses": self._recipients},
            Message={
                "Subject": {"Data": subject, "Charset": "UTF-8"},
                "Body": {"Text": {"Data": body, "Charset": "UTF-8"}},
            },
        )
