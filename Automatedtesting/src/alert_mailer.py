"""
Alert Mailer module for Databricks validation workflows.
Handles generating formatted HTML & text alert emails when source vs target comparison discrepancies occur,
and supports SMTP dispatch or test/dry-run logging.
"""

import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Dict, Any, List, Optional


class AlertMailer:
    """
    Mailer utility to format and send validation alert emails for PySpark Databricks jobs.
    """

    def __init__(
        self,
        smtp_host: str = "localhost",
        smtp_port: int = 25,
        smtp_user: Optional[str] = None,
        smtp_password: Optional[str] = None,
        use_tls: bool = False
    ):
        self.smtp_host = smtp_host
        self.smtp_port = smtp_port
        self.smtp_user = smtp_user
        self.smtp_password = smtp_password
        self.use_tls = use_tls

    def build_comparison_alert_payload(
        self,
        job_name: str,
        comparison_results: Dict[str, Any],
        sender: str,
        recipients: List[str]
    ) -> MIMEMultipart:
        """
        Build an email MIME message with detailed summary and mismatch records.
        """
        msg = MIMEMultipart("alternative")
        status_label = "FAILED" if not comparison_results.get("is_identical", False) else "PASSED"
        msg["Subject"] = f"[Databricks Alert] {job_name} - Validation {status_label}"
        msg["From"] = sender
        msg["To"] = ", ".join(recipients)

        summary_text = (
            f"Databricks Validation Alert: {job_name}\n"
            f"Status: {status_label}\n"
            f"Source Row Count: {comparison_results.get('source_row_count')}\n"
            f"Target Row Count: {comparison_results.get('target_row_count')}\n"
            f"Source Only Rows: {comparison_results.get('source_only_count')}\n"
            f"Target Only Rows: {comparison_results.get('target_only_count')}\n"
            f"Value Mismatch Count: {comparison_results.get('mismatch_count')}\n"
            f"Schema Match: {comparison_results.get('schema_comparison', {}).get('is_schema_match')}\n"
        )

        html_content = self.format_html_report(job_name, comparison_results, status_label)

        part_text = MIMEText(summary_text, "plain")
        part_html = MIMEText(html_content, "html")

        msg.attach(part_text)
        msg.attach(part_html)

        return msg

    def format_html_report(self, job_name: str, results: Dict[str, Any], status_label: str) -> str:
        """
        Create HTML report table suitable for Databricks alert email.
        """
        color = "#d9534f" if status_label == "FAILED" else "#5cb85c"
        schema_comp = results.get("schema_comparison", {})

        mismatch_rows_html = ""
        sample_mismatches = results.get("sample_mismatches", [])
        if sample_mismatches:
            mismatch_rows_html += "<h3>Sample Value Mismatches (up to 100)</h3>"
            mismatch_rows_html += "<table border='1' cellpadding='5' cellspacing='0' style='border-collapse:collapse;'>"
            mismatch_rows_html += "<tr style='background-color:#f2f2f2;'><th>Key / Discrepancies</th></tr>"
            for item in sample_mismatches:
                mismatch_rows_html += f"<tr><td><code>{str(item)}</code></td></tr>"
            mismatch_rows_html += "</table>"

        html = f"""
        <html>
        <body style="font-family: Arial, sans-serif;">
            <h2 style="color: {color};">Validation Job: {job_name} ({status_label})</h2>
            <table border="1" cellpadding="6" cellspacing="0" style="border-collapse: collapse;">
                <tr style="background-color: #f7f7f7;"><th>Metric</th><th>Value</th></tr>
                <tr><td>Source Row Count</td><td>{results.get('source_row_count')}</td></tr>
                <tr><td>Target Row Count</td><td>{results.get('target_row_count')}</td></tr>
                <tr><td>Source Only Rows</td><td>{results.get('source_only_count')}</td></tr>
                <tr><td>Target Only Rows</td><td>{results.get('target_only_count')}</td></tr>
                <tr><td>Mismatched Rows</td><td>{results.get('mismatch_count')}</td></tr>
                <tr><td>Schema Matched</td><td>{schema_comp.get('is_schema_match')}</td></tr>
            </table>
            {mismatch_rows_html}
        </body>
        </html>
        """
        return html

    def send_alert_email(
        self,
        job_name: str,
        comparison_results: Dict[str, Any],
        sender: str,
        recipients: List[str],
        dry_run: bool = False
    ) -> Dict[str, Any]:
        """
        Send alert mail to recipients. If dry_run is True or host is unconnectable,
        returns success status without throwing an exception.
        """
        msg = self.build_comparison_alert_payload(job_name, comparison_results, sender, recipients)

        if dry_run:
            return {
                "sent": True,
                "dry_run": True,
                "subject": msg["Subject"],
                "recipients": recipients
            }

        try:
            with smtplib.SMTP(self.smtp_host, self.smtp_port, timeout=10) as server:
                if self.use_tls:
                    server.starttls()
                if self.smtp_user and self.smtp_password:
                    server.login(self.smtp_user, self.smtp_password)
                server.sendmail(sender, recipients, msg.as_string())
            return {
                "sent": True,
                "dry_run": False,
                "subject": msg["Subject"],
                "recipients": recipients
            }
        except Exception as ex:
            return {
                "sent": False,
                "dry_run": False,
                "error": str(ex),
                "subject": msg["Subject"],
                "recipients": recipients
            }
