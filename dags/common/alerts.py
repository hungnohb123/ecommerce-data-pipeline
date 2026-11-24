import os
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SENDER_EMAIL = os.getenv("ALERT_SENDER_EMAIL", "ssnguyenthang8989@gmail.com")
SENDER_APP_PASSWORD = os.getenv("ALERT_APP_PASSWORD", "pmoylraalytyxjso")
RECEIVER_EMAIL = os.getenv("ALERT_RECEIVER_EMAIL", "ssnguyenthang8989@gmail.com")

def send_email_alert(subject: str, html_body: str):
    """Gửi email cảnh báo định dạng HTML qua Gmail SMTP."""
    if not SENDER_APP_PASSWORD or SENDER_APP_PASSWORD == "16_ky_tu_app_password":
        logging.warning("Chưa cấu hình ALERT_APP_PASSWORD. Bỏ qua gửi Email.")
        return

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = f"Airflow Pipeline Monitor <{SENDER_EMAIL}>"
    msg["To"] = RECEIVER_EMAIL
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    try:
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT, timeout=15) as server:
            server.starttls()
            server.login(SENDER_EMAIL, SENDER_APP_PASSWORD)
            server.sendmail(SENDER_EMAIL, RECEIVER_EMAIL, msg.as_string())
        logging.info(f"Đã gửi email cảnh báo lỗi thành công tới {RECEIVER_EMAIL}.")
    except Exception as e:
        logging.error(f"Lỗi khi gửi Email cảnh báo: {e}")


def task_failure_alert_callback(context):
    """Tự động kích hoạt khi bất kỳ task nào trong DAG bị Fail."""
    task_instance = context.get("task_instance")
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    run_id = context.get("run_id")
    logical_date = context.get("logical_date")
    exception = context.get("exception")
    log_url = task_instance.log_url.replace("localhost", "127.0.0.1")

    subject = f"🚨 [AIRFLOW FAILED] DAG: {dag_id} | Task: {task_id}"

    html_body = f"""
    <html>
      <body style="font-family: Arial, sans-serif; line-height: 1.6; color: #333;">
        <h2 style="color: #d93025;">🚨 CẢNH BÁO SỰ CỐ PIPELINE (AIRFLOW ALERT)</h2>
        <p>Hệ thống điều phối phát hiện một tác vụ bị thất bại trong quá trình thực thi:</p>
        <table style="border-collapse: collapse; width: 100%; max-width: 650px;">
          <tr>
            <td style="padding: 8px; border: 1px solid #ddd; font-weight: bold; width: 160px;">DAG ID</td>
            <td style="padding: 8px; border: 1px solid #ddd;"><code>{dag_id}</code></td>
          </tr>
          <tr>
            <td style="padding: 8px; border: 1px solid #ddd; font-weight: bold;">Task bị lỗi</td>
            <td style="padding: 8px; border: 1px solid #ddd; color: #d93025;"><b>{task_id}</b></td>
          </tr>
          <tr>
            <td style="padding: 8px; border: 1px solid #ddd; font-weight: bold;">Thời gian chạy</td>
            <td style="padding: 8px; border: 1px solid #ddd;">{logical_date}</td>
          </tr>
          <tr>
            <td style="padding: 8px; border: 1px solid #ddd; font-weight: bold;">Run ID</td>
            <td style="padding: 8px; border: 1px solid #ddd;"><code>{run_id}</code></td>
          </tr>
        </table>
        <h4 style="margin-top: 16px;">❌ Chi tiết lỗi (Exception):</h4>
        <pre style="background-color: #f8f9fa; padding: 12px; border-left: 4px solid #d93025; overflow-x: auto;">{str(exception)[:600]}</pre>
        <p style="margin-top: 16px;">
          👉 <a href="{log_url}" style="background-color: #1a73e8; color: white; padding: 10px 16px; text-decoration: none; border-radius: 4px;">Xem trực tiếp Task Logs trên Airflow UI</a>
        </p>
      </body>
    </html>
    """

    logging.error(f"Triggering email failure alert for DAG={dag_id}, Task={task_id}")
    send_email_alert(subject, html_body)