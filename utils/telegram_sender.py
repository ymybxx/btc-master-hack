import requests
from utils.logger import setup_logger

logger = setup_logger(__name__)

class TelegramSender:
    def __init__(self, token: str, chat_id: str, message_thread_id: int = None):
        """
        Initialize Telegram Sender using requests for simplicity (synchronous).

        Args:
            token: Telegram Bot Token
            chat_id: Target Chat ID
            message_thread_id: Optional Thread ID for topics
        """
        self.token = token
        self.chat_id = chat_id
        self.message_thread_id = message_thread_id
        self.base_url = f"https://api.telegram.org/bot{token}"

    def send_message(self, text: str):
        """Send a text message."""
        if not self.token or not self.chat_id:
            logger.warning("Telegram token or chat_id not configured. Skipping message.")
            return

        url = f"{self.base_url}/sendMessage"
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": "Markdown"
        }
        if self.message_thread_id:
            payload["message_thread_id"] = self.message_thread_id

        try:
            response = requests.post(url, json=payload, timeout=10)
            response.raise_for_status()
            logger.info("Telegram message sent successfully.")
        except Exception as e:
            logger.error(f"Failed to send Telegram message: {e}")
