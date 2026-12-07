
import socket
import threading
import json
import struct
import os
import logging

HOST = "0.0.0.0"
PORT = 5000

MAX_FILE_SIZE = 100 * 1024 * 1024
MAX_HEADER_SIZE = 65536

ALLOWED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp",
    ".mp3", ".wav", ".ogg", ".m4a", ".flac",
    ".mp4", ".webm", ".avi", ".mkv", ".mov"
}

IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp"
}

AUDIO_EXTENSIONS = {
    ".mp3", ".wav", ".ogg", ".m4a", ".flac"
}

VIDEO_EXTENSIONS = {
    ".mp4", ".webm", ".avi", ".mkv", ".mov"
}

clients = {}
clients_lock = threading.Lock()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%d.%m.%Y %H:%M:%S",
    handlers=[
        logging.FileHandler("chat_server.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger("CHAT")


class Client:
    def __init__(self, conn, username):
        self.conn = conn
        self.username = username
        self.send_lock = threading.Lock()
def receive_exact(conn, size):
    data = bytearray()

    while len(data) < size:
        chunk = conn.recv(min(65536, size - len(data)))

        if not chunk:
            return None

        data.extend(chunk)

    return bytes(data)

def receive_packet(conn):

    header = receive_exact(conn, 4)

    if header is None:
        return None

    size = struct.unpack("!I", header)[0]

    if size == 0 or size > MAX_HEADER_SIZE:
        logger.warning(
            "Некорректный размер заголовка: %s",
            size
        )
        return None

    data = receive_exact(conn, size)

    if data is None:
        return None

    try:
        packet = json.loads(data.decode("utf-8"))

        if not isinstance(packet, dict):
            return None

        return packet

    except (ValueError, UnicodeDecodeError):
        logger.warning("Получен некорректный JSON")
        return None

def send_packet(client, packet, file_data=None):

    try:
        header = json.dumps(
            packet,
            ensure_ascii=False
        ).encode("utf-8")

        with client.send_lock:

            client.conn.sendall(
                struct.pack("!I", len(header))
            )

            client.conn.sendall(header)

            if file_data is not None:
                client.conn.sendall(file_data)

        return True

    except OSError as error:

        logger.error(
            "Ошибка отправки для %s: %s",
            client.username,
            error
        )

        return False


def broadcast(packet, sender=None, file_data=None):

    with clients_lock:
        current_clients = list(clients.values())

    for client in current_clients:

        if client != sender:

            if not send_packet(client, packet, file_data):

                logger.warning(
                    "Не удалось отправить пакет пользователю %s",
                    client.username
                )

def get_media_type(filename):

    extension = os.path.splitext(filename)[1].lower()

    if extension in IMAGE_EXTENSIONS:
        return "image"

    if extension in AUDIO_EXTENSIONS:
        return "audio"

    if extension in VIDEO_EXTENSIONS:
        return "video"

    return None

def handle_client(conn, address):

    client = None

    logger.info(
        "Новое подключение: %s:%s",
        address[0],
        address[1]
    )

    try:

        # Получаем запрос на подключение
        request = receive_packet(conn)

        if request is None or request.get("type") != "join":
            logger.warning("Некорректный запрос подключения: %s", address)
            return

        username = request.get("username")

        if not isinstance(username, str):
            return

        username = username.strip()

        if not username or len(username) > 24:
            return

        client = Client(conn, username)
        with clients_lock:

            duplicate = any(
                c.username.casefold() == username.casefold()
                for c in clients.values()
            )

            if not duplicate:
                clients[conn] = client

        if duplicate:

            send_packet(client, {
                "type": "error",
                "text": "Это имя уже занято"
            })

            return

        logger.info(
            "Пользователь %s подключился. Онлайн: %s",
            username,
            len(clients)
        )

        broadcast({
            "type": "system",
            "text": f"{username} вошёл в чат"
        }, client)
        while True:

            request = receive_packet(conn)

            if request is None:
                break

            packet_type = request.get("type")

            # Обычное сообщение
            if packet_type == "chat":

                message = request.get("text")

                if not isinstance(message, str):
                    continue

                message = message.strip()

                if not message or len(message) > 2000:
                    continue

                logger.info(
                    "Сообщение от %s: %s",
                    username,
                    message
                )

                broadcast({
                    "type": "chat",
                    "username": username,
                    "text": message
                }, client)

            # Изображения, музыка и видео
            elif packet_type == "media":

                filename = request.get("filename")
                size = request.get("size")

                if not isinstance(filename, str):
                    continue

                if (
                    not isinstance(size, int)
                    or isinstance(size, bool)
                    or not 0 < size <= MAX_FILE_SIZE
                ):
                    logger.warning(
                        "Недопустимый размер файла от %s",
                        username
                    )
                    continue

                filename = os.path.basename(
                    filename.replace("\\", "/")
                )

                extension = os.path.splitext(filename)[1].lower()

                if extension not in ALLOWED_EXTENSIONS:
                    logger.warning(
                        "Неподдерживаемый файл от %s: %s",
                        username,
                        filename
                    )
                    continue

                media_type = get_media_type(filename)

                if media_type is None:
                    continue

                # Получаем файл
                file_data = receive_exact(conn, size)

                if file_data is None:

                    logger.warning(
                        "Передача файла прервана: %s",
                        username
                    )

                    break

                logger.info(
                    "%s отправил %s: %s (%.2f МБ)",
                    username,
                    media_type,
                    filename,
                    size / (1024 * 1024)
                )

                # Рассылаем всем
                broadcast({
                    "type": "media",
                    "media_type": media_type,
                    "username": username,
                    "filename": filename,
                    "size": size
                }, client, file_data)

            else:

                logger.warning(
                    "Неизвестный тип пакета от %s: %s",
                    username,
                    packet_type
                )

    except (ConnectionError, OSError) as error:

        logger.warning(
            "Соединение с %s прервано: %s",
            address,
            error
        )

    except Exception:

        logger.exception(
            "Неожиданная ошибка при обработке %s",
            address
        )

    finally:

        if client is not None:

            with clients_lock:

                clients.pop(conn, None)
                online_count = len(clients)

            logger.info(
                "Пользователь %s отключился. Онлайн: %s",
                client.username,
                online_count
            )

            broadcast({
                "type": "system",
                "text": f"{client.username} покинул чат"
            }, client)

        conn.close()

def start_server():

    server = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    server.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    try:

        server.bind((HOST, PORT))
        server.listen(50)

        logger.info("=" * 40)
        logger.info("LOCAL CHAT SERVER")
        logger.info("=" * 40)

        logger.info("Сервер запущен на порту %s", PORT)
        logger.info("Максимальный размер файла: 100 МБ")
        logger.info("Ожидание подключений...")

        while True:

            conn, address = server.accept()

            thread = threading.Thread(
                target=handle_client,
                args=(conn, address),
                daemon=True
            )

            thread.start()

    except KeyboardInterrupt:

        logger.info("Остановка сервера пользователем")

    except OSError:

        logger.exception("Ошибка запуска сервера")

    finally:

        server.close()
        logger.info("Сервер остановлен")


if __name__ == "__main__":
    start_server()
