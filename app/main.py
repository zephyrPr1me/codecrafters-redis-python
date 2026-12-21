import socket
import threading
import logging
import time
from collections import deque
from itertools import islice

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler("app.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger(__name__)



#NOTE: Realize quicklist in future
#NOTE: Realize list compression in future and LRANGE
class RedisList:
    def __init__(self) -> None:
        # NOTE: Replace str with SDS (Simple Dynamic String) in future
        self.data: dict[str, deque[str]] = {}

    def rpush(self, key: str, *args: str) -> int:
        items = self.data.setdefault(key, deque())
        items.extend(str(value) for value in args)
        return len(items)

    def lpush(self, key: str, *args: str) -> int:
        items = self.data.setdefault(key, deque())
        items.extendleft(str(value) for value in args)
        return len(items)

    def lrange(self, key: str, start: int, stop: int) -> list[str]:
        items = self.data.get(key)
        if not items:
            return []

        length = len(items)
        if start < 0:
            start = max(0, length + start)
        if stop < 0:
            stop = length + stop

        if stop < 0 or start >= length or start > stop:
            return []

        stop = min(stop, length - 1)
        return list(islice(items, start, stop + 1))

    def llen(self, key: str) -> int:
        items = self.data.get(key)
        return len(items) if items is not None else 0
    def lpop(self, key: str, count: int) -> list[str]:
        items = self.data.get(key)
        if not items:
            return []
        return [items.popleft() for _ in range(min(count, len(items)))]

class Database:
    def __init__(self, default_ttl=None, default_unit='s'):
        self._data = {}
        self.default_ttl = default_ttl
        self.default_unit = default_unit


    def set(self, key, value, ttl=None, unit=None):
        t = ttl if ttl is not None else self.default_ttl
        u = unit if unit is not None else self.default_unit
        
        if t is None:
            self._data[key] = (value, None)
        else:
            mult = 1.0 if u == 's' else 0.001
            self._data[key] = (value, time.monotonic() + t * mult)

    def get(self, key, default=None):
        if key not in self._data:
            return default
            
        value, exp = self._data[key]
        
        if exp is not None and time.monotonic() > exp:
            del self._data[key]
            return default
            
        return value


class Encoder:
    @staticmethod
    def encode_simple_string(message: str) -> bytes:
        return f"+{message}\r\n".encode()
    @staticmethod
    def encode_integer(number: int) -> bytes:
        return f":{number}\r\n".encode()
    @staticmethod
    def encode_bulk_string(message: str) -> bytes:
        return f"${len(message)}\r\n{message}\r\n".encode()
    @staticmethod
    def return_null_bulk_string() -> bytes:
        return b"$-1\r\n"
    @staticmethod
    def encode_array(messages: list) -> bytes:
        encoded_messages = b""
        for message in messages:
            if isinstance(message, str):
                encoded_messages += Encoder.encode_bulk_string(message)
            elif isinstance(message, list):
                encoded_messages += Encoder.encode_array(message)
            else:
                raise ValueError("Unsupported message type")
        return f"*{len(messages)}\r\n".encode() + encoded_messages


class RespParser:
    def __init__(self):
        self.buffer = b""

    def feed(self, data: bytes):
        self.buffer += data

    def parse(self):
        if not self.buffer:
            return None

        if self.buffer.startswith(b"+"):
            end = self.buffer.find(b"\r\n")
            if end == -1:
                return None
            line = self.buffer[1:end].decode()
            self.buffer = self.buffer[end + 2:]
            return line

        elif self.buffer.startswith(b"$"):
            end = self.buffer.find(b"\r\n")
            if end == -1:
                return None
            length = int(self.buffer[1:end])
            if len(self.buffer) < end + 2 + length + 2:
                return None
            data = self.buffer[end + 2:end + 2 + length]
            self.buffer = self.buffer[end + 2 + length + 2:]
            return data.decode()
        
        elif self.buffer.startswith(b"*"):
            end = self.buffer.find(b"\r\n")
            if end == -1:
                return None
            count = int(self.buffer[1:end])
            elements = []
            self.buffer = self.buffer[end + 2:]
            for _ in range(count):
                element = self.parse()
                if element is None:
                    return None
                elements.append(element)
            return elements

        else:
            raise ValueError("Unsupported RESP type")

resp_parser = RespParser()
db = Database()
list_store = RedisList()

def handle_client(conn: socket.socket):
    with conn:
        while True:
            data = conn.recv(1024)
            if not data:
                return
            resp_parser.feed(data)
            recived_message = resp_parser.parse()
            logger.info(f"Received message: {recived_message}")
            if recived_message[0] == "PING":
                logger.info("Received PING command, sending PONG response")
                conn.sendall(Encoder.encode_simple_string("PONG"))
            if recived_message[0] == "ECHO":
                logger.info(f"Received ECHO command, sending back: {recived_message[1]}")
                conn.sendall(Encoder.encode_bulk_string(recived_message[1]))
            if recived_message[0] == "SET":
                logger.info(f"Received SET command for key: {recived_message[1]} with value: {recived_message[2]}")
                if len(recived_message) > 3:
                    argument = recived_message[3]
                    ttl = recived_message[4]
                    if argument == "EX":
                        db.set(recived_message[1], recived_message[2], ttl=int(ttl), unit='s')
                        conn.sendall(Encoder.encode_simple_string("OK"))
                        logger.info(f"SET command executed with TTL, key: {recived_message[1]}, value: {recived_message[2]}, ttl: {ttl}, unit: {argument}")
                    elif argument == "PX":
                        db.set(recived_message[1], recived_message[2], ttl=int(ttl), unit='ms')
                        conn.sendall(Encoder.encode_simple_string("OK"))
                        logger.info(f"SET command executed with TTL, key: {recived_message[1]}, value: {recived_message[2]}, ttl: {ttl}, unit: {argument}")
                else:
                    db.set(recived_message[1], recived_message[2])
                    conn.sendall(Encoder.encode_simple_string("OK"))
            if recived_message[0] == "GET":
                logger.info(f"Received GET command for key: {recived_message[1]}")
                value = db.get(recived_message[1])  
                if value is None:
                    conn.sendall(Encoder.return_null_bulk_string())
                else:
                    conn.sendall(Encoder.encode_bulk_string(value))

            if recived_message[0] == "RPUSH":
                logger.info(f"Received RPUSH command for key: {recived_message[1]} with values: {recived_message[2:]}")
                key = recived_message[1]
                values = recived_message[2:]
                length = list_store.rpush(key, *values)
                logger.info(f"RPUSH command executed, new length of list at key '{key}': {length}")
                conn.sendall(Encoder.encode_integer(length))
                logger.info(f"Sent response for RPUSH command: {length}")

            if recived_message[0] == "LRANGE":
                logger.info(f"Received LRANGE command {recived_message[0:]}")
                listname, start_idx, stop_idx = recived_message[1], recived_message[2], recived_message[3]
                conn.sendall(Encoder.encode_array(list_store.lrange(str(listname), int(start_idx), int(stop_idx))))

            if recived_message[0] == "LPUSH":
                logger.info(f"Received LPUSH command for key: {recived_message[1]} with values: {recived_message[2:]}")
                key = recived_message[1]
                values = recived_message[2:]
                length = list_store.lpush(key, *values)
                logger.info(f"LPUSH command executed, new length of list at key '{key}': {length}")
                conn.sendall(Encoder.encode_integer(length))
                logger.info(f"Sent response for LPUSH command: {length}")

            if recived_message[0] == "LLEN":
                key = recived_message[1]
                if key:
                    length = list_store.llen(key)
                    conn.sendall(Encoder.encode_integer(length))
                else:
                    conn.sendall(Encoder.encode_integer(0))
                    
            if recived_message[0] == "LPOP":
                key = recived_message[1]
                count = int(recived_message[2]) if len(recived_message) > 2 else None
                values = list_store.lpop(key, count if count is not None else 1)

                if count is None:
                    if values:
                        conn.sendall(Encoder.encode_bulk_string(values[0]))
                    else:
                        conn.sendall(Encoder.return_null_bulk_string())
                else:
                    conn.sendall(Encoder.encode_array(values))

                logger.info(f"Sent response for LPOP command: {values}")


def main():
    logger.info("Starting server...")
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    while True:
        conn, _ = server_socket.accept()
        threading.Thread(target=handle_client, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
