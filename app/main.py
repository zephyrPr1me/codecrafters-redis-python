import socket
import threading

class Database:
    def __init__(self):
        self.data = {}

    def set(self, key: str, value: str):
        self.data[key] = value

    def get(self, key: str):
        return self.data.get(key)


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

def handle_client(conn: socket.socket):
    with conn:
        while True:
            data = conn.recv(1024)
            if not data:
                return
            resp_parser.feed(data)
            recived_message = resp_parser.parse()
            print(f"Received message: {recived_message}")
            if recived_message[0] == "PING":
                conn.sendall(b"+PONG\r\n")
            if recived_message[0] == "ECHO":
                conn.sendall(f"${len(recived_message[1])}\r\n{recived_message[1]}\r\n".encode())
            if recived_message[0] == "SET":
                db.set(recived_message[1], recived_message[2])
                conn.sendall(b"+OK\r\n")
            if recived_message[0] == "GET":
                value = db.get(recived_message[1])
                if value is None:
                    conn.sendall(b"$-1\r\n")
                else:
                    conn.sendall(f"${len(value)}\r\n{value}\r\n".encode())


def main():
    # You can use print statements as follows for debugging, they'll be visible when running tests.
    print("Logs from your program will appear here!")


    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    while True:
        conn, _ = server_socket.accept()
        threading.Thread(target=handle_client, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
