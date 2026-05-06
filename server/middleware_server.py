"""
Middleware Server - Sistema de Mensajería en Tiempo Real
Gestiona conexiones de clientes, enrutamiento de mensajes y transferencia de datos.
"""

import socket
import threading
import json
import time
import base64
import os
from datetime import datetime

# ── Configuración ──────────────────────────────────────────────
HOST = "0.0.0.0"
PORT = 5555
BUFFER_SIZE = 4096
LOG_FILE = "server_log.txt"


def log(msg: str):
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")


# ── Middleware Broker ──────────────────────────────────────────
class MiddlewareBroker:
    """
    Núcleo del middleware:
    - Mantiene el registro de clientes conectados.
    - Enruta mensajes entre usuarios (unicast y broadcast).
    - Gestiona transferencias de archivos/datos binarios.
    - Registra todas las operaciones en un log.
    """

    def __init__(self):
        self.clients: dict[str, socket.socket] = {}  # username -> socket
        self.lock = threading.Lock()

    # ── Registro de clientes ───────────────────────────────────

    def register(self, username: str, conn: socket.socket) -> bool:
        with self.lock:
            if username in self.clients:
                return False
            self.clients[username] = conn
            log(f"+ Conectado: {username}  |  Usuarios activos: {list(self.clients.keys())}")
            return True

    def unregister(self, username: str):
        with self.lock:
            self.clients.pop(username, None)
        log(f"- Desconectado: {username}  |  Usuarios activos: {list(self.clients.keys())}")

    def online_users(self) -> list[str]:
        with self.lock:
            return list(self.clients.keys())

    # ── Envío de paquetes ──────────────────────────────────────

    def _send_packet(self, conn: socket.socket, packet: dict):
        """Serializa y envía un paquete JSON (prefijo de 4 bytes con la longitud)."""
        raw = json.dumps(packet, ensure_ascii=False).encode("utf-8")
        length = len(raw).to_bytes(4, "big")
        conn.sendall(length + raw)

    def send_to(self, destination: str, packet: dict) -> bool:
        with self.lock:
            conn = self.clients.get(destination)
        if conn is None:
            return False
        try:
            self._send_packet(conn, packet)
            return True
        except Exception as e:
            log(f"Error enviando a {destination}: {e}")
            return False

    def broadcast(self, sender: str, packet: dict):
        with self.lock:
            targets = [(u, c) for u, c in self.clients.items() if u != sender]
        for username, conn in targets:
            try:
                self._send_packet(conn, packet)
            except Exception as e:
                log(f"Error en broadcast a {username}: {e}")

    # ── Procesamiento de mensajes entrantes ───────────────────

    def process(self, sender: str, packet: dict):
        ptype = packet.get("type")

        if ptype == "message":
            dest = packet.get("to")
            content = packet.get("content", "")
            ts = datetime.now().strftime("%H:%M:%S")

            if dest == "ALL":
                log(f"[BROADCAST] {sender} -> TODOS: {content[:60]}")
                out = {"type": "message", "from": sender, "to": "ALL",
                       "content": content, "time": ts}
                self.broadcast(sender, out)
            else:
                log(f"[MSG] {sender} -> {dest}: {content[:60]}")
                out = {"type": "message", "from": sender, "to": dest,
                       "content": content, "time": ts}
                if not self.send_to(dest, out):
                    self.send_to(sender, {
                        "type": "error",
                        "content": f"Usuario '{dest}' no encontrado o desconectado."
                    })

        elif ptype == "file":
            dest = packet.get("to")
            filename = packet.get("filename", "archivo")
            data_b64 = packet.get("data", "")
            size = len(base64.b64decode(data_b64))
            log(f"[FILE] {sender} -> {dest}: {filename} ({size} bytes)")
            ts = datetime.now().strftime("%H:%M:%S")
            out = {"type": "file", "from": sender, "to": dest,
                   "filename": filename, "data": data_b64, "time": ts}
            if dest == "ALL":
                self.broadcast(sender, out)
            elif not self.send_to(dest, out):
                self.send_to(sender, {
                    "type": "error",
                    "content": f"Usuario '{dest}' no encontrado."
                })

        elif ptype == "users":
            users = self.online_users()
            self.send_to(sender, {"type": "users", "list": users})

        elif ptype == "ping":
            self.send_to(sender, {"type": "pong", "time": time.time()})

        else:
            log(f"[WARN] Paquete desconocido de {sender}: {ptype}")


# ── Hilo por cliente ───────────────────────────────────────────

def recv_packet(conn: socket.socket) -> dict | None:
    """Lee un paquete con prefijo de longitud."""
    try:
        raw_len = b""
        while len(raw_len) < 4:
            chunk = conn.recv(4 - len(raw_len))
            if not chunk:
                return None
            raw_len += chunk
        length = int.from_bytes(raw_len, "big")
        data = b""
        while len(data) < length:
            chunk = conn.recv(min(BUFFER_SIZE, length - len(data)))
            if not chunk:
                return None
            data += chunk
        return json.loads(data.decode("utf-8"))
    except Exception:
        return None


def handle_client(conn: socket.socket, addr, broker: MiddlewareBroker):
    username = None
    try:
        # Primer paquete debe ser {"type":"login","username":"..."}
        packet = recv_packet(conn)
        if not packet or packet.get("type") != "login":
            conn.close()
            return

        username = packet.get("username", "").strip()
        if not username:
            conn.close()
            return

        if not broker.register(username, conn):
            broker._send_packet(conn, {
                "type": "error",
                "content": "Nombre de usuario ya en uso."
            })
            conn.close()
            return

        # Confirmar login
        broker._send_packet(conn, {
            "type": "login_ok",
            "username": username,
            "users": broker.online_users()
        })

        # Notificar a los demás
        broker.broadcast(username, {
            "type": "notification",
            "content": f"🟢 {username} se ha conectado."
        })

        # Bucle de mensajes
        while True:
            pkt = recv_packet(conn)
            if pkt is None:
                break
            broker.process(username, pkt)

    except Exception as e:
        log(f"Error en hilo de {username or addr}: {e}")
    finally:
        if username:
            broker.unregister(username)
            broker.broadcast(username, {
                "type": "notification",
                "content": f"🔴 {username} se ha desconectado."
            })
        conn.close()


# ── Punto de entrada ───────────────────────────────────────────

def main():
    broker = MiddlewareBroker()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(20)
    log(f"Middleware escuchando en {HOST}:{PORT}")

    try:
        while True:
            conn, addr = server.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr, broker), daemon=True)
            t.start()
    except KeyboardInterrupt:
        log("Servidor detenido.")
    finally:
        server.close()


if __name__ == "__main__":
    main()