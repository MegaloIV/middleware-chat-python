"""
demo_test.py — Prueba automatizada del Middleware
Levanta el servidor, conecta 3 clientes, intercambia mensajes y transfiere un archivo.
Útil para verificar que todo funciona antes de la demo real.
"""

import subprocess
import socket
import threading
import time
import json
import base64
import os
import sys

HOST = "127.0.0.1"
PORT = 5556          # Puerto alternativo para no colisionar con el servidor real
BUFFER = 4096


# ── Helpers de protocolo ──────────────────────────────────────

def send_pkt(conn, packet):
    raw = json.dumps(packet, ensure_ascii=False).encode()
    conn.sendall(len(raw).to_bytes(4, "big") + raw)


def recv_pkt(conn):
    raw_len = b""
    while len(raw_len) < 4:
        c = conn.recv(4 - len(raw_len))
        if not c:
            return None
        raw_len += c
    length = int.from_bytes(raw_len, "big")
    data = b""
    while len(data) < length:
        c = conn.recv(min(BUFFER, length - len(data)))
        if not c:
            return None
        data += c
    return json.loads(data.decode())


# ── Cliente de prueba ─────────────────────────────────────────

class TestClient:
    def __init__(self, username):
        self.username = username
        self.inbox = []
        self.conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    def connect(self):
        self.conn.connect((HOST, PORT))
        send_pkt(self.conn, {"type": "login", "username": self.username})
        resp = recv_pkt(self.conn)
        assert resp and resp["type"] == "login_ok", f"Login fallido: {resp}"
        print(f"  ✓ {self.username} conectado")
        t = threading.Thread(target=self._listen, daemon=True)
        t.start()

    def _listen(self):
        while True:
            try:
                pkt = recv_pkt(self.conn)
            except OSError:
                break   # socket cerrado normalmente (WinError 10053, etc.)
            if pkt is None:
                break
            self.inbox.append(pkt)

    def send_msg(self, to, content):
        send_pkt(self.conn, {"type": "message", "to": to, "content": content})

    def send_file(self, to, filename, data_bytes):
        send_pkt(self.conn, {
            "type": "file",
            "to": to,
            "filename": filename,
            "data": base64.b64encode(data_bytes).decode()
        })

    def get_users(self):
        send_pkt(self.conn, {"type": "users"})

    def close(self):
        self.conn.close()


# ── Runner del servidor embebido ──────────────────────────────

def start_embedded_server():
    """Lanza el servidor en un hilo dentro del mismo proceso."""
    import importlib.util, types

    spec = importlib.util.spec_from_file_location(
        "mw_server",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "server", "middleware_server.py")
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    broker = mod.MiddlewareBroker()

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, PORT))
    srv.listen(10)

    def accept_loop():
        while True:
            try:
                conn, addr = srv.accept()
                t = threading.Thread(
                    target=mod.handle_client, args=(conn, addr, broker), daemon=True
                )
                t.start()
            except Exception:
                break

    threading.Thread(target=accept_loop, daemon=True).start()
    return srv


# ── Test principal ────────────────────────────────────────────

def main():
    print("\n" + "="*55)
    print("  DEMO AUTOMATIZADA — Middleware de Mensajería")
    print("="*55)

    print("\n[1] Iniciando servidor de prueba...")
    srv = start_embedded_server()
    time.sleep(0.3)
    print("  ✓ Servidor listo")

    print("\n[2] Conectando 3 clientes...")
    alice = TestClient("Alice")
    bob   = TestClient("Bob")
    carlos = TestClient("Carlos")

    alice.connect(); time.sleep(0.1)
    bob.connect();   time.sleep(0.1)
    carlos.connect(); time.sleep(0.1)

    print("\n[3] Mensajes privados...")
    alice.send_msg("Bob", "Hola Bob! 👋 Soy Alice.")
    time.sleep(0.2)
    bob.send_msg("Alice", "Hola Alice! Todo bien por acá.")
    time.sleep(0.2)
    assert any(p.get("content","").startswith("Hola Bob") for p in bob.inbox), "Bob no recibió mensaje"
    assert any(p.get("content","").startswith("Hola Alice") for p in alice.inbox), "Alice no recibió mensaje"
    print("  ✓ Mensajes privados enviados y recibidos correctamente")

    print("\n[4] Broadcast a todos...")
    carlos.send_msg("ALL", "¡Hola a todos! 🎉")
    time.sleep(0.3)
    assert any(p.get("content","").startswith("¡Hola a todos") for p in alice.inbox)
    assert any(p.get("content","").startswith("¡Hola a todos") for p in bob.inbox)
    print("  ✓ Broadcast recibido por Alice y Bob")

    print("\n[5] Transferencia de archivo...")
    file_content = b"Datos de prueba: 1,2,3\nSegunda linea\n" * 50
    alice.send_file("Bob", "reporte.txt", file_content)
    time.sleep(0.4)
    file_pkts = [p for p in bob.inbox if p.get("type") == "file"]
    assert file_pkts, "Bob no recibió el archivo"
    received = base64.b64decode(file_pkts[0]["data"])
    assert received == file_content, "Contenido del archivo no coincide"
    print(f"  ✓ Archivo recibido correctamente ({len(received)} bytes)")

    print("\n[6] Consulta de usuarios en línea...")
    alice.get_users()
    time.sleep(0.2)
    user_pkts = [p for p in alice.inbox if p.get("type") == "users"]
    assert user_pkts, "No se recibió lista de usuarios"
    users = user_pkts[-1]["list"]
    assert "Bob" in users and "Carlos" in users
    print(f"  ✓ Usuarios en línea: {users}")

    print("\n[7] Desconectando clientes...")
    alice.close(); bob.close(); carlos.close()
    time.sleep(0.3)
    srv.close()

    print("\n" + "="*55)
    print("  ✅ TODAS LAS PRUEBAS PASARON EXITOSAMENTE")
    print("="*55 + "\n")


if __name__ == "__main__":
    main()