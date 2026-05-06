"""
Cliente de Mensajería con Middleware
Interfaz de línea de comandos para conectarse al broker y chatear / transferir archivos.
"""

import socket
import threading
import json
import base64
import os
import sys
from datetime import datetime

HOST = "127.0.0.1"
PORT = 5555
BUFFER_SIZE = 4096
DOWNLOADS_DIR = "descargas"


# ── Utilidades de red ──────────────────────────────────────────

def recv_packet(conn: socket.socket) -> dict | None:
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


def send_packet(conn: socket.socket, packet: dict):
    raw = json.dumps(packet, ensure_ascii=False).encode("utf-8")
    length = len(raw).to_bytes(4, "big")
    conn.sendall(length + raw)


# ── Recepción asíncrona ────────────────────────────────────────

def receiver(conn: socket.socket, username: str):
    """Hilo dedicado a recibir mensajes del servidor y mostrarlos."""
    os.makedirs(DOWNLOADS_DIR, exist_ok=True)

    while True:
        pkt = recv_packet(conn)
        if pkt is None:
            print("\n[!] Conexión cerrada por el servidor.")
            os._exit(0)

        ptype = pkt.get("type")

        if ptype == "message":
            sender = pkt["from"]
            dest   = pkt["to"]
            ts     = pkt.get("time", "")
            content = pkt["content"]
            tag = "[TODOS]" if dest == "ALL" else f"[{sender}→ti]"
            print(f"\n  {ts} {tag} {sender}: {content}")
            print(">> ", end="", flush=True)

        elif ptype == "file":
            sender   = pkt["from"]
            filename = pkt["filename"]
            data_b64 = pkt["data"]
            ts       = pkt.get("time", "")
            raw      = base64.b64decode(data_b64)
            save_path = os.path.join(DOWNLOADS_DIR, filename)
            with open(save_path, "wb") as f:
                f.write(raw)
            print(f"\n  {ts} [ARCHIVO] {sender} te envió '{filename}' ({len(raw)} bytes) → guardado en {save_path}")
            print(">> ", end="", flush=True)

        elif ptype == "notification":
            print(f"\n  *** {pkt['content']} ***")
            print(">> ", end="", flush=True)

        elif ptype == "users":
            users = pkt.get("list", [])
            print(f"\n  Usuarios en línea: {', '.join(users)}")
            print(">> ", end="", flush=True)

        elif ptype == "pong":
            latencia = round((datetime.now().timestamp() - pkt["time"]) * 1000, 2)
            print(f"\n  Pong! Latencia: {latencia} ms")
            print(">> ", end="", flush=True)

        elif ptype == "error":
            print(f"\n  [ERROR] {pkt['content']}")
            print(">> ", end="", flush=True)


# ── Interfaz de usuario ────────────────────────────────────────

HELP = """
╔══════════════════════════════════════════════════════╗
║            Comandos disponibles                      ║
╠══════════════════════════════════════════════════════╣
║  @usuario <texto>       Mensaje privado              ║
║  @ALL <texto>           Broadcast a todos            ║
║  /usuarios              Ver usuarios en línea        ║
║  /enviar @usuario ruta  Enviar archivo               ║
║  /ping                  Medir latencia               ║
║  /ayuda                 Mostrar esta ayuda           ║
║  /salir                 Desconectarse                ║
╚══════════════════════════════════════════════════════╝
"""


def run_client(host: str, port: int):
    # ── Pedir nombre de usuario ────────────────────────────────
    username = input("Ingresa tu nombre de usuario: ").strip()
    if not username:
        print("Nombre inválido.")
        return

    # ── Conectar al servidor ───────────────────────────────────
    try:
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        conn.connect((host, port))
    except ConnectionRefusedError:
        print(f"No se pudo conectar a {host}:{port}. ¿Está el servidor en línea?")
        return

    # ── Login ──────────────────────────────────────────────────
    send_packet(conn, {"type": "login", "username": username})
    response = recv_packet(conn)

    if response is None or response.get("type") == "error":
        print(f"Error: {response.get('content') if response else 'Sin respuesta'}")
        conn.close()
        return

    online = response.get("users", [])
    print(f"\n  Bienvenido, {username}! Usuarios en línea: {', '.join(online)}")
    print(HELP)

    # ── Lanzar hilo receptor ───────────────────────────────────
    t = threading.Thread(target=receiver, args=(conn, username), daemon=True)
    t.start()

    # ── Bucle de entrada ───────────────────────────────────────
    try:
        while True:
            line = input(">> ").strip()
            if not line:
                continue

            # Mensaje privado o broadcast
            if line.startswith("@"):
                parts = line.split(" ", 1)
                dest    = parts[0][1:]   # quitar @
                content = parts[1] if len(parts) > 1 else ""
                if not content:
                    print("  Escribe un mensaje después del destinatario.")
                    continue
                send_packet(conn, {"type": "message", "to": dest, "content": content})

            elif line == "/usuarios":
                send_packet(conn, {"type": "users"})

            elif line == "/ping":
                import time
                send_packet(conn, {"type": "ping"})

            elif line.startswith("/enviar"):
                # /enviar @usuario ruta/al/archivo
                parts = line.split(" ", 2)
                if len(parts) < 3:
                    print("  Uso: /enviar @usuario ruta/al/archivo")
                    continue
                dest      = parts[1].lstrip("@")
                filepath  = parts[2].strip()
                if not os.path.isfile(filepath):
                    print(f"  Archivo no encontrado: {filepath}")
                    continue
                with open(filepath, "rb") as f:
                    raw = f.read()
                data_b64 = base64.b64encode(raw).decode()
                filename = os.path.basename(filepath)
                send_packet(conn, {
                    "type": "file",
                    "to": dest,
                    "filename": filename,
                    "data": data_b64
                })
                print(f"  Archivo '{filename}' enviado a {dest}.")

            elif line == "/ayuda":
                print(HELP)

            elif line == "/salir":
                print("  Hasta luego!")
                break

            else:
                print("  Comando no reconocido. Escribe /ayuda para ver los comandos.")

    except (KeyboardInterrupt, EOFError):
        print("\n  Desconectando...")
    finally:
        conn.close()


# ── Punto de entrada ───────────────────────────────────────────

if __name__ == "__main__":
    h = sys.argv[1] if len(sys.argv) > 1 else HOST
    p = int(sys.argv[2]) if len(sys.argv) > 2 else PORT
    run_client(h, p)