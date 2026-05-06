# 💬 Sistema de Mensajería con Middleware — Python

Proyecto académico que implementa comunicación entre múltiples usuarios mediante un **middleware broker** centralizado, desarrollado completamente en Python usando sockets TCP y multithreading.

---

## 📐 Arquitectura

```
 Cliente A ──┐
 Cliente B ──┼──► [ Middleware Broker ] ──► Enrutamiento de mensajes
 Cliente C ──┘         (servidor)              y archivos
```

El **Middleware Broker** actúa como intermediario entre todos los clientes:
- Registra y autentica usuarios.
- Enruta mensajes punto a punto (unicast) y masivos (broadcast).
- Gestiona la transferencia de archivos/datos binarios en Base64.
- Registra todas las operaciones en un log de auditoría.

### Protocolo de comunicación

Todos los mensajes usan **JSON con prefijo de longitud de 4 bytes** (big-endian):

```
┌──────────────┬───────────────────────────┐
│  4 bytes     │  N bytes (JSON UTF-8)     │
│  (longitud)  │  { "type": ..., ... }     │
└──────────────┴───────────────────────────┘
```

Tipos de paquetes:

| Tipo         | Descripción                          |
|--------------|--------------------------------------|
| `login`      | Autenticación inicial del cliente    |
| `login_ok`   | Confirmación del servidor            |
| `message`    | Mensaje de texto (privado o ALL)     |
| `file`       | Transferencia de archivo (base64)    |
| `users`      | Solicitar/recibir lista de usuarios  |
| `ping/pong`  | Medición de latencia                 |
| `notification` | Aviso del sistema (conexión/desconexión) |
| `error`      | Mensaje de error del servidor        |

---

## Estructura del proyecto

```
middleware_chat/
├── server/
│   └── middleware_server.py   # Servidor middleware (broker)
├── client/
│   └── chat_client.py         # Cliente de línea de comandos
├── demo_test.py               # Prueba automatizada
├── requirements.txt           # Dependencias (ninguna externa)
└── README.md
```

---

## Cómo ejecutar

### Requisitos
- Python 3.10 o superior
- Sin dependencias externas (solo librería estándar)

### 1. Iniciar el servidor

```bash
python server/middleware_server.py
```

### 2. Conectar clientes (en terminales separadas)

```bash
python client/chat_client.py
```

Se puede conectar localmente o desde otra máquina indicando la IP:

```bash
python client/chat_client.py 192.168.1.5 5555
```

### 3. Comandos del cliente

```
@usuario <texto>         → Mensaje privado
@ALL <texto>             → Broadcast a todos los usuarios
/usuarios                → Ver quién está en línea
/enviar @usuario ruta    → Enviar un archivo
/ping                    → Medir latencia con el servidor
/ayuda                   → Ver todos los comandos
/salir                   → Desconectarse
```

---

## Ejecutar la demo automatizada

```bash
python demo_test.py
```

La demo levanta el servidor internamente, conecta 3 usuarios simulados (Alice, Bob, Carlos) y verifica:
- Mensajes privados entre usuarios
- Broadcast a todos
- Transferencia de archivo con verificación de integridad
- Consulta de usuarios en línea

---

## Ejemplo de sesión

**Servidor:**
```
[10:30:01] Middleware escuchando en 0.0.0.0:5555
[10:30:05] + Conectado: Alice  |  Usuarios activos: ['Alice']
[10:30:07] + Conectado: Bob    |  Usuarios activos: ['Alice', 'Bob']
[10:30:10] [MSG] Alice -> Bob: Hola Bob!
[10:30:15] [FILE] Alice -> Bob: reporte.pdf (24500 bytes)
```

**Cliente Alice:**
```
>> @Bob Hola Bob! 👋
>> @ALL ¿Alguien más se conecta?
>> /enviar @Bob documentos/reporte.pdf
  Archivo 'reporte.pdf' enviado a Bob.
>> /usuarios
  Usuarios en línea: Alice, Bob, Carlos
```

---

## Componentes clave del Middleware

| Componente           | Responsabilidad                                      |
|----------------------|------------------------------------------------------|
| `MiddlewareBroker`   | Registro de clientes, enrutamiento, log de auditoría |
| `handle_client()`    | Hilo dedicado por conexión TCP                       |
| `recv_packet()`      | Deserialización con prefijo de longitud              |
| `send_packet()`      | Serialización y envío atómico                        |
| `receiver()` (cliente) | Hilo asíncrono de recepción en el cliente         |

---
