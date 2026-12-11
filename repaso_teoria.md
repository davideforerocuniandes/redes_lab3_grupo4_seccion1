# Repaso Teórico — Lab 3: Sistema Pub-Sub con TCP, UDP y QUIC

---

## 1. Patrón Publicador-Suscriptor (Pub-Sub)

El patrón **pub-sub** es un modelo de comunicación asincrónica donde los productores de información (**publishers**) no envían mensajes directamente a los consumidores (**subscribers**), sino que los publican a un intermediario central llamado **broker**.

### Roles

| Rol | Descripción |
|---|---|
| **Publisher** | Genera y envía eventos categorizados por *tema* al broker. |
| **Broker** | Recibe publicaciones, mantiene el registro de suscripciones y redistribuye mensajes. |
| **Subscriber** | Se registra ante el broker para recibir mensajes de uno o más temas. |

### Desacoplamiento

La propiedad clave del patrón es el **desacoplamiento**: publishers y subscribers no se conocen entre sí. El publisher solo sabe que existe un broker; el subscriber solo sabe que existe un broker. Esto facilita la escalabilidad (se pueden agregar más suscriptores sin modificar al publisher) y la flexibilidad (un subscriber puede unirse o irse en cualquier momento).

### Protocolo de mensajes usado en el laboratorio

```
Publisher  -> Broker:     PUBLISH|tema|mensaje          (TCP / UDP)
Publisher  -> Broker:     PUBLISH|seq|tema|mensaje      (QUIC híbrido)
Subscriber -> Broker:     SUBSCRIBE|tema
Broker     -> Subscriber: [tema] mensaje                (TCP / UDP)
Broker     -> Subscriber: MSG|seq|[tema] mensaje        (QUIC híbrido)
Subscriber -> Broker:     ACK|seq                       (QUIC híbrido)
Broker     -> Publisher:  ACK|seq                       (QUIC híbrido)
```

El delimitador `|` separa los campos dentro de un mensaje. En TCP, los mensajes terminan con `\n` (delimitador de stream). En UDP y QUIC, cada datagrama es una unidad completa.

---

## 2. Sockets y la API de Berkeley

Un **socket** es un endpoint de comunicación bidireccional identificado por una tupla `(protocolo, IP, puerto)`. La API de Berkeley (POSIX) es el estándar de facto en C para programación de red.

### Funciones clave usadas en el laboratorio

| Función | Descripción |
|---|---|
| `socket(dominio, tipo, proto)` | Crea un socket. `AF_INET` = IPv4. `SOCK_STREAM` = TCP. `SOCK_DGRAM` = UDP. |
| `bind(fd, addr, len)` | Asocia el socket a una dirección IP y puerto locales. Obligatorio en servidores y receptores UDP. |
| `listen(fd, backlog)` | Pone el socket TCP en modo pasivo. `backlog` = tamaño de la cola de conexiones pendientes. |
| `accept(fd, addr, len)` | Bloquea hasta que llega una conexión entrante y retorna un *nuevo* fd para esa conexión. El fd original sigue escuchando. |
| `connect(fd, addr, len)` | Inicia el three-way handshake TCP hacia un servidor. En UDP, "fija" la dirección destino para llamadas `send`/`recv` posteriores (pero no hay handshake real). |
| `send(fd, buf, len, flags)` | Envía datos por un socket TCP con conexión ya establecida. |
| `recv(fd, buf, len, flags)` | Recibe datos de un socket TCP. Retorna 0 si el extremo remoto cerró la conexión. |
| `sendto(fd, buf, len, flags, addr, alen)` | Envía un datagrama UDP a una dirección específica. No requiere conexión previa. |
| `recvfrom(fd, buf, len, flags, addr, alen)` | Recibe un datagrama UDP y llena la dirección del remitente en `addr`. |
| `select(nfds, rd, wr, ex, tv)` | Monitorea múltiples fds simultáneamente. Bloquea hasta que alguno esté listo o expire el timeout `tv`. |
| `setsockopt(fd, level, opt, val, len)` | Configura opciones del socket (ej. `SO_REUSEADDR`, `SO_RCVBUF`). |
| `close(fd)` | Cierra el socket y libera recursos. En TCP envía un segmento `FIN`. |
| `inet_pton(af, src, dst)` | Convierte una IP en formato texto (`"127.0.0.1"`) a formato binario de red. Opuesto: `inet_ntoa`. |
| `htons(port)` | Convierte un puerto de *host byte order* a *network byte order* (big-endian). |

### Dato no común — `SO_REUSEADDR`

Sin `SO_REUSEADDR`, si el servidor se cierra y se intenta reiniciar inmediatamente, `bind()` falla con `EADDRINUSE`. Esto ocurre porque el SO mantiene el puerto en estado `TIME_WAIT` durante ~2 minutos (2×MSL) para asegurarse de que no llegan segmentos retrasados de la conexión anterior. `SO_REUSEADDR` omite esa espera en desarrollo/testing.

---

## 3. TCP — Implementación orientada a conexión

### Funcionamiento del protocolo

TCP (Transmission Control Protocol) proporciona un flujo de bytes **fiable, ordenado y sin duplicados** entre dos extremos. Sus mecanismos internos son:

- **Three-way handshake**: `SYN → SYN-ACK → ACK`. Sin este intercambio no existe conexión.
- **Números de secuencia y ACK**: cada byte del stream tiene un número de secuencia. El receptor confirma con el número del próximo byte que espera.
- **Retransmisión automática**: si el emisor no recibe ACK antes del timeout (RTO), retransmite el segmento.
- **Control de flujo** (ventana deslizante): el receptor anuncia cuántos bytes puede aceptar (`rwnd`). El emisor no puede exceder ese límite.
- **Control de congestión** (slow start, AIMD): TCP ajusta la tasa de envío según la congestión de la red.
- **Cierre con FIN**: el cierre limpio requiere 4 mensajes (`FIN → ACK → FIN → ACK`), lo que garantiza que ambos lados terminen de enviar antes de cerrar.

### Flujo de llamadas en el laboratorio

```
Broker (servidor):          Publisher / Subscriber (cliente):
socket()                    socket()
bind()                      connect()  ← three-way handshake
listen()
accept()  ← retorna nuevo fd
send() / recv()             send() / recv()
close()                     close()
```

### Multiplexación con `select()` en el broker

El broker TCP debe manejar **múltiples clientes simultáneos** (publishers + subscribers) sin usar hilos. La solución es `select()`:

```c
fd_set readfds;
FD_ZERO(&readfds);
FD_SET(server_fd, &readfds);          // socket de escucha
for (int i = 0; i < num_clients; i++)
    FD_SET(clients[i], &readfds);     // sockets de clientes conectados

select(maxfd + 1, &readfds, NULL, NULL, NULL);  // bloquea hasta actividad

if (FD_ISSET(server_fd, &readfds))    // nueva conexión entrante
    accept(...)
for (int i = 0; i < num_clients; i++)
    if (FD_ISSET(clients[i], &readfds))  // datos de cliente existente
        recv(...)
```

`select()` es **O(n)** en el número de fds. Para cientos de clientes es ineficiente; en sistemas de producción se usa `epoll` (Linux) o `kqueue` (macOS/BSD), que son O(1).

### Dato no común — TCP es un stream, no un protocolo de mensajes

TCP no preserva los límites de los mensajes de aplicación. Si el publisher llama `send("PUBLISH|A\n")` y `send("PUBLISH|B\n")`, el receptor puede recibir ambos en un solo `recv` (`"PUBLISH|A\nPUBLISH|B\n"`) o el primero dividido en dos llamadas. Por eso el broker TCP implementa un **buffer parcial por cliente** y procesa mensajes completos delimitados por `\n`:

```c
while ((nl = strchr(start, '\n')) != NULL) {
    process_message(clients[i], start);
    start = nl + 1;
}
// los bytes restantes se guardan en client_buf para el próximo recv
```

Ignorar esto lleva a bugs silenciosos donde se procesan mensajes truncados.

### Dato no común — `recv()` retorna 0

Cuando el extremo remoto cierra su lado de la conexión, `recv()` retorna **0** (no un error). El código debe distinguir entre `n < 0` (error real) y `n == 0` (desconexión limpia del cliente). En el broker TCP, `n <= 0` elimina al cliente del arreglo y llama `remove_subscriber()`.

### Overhead de cabeceras TCP

La cabecera TCP tiene un **mínimo de 20 bytes** (sin opciones). En la práctica se observaron ~**32 bytes promedio** debido a opciones como *timestamps*. Sumada a la cabecera IP (20 bytes), cada paquete TCP tiene al menos **52 bytes de overhead**. Además:

- El three-way handshake agrega 3 paquetes iniciales por conexión antes de enviar datos.
- Cada segmento de datos genera un paquete de ACK puro (56–68 bytes sin payload).
- En la captura, de los 150 paquetes TCP, solo **63 (42%) contenían datos de aplicación**. El **58% restante fue tráfico de control** (ACKs puros, SYN, FIN).

### Control de flujo observable en Wireshark

En la captura TCP se observó el campo **Window Size** con valores de `Win=488128 bytes` en cada paquete. Este valor indica cuánto espacio tiene el receptor en su buffer para aceptar datos. En el laboratorio, el receptor nunca se saturó (el Window Size se mantuvo alto), por lo que TCP nunca necesitó reducir la tasa de envío. En un escenario con más tráfico, TCP ajustaría automáticamente la ventana para evitar saturar al receptor — algo que UDP no puede hacer.

### Flag PSH (Push)

En Wireshark se observan segmentos TCP con los flags `PSH, ACK`. El flag **PSH** le indica al SO receptor que entregue inmediatamente los datos a la aplicación en lugar de esperar a que el buffer se llene. Esto es importante en aplicaciones interactivas como el sistema pub-sub, donde cada mensaje debe procesarse tan pronto como llega.

### Detección de desconexión en TCP

TCP ofrece **detección automática de desconexión**:
- Si el extremo remoto cierra con `close()`, envía un paquete `FIN`. El receptor lo detecta porque `recv()` retorna **0**.
- Si el proceso remoto muere o la red se cae, el SO envía un `RST`. El receptor lo detecta porque `recv()` retorna **-1** con `errno = ECONNRESET`.

En la ejecución del laboratorio, cuando los publishers cerraron su conexión con `close()`, el broker detectó la desconexión inmediatamente (`recv()` retornó 0) y removió los file descriptors correspondientes.

### Resultado en el laboratorio

TCP entregó el **100% de los mensajes** (12 eventos × 2 publishers = 24 eventos, todos recibidos). El costo fue mayor overhead: segmentos ACK de ida y vuelta por cada dato, más el establecimiento y cierre de conexión.

---

## 4. UDP — Implementación sin conexión

### Funcionamiento del protocolo

UDP (User Datagram Protocol) es un protocolo **sin conexión, no fiable, sin orden garantizado**. Sus características:

- **Sin handshake**: los datagramas se envían directamente. No hay estado en el receptor antes de recibir el primer datagrama.
- **Sin ACKs**: el emisor no sabe si el receptor recibió el paquete.
- **Sin reordenamiento**: si los datagramas llegan en distinto orden, UDP no los reordena.
- **Sin control de flujo ni congestión**: el emisor puede enviar tan rápido como quiera, independientemente de la capacidad del receptor.
- **Datagramas atómicos**: cada `sendto()` produce exactamente un datagrama; cada `recvfrom()` consume exactamente un datagrama. Los límites de mensaje sí se preservan (a diferencia de TCP).

### Flujo de llamadas en el laboratorio

```
Broker:                     Publisher:
socket(SOCK_DGRAM)          socket(SOCK_DGRAM)
bind()                      sendto(broker_addr, ...)  ← sin connect()
recvfrom()  ← loop          close()

Subscriber:
socket(SOCK_DGRAM)
sendto(broker_addr, "SUBSCRIBE|tema")
recvfrom()  ← loop
```

El broker UDP **no necesita `listen()` ni `accept()`**. Usa un único socket y distingue los clientes por la dirección de origen de cada datagrama (`sender_addr` que llena `recvfrom()`).

### Por qué se pierden paquetes en el laboratorio

La pérdida se produce en el **receptor**, no en la red (loopback no descarta paquetes por congestión de red). El mecanismo es:

1. El publisher envía 105 eventos con intervalos de **5 ms** → ~20.000 datagramas/segundo.
2. El subscriber tiene un buffer de recepción de **8 KB** (`SO_RCVBUF = 8192`).
3. El subscriber añade un **delay de 20 ms** por mensaje para simular procesamiento.
4. Resultado: el publisher llena el buffer del SO antes de que el subscriber lo vacíe → el SO descarta silenciosamente los datagramas que no caben.

Con 2 publishers (210 eventos totales), el subscriber 1 recibió **142/210 (68%)** y el subscriber 2 recibió **70/105 (67%)** — pérdida de ~32%.

### Dato no común — El SO descarta paquetes sin avisar

Cuando el buffer de recepción del socket se llena, el sistema operativo **descarta los datagramas entrantes sin notificar a nadie**. El emisor no recibe ningún error. El receptor simplemente nunca ve esos datos. Esto es un comportamiento *by design* en UDP.

### Dato no común — Identificación de suscriptores por IP:puerto

Como no hay conexión, el broker UDP identifica a cada suscriptor por su par `(IP, puerto)` almacenado en la estructura `sockaddr_in`. Esto implica que si el suscriptor se reinicia, el SO le asignará un puerto efímero diferente y el broker lo tratará como un suscriptor nuevo (la suscripción anterior queda "fantasma").

### Dato no común — El subscriber UDP tampoco hace `bind()` explícito

El subscriber no llama `bind()`. Cuando hace `sendto()` por primera vez, el SO asigna automáticamente un puerto efímero. Ese puerto queda fijo para el socket y es el que el broker registra para reenviar mensajes de vuelta.

### Dato no común — `SO_RCVBUF` tiene un límite del sistema

El SO puede ignorar o reducir el valor especificado en `SO_RCVBUF` si supera el límite máximo del sistema (configurable en Linux con `net.core.rmem_max`). No hay garantía de que el buffer tenga exactamente el tamaño pedido; el SO lo redondea y puede acotarlo.

### Overhead de cabeceras UDP

La cabecera UDP tiene solo **8 bytes** fijos: puerto origen (2), puerto destino (2), longitud (2) y checksum (2). Sumada a la cabecera IP (20 bytes), el overhead total es de **28 bytes por paquete** — 24 bytes menos que TCP por cada paquete enviado.

Crucialmente, UDP no genera paquetes de control adicionales: no hay handshake, no hay ACKs, no hay FIN. El **100% de los 528 paquetes** en la captura UDP contienen datos de aplicación (vs. 42% en TCP). Sin embargo, esta eficiencia tiene un costo directo: la ausencia de ACKs significa que el emisor no detecta pérdidas.

### Detección de desconexión en UDP

UDP **no ofrece ningún mecanismo de detección de desconexión**. Si el broker se cae:
- Los publishers siguen enviando datagramas que el kernel descarta silenciosamente (nadie los recibe).
- Los suscriptores quedan esperando indefinidamente en `recvfrom()` sin ninguna notificación.

Para detectar la caída en UDP sería necesario implementar un mecanismo de **heartbeat** a nivel de aplicación: enviar paquetes periódicos tipo "ping" y asumir que el otro extremo cayó si no responde en un tiempo. Esto agrega complejidad equivalente a reimplementar parte de lo que TCP ya ofrece.

### Patrón de pérdida observado

La pérdida en UDP no fue uniforme. En el suscriptor 1, los **primeros 59 mensajes de cada tema** llegaron de forma consecutiva (`[1/105]` a `[59/105]`). A partir de ahí se observaron saltos: `[59/105] → [61/105] → [66/105] → [70/105]`. Esto confirma que la saturación del buffer comienza después de acumular un número crítico de datagramas en cola, no al inicio de la transmisión.

### Resultado en el laboratorio

UDP generó **528 paquetes** (~50.500 bytes) en la captura Wireshark. Desglose: 3 paquetes de suscripción (SUBSCRIBE), 210 de publicación (PUBLISH, 105 por publisher), y 315 de reenvío del broker a suscriptores. De esos 315 datagramas reenviados, solo **212 fueron recibidos** por las aplicaciones suscriptoras; los 103 restantes fueron descartados por el SO al saturarse el buffer de recepción.

---

## 5. QUIC Híbrido — Confiabilidad sobre UDP

### Qué es QUIC real

QUIC (Quick UDP Internet Connections) es un protocolo de transporte desarrollado por Google, estandarizado en RFC 9000 (2021), y es la base de **HTTP/3**. Sus características principales respecto a TCP:

- Corre sobre UDP (evita el ossification del middlebox que afecta a TCP).
- **Establecimiento de conexión más rápido**: 0-RTT o 1-RTT en lugar del handshake TCP + TLS (que son 2-3 RTT).
- **Multiplexado de streams sin head-of-line blocking**: en HTTP/2 sobre TCP, la pérdida de un paquete bloquea todos los streams del mismo socket. QUIC tiene streams independientes, por lo que un stream perdido no bloquea a los demás.
- **Migración de conexión**: la conexión se identifica por un Connection ID, no por la tupla IP:puerto. Si cambia la IP (ej. de WiFi a 4G en un móvil), la conexión continúa.
- **Cifrado obligatorio**: QUIC integra TLS 1.3. No existe QUIC sin cifrado.
- **Control de congestión moderno**: por defecto usa BBR o CUBIC.

### Qué implementa el QUIC híbrido del laboratorio

La implementación del laboratorio **no es QUIC real**. Es una aproximación que toma UDP como transporte e implementa a nivel de aplicación los mecanismos básicos de fiabilidad de QUIC:

| Mecanismo | Implementación en el laboratorio |
|---|---|
| **ACKs** | Cada mensaje `MSG\|seq\|...` enviado por el broker espera un `ACK\|seq` del subscriber. |
| **Retransmisión** | Si no llega ACK en 500 ms (`ACK_TIMEOUT_MS`), se reenvía el mismo datagrama. Hasta 3 reintentos (`MAX_RETRIES`). |
| **Números de secuencia** | Cada mensaje lleva un `seq` incremental por suscriptor. El subscriber detecta gaps y duplicados. |
| **ACK del broker al publisher** | El broker también confirma recepción al publisher con `ACK\|seq`. |

### Flujo detallado del protocolo QUIC híbrido

```
Publisher                  Broker                    Subscriber
    |                         |                           |
    |--PUBLISH|1|tema|msg-->  |                           |
    |  <--ACK|1------------   |                           |
    |                         |---MSG|1|[tema] msg------> |
    |                         |  <--ACK|1--------------   |
    |--PUBLISH|2|tema|msg-->  |                           |
    ...
```

El broker envía el mensaje al subscriber y **espera el ACK antes de procesar el siguiente mensaje entrante**. Esto hace el sistema secuencial (stop-and-wait), no pipeline. Es ineficiente para alta carga pero garantiza entrega.

### Implementación con `select()` y timeout

La espera del ACK usa `select()` con un `struct timeval`:

```c
struct timeval tv;
tv.tv_sec  = ACK_TIMEOUT_MS / 1000;   // 0 segundos
tv.tv_usec = (ACK_TIMEOUT_MS % 1000) * 1000;  // 500.000 microsegundos

int ready = select(sockfd + 1, &readfds, NULL, NULL, &tv);
if (ready == 0)  // timeout: no llegó ACK, reintentar
if (ready > 0)   // llegó algo: verificar que es ACK|seq correcto
```

### Dato no común — Stop-and-Wait vs. Pipeline

El QUIC híbrido implementado es un protocolo **stop-and-wait**: envía un mensaje, espera ACK, envía el siguiente. La eficiencia máxima es `1 / (1 + 2a)` donde `a = RTT / (2 × tiempo_de_transmisión)`. Para RTTs bajos (loopback ~0.1ms) esto es casi 100%, pero para RTTs altos (redes WAN) el throughput cae drásticamente. QUIC real usa ventana deslizante (como TCP) para enviar múltiples mensajes en tránsito simultáneamente.

### Dato no común — El QUIC del laboratorio no tiene cifrado

QUIC real requiere TLS 1.3 obligatoriamente: todos los datos (incluyendo encabezados de transporte) van cifrados. El QUIC híbrido del laboratorio envía todo en texto plano, igual que TCP y UDP. Es "QUIC-like" en mecánicas de confiabilidad, no en seguridad.

### Dato no común — Problema del broker bloqueado esperando ACK

El broker QUIC usa un único socket UDP. Mientras espera el ACK de un suscriptor en `reliable_send()`, puede llegar un mensaje `PUBLISH` o `SUBSCRIBE` de otro cliente. Este datagrama **se encola en el buffer del SO** y se procesa cuando el broker sale del loop de retransmisión. En cargas altas, esto introduce latencia. QUIC real resuelve esto con multiplexado asincrónico.

### Dato no común — ACKs duplicados en retransmisión

Si el suscriptor recibe el mismo `MSG|3|...` dos veces (porque el primer ACK se perdió en la red y el broker retransmitió), el suscriptor detecta el duplicado comparando `seq < expected_seq` y responde con otro `ACK|3` pero no procesa el mensaje de nuevo. Esto es correcto: los ACKs son idempotentes en este protocolo.

### Resultado en el laboratorio

QUIC híbrido logró **0% de pérdida** con solo **74 paquetes** en la captura Wireshark (vs 528 de UDP). El menor número de paquetes se debe a que el publisher QUIC envía solo 12 eventos (no 105 como UDP) con pausas de 2 segundos entre envíos, lo que elimina las ráfagas que causan pérdida de buffer. También usó **5.046 bytes** (vs 12.342 de TCP), gracias a mensajes más cortos y sin el overhead del handshake TCP.

---

## 6. Comparación de los tres protocolos

### Tabla resumen

| Característica | TCP | UDP | QUIC Híbrido |
|---|---|---|---|
| **Tipo de socket** | `SOCK_STREAM` | `SOCK_DGRAM` | `SOCK_DGRAM` |
| **Conexión** | Sí (three-way handshake) | No | No (a nivel de SO) |
| **Fiabilidad** | Sí (automática, SO) | No | Sí (manual, aplicación) |
| **Orden garantizado** | Sí | No | Parcial (seq numbers) |
| **Control de flujo** | Sí (ventana) | No | No (stop-and-wait) |
| **Límites de mensaje** | No preservados (stream) | Preservados (datagrama) | Preservados (datagrama) |
| **Overhead por mensaje** | Bajo (stream continuo) | Muy bajo | Medio (ACK ida y vuelta) |
| **Pérdida en el lab** | 0% | ~32% | 0% |
| **Paquetes en Wireshark** | 150 | 528 | 74 |
| **Puerto del laboratorio** | 5555 | 5556 | 5557 |
| **`select()` en broker** | Sí (multiplexar clientes) | No (un socket único) | Sí (timeout ACK) |

### Tabla extendida de resultados experimentales

| Métrica | TCP | UDP | QUIC Híbrido |
|---|---|---|---|
| **Paquetes totales** | 150 | 528 | 74 |
| **Bytes totales** | 12.342 | ~50.500 | 5.046 |
| **Duración captura** | 50,6 s | ~40 s | 39,2 s |
| **Paquetes útiles (datos)** | 63 (42%) | 528 (100%) | 38 (51,4%) |
| **Paquetes de control** | 87 (58%): ACKs, SYN, FIN | 0 (0%) | 36 (48,6%): ACKs de app |
| **Overhead cabecera por paquete** | ~52 bytes (TCP 32 + IP 20) | 28 bytes (UDP 8 + IP 20) | 28 bytes + ~5 bytes ACK payload |
| **Establecimiento de conexión** | Three-way handshake (3 pkts) | Ninguno | Ninguno |
| **Detección de desconexión** | Automática (`recv()` → 0 o `ECONNRESET`) | No detecta (`recvfrom()` bloquea indefinidamente) | Parcial (3 ACKs fallidos = 1,5 s) |
| **Pérdida de mensajes** | 0% | ~32-33% | 0% |

### Cuándo usar cada uno en la vida real

- **TCP**: cuando la fiabilidad y el orden son críticos y la latencia no es el factor dominante. Ej.: transferencia de archivos, mensajería, APIs REST.
- **UDP**: cuando la velocidad supera a la fiabilidad y los datos obsoletos no se deben retransmitir. Ej.: streaming de video/audio en tiempo real, videojuegos online, DNS.
- **QUIC**: cuando se necesita fiabilidad + baja latencia de establecimiento + múltiples streams independientes. Ej.: HTTP/3, aplicaciones móviles con cambio frecuente de red.

---

## 7. Detalle de los mecanismos de pérdida de paquetes

### Pérdida en red real (no presente en loopback)

En una red real, los paquetes se pierden por:
- Congestión en routers (cola llena → drop)
- Errores de enlace (checksum inválido)
- TTL expirado
- Rutas incorrectas / loops

En el laboratorio (loopback `lo0`), la red es prácticamente perfecta. La pérdida es **100% artificial**, producida por el desbordamiento del buffer del socket.

### Cómo se simuló la pérdida en UDP

```
Publisher: 105 eventos × 5ms = 525ms de envío total
Subscriber: delay de 20ms por mensaje
Buffer: SO_RCVBUF = 8192 bytes (~8 mensajes de ~1KB)

Tasa de llegada:  1 mensaje / 5ms  = 200 msg/s
Tasa de consumo:  1 mensaje / 20ms =  50 msg/s
→ El buffer se satura en 8 × (20ms - 5ms) / 5ms ≈ 24ms después de iniciado
→ A partir de ese punto, ~75% de los mensajes se descartan
```

### Por qué QUIC no pierde paquetes en el mismo escenario

El publisher QUIC envía con `sleep(2)` entre mensajes (2 segundos), no 5ms. El broker no puede enviar el siguiente hasta recibir el ACK del anterior. Esto hace que la tasa de llegada al subscriber sea mucho menor que su tasa de procesamiento → el buffer nunca se llena.

---

## 8. Wireshark y análisis de capturas

### Cómo se tomaron las capturas

```bash
# Interfaz loopback, filtro de protocolo/puerto
# TCP
tcp port 5555
# UDP
udp port 5556
# QUIC híbrido
udp port 5557
```

### Qué observar en cada captura

**TCP (`tcp_pubsub.pcap`)**:
- El three-way handshake al inicio: `SYN`, `SYN-ACK`, `ACK`.
- El cierre con `FIN-ACK` al final.
- Los segmentos de datos con número de secuencia creciente.
- ACKs acumulativos del receptor.
- `PSH` flag en segmentos que el emisor quiere que lleguen rápido a la aplicación.

**UDP (`udp_pubsub.pcap`)**:
- Datagramas independientes, sin handshake.
- No hay ACKs visibles (no hay en UDP).
- Se pueden observar los gaps en los números de secuencia `[N/105]` dentro del payload para verificar la pérdida.
- Los datagramas de `SUBSCRIBE|tema` del subscriber al inicio.

**QUIC híbrido (`quic_pubsub.pcap`)**:
- Datagramas UDP alternando `PUBLISH|seq|...` con `ACK|seq`.
- Patrón claro de stop-and-wait: un envío, una respuesta.
- Los `MSG|seq|...` del broker al subscriber y los `ACK|seq` de vuelta.
- Posibles retransmisiones si algún datagrama llega tarde.

### Dato no común — Wireshark puede confundir el QUIC híbrido con QUIC real

Wireshark tiene un disector para el protocolo QUIC real (RFC 9000) en el puerto 443 (por defecto) y otros puertos conocidos. Como el QUIC híbrido usa el puerto 5557 con datagramas UDP de texto plano, Wireshark lo mostrará como `UDP` puro y no intentará decodificarlo como QUIC real. El payload se verá como datos de aplicación raw.

---

## 9. Detalles no comunes adicionales

### TCP no es seguro por defecto

TCP garantiza fiabilidad y orden, pero **no cifra los datos**. Todo el contenido (incluyendo los mensajes del laboratorio) viaja en texto plano y puede ser interceptado con Wireshark o tcpdump por cualquiera en la misma red. Para cifrado se necesita TLS encima de TCP (HTTPS, MQTTS, etc.).

### UDP tampoco cifra

Igual que TCP, UDP envía los datagramas en texto plano. DTLS (Datagram TLS) es el equivalente de TLS para UDP, pero no está implementado en este laboratorio.

### `htons()` y endianness

La red usa **big-endian** (byte más significativo primero). Los procesadores x86/x64 modernos son **little-endian**. `htons()` (*host to network short*) convierte el puerto del orden del host al de la red. Su inverso es `ntohs()`. No llamar `htons()` produce bugs donde el servidor escucha en el puerto equivocado (ej. `5555` en little-endian es `0x15B3`; en big-endian sería el puerto `0xB315 = 45845`).

### El publisher UDP no hace `bind()`

El publisher UDP nunca llama `bind()`. El primer `sendto()` hace que el SO asigne automáticamente un puerto efímero (rango 49152–65535 en la mayoría de sistemas). Este puerto es el que el broker registra para enviar mensajes de vuelta. Si el publisher solo publica y nunca necesita recibir respuestas (como en UDP puro), esto funciona perfectamente.

### `select()` puede tener comportamiento no estándar en Linux con timeout

En algunos sistemas (especialmente Linux), `select()` **modifica el `struct timeval`** del timeout para reflejar el tiempo restante después de retornar. Si se llama `select()` en un loop y se reutiliza el mismo `struct timeval`, el timeout puede ser 0 en la segunda iteración. La solución es reinicializar el `timeval` antes de cada llamada a `select()`, como se hace correctamente en la implementación QUIC del laboratorio.

### Fragmentación de datagramas UDP

Si un datagrama UDP supera el MTU (Maximum Transmission Unit) de la red —típicamente **1500 bytes** en Ethernet— la capa IP lo fragmenta. Si algún fragmento se pierde, el datagrama completo se descarta. Los mensajes del laboratorio son menores a 1024 bytes (`BUFFER_SIZE`), por lo que no hay fragmentación. Sin embargo, en aplicaciones reales con payloads grandes, la fragmentación UDP puede aumentar significativamente la probabilidad de pérdida.

### El broker TCP no escala sin límite

El broker TCP mantiene un arreglo estático de `MAX_CLIENTS = 100` file descriptors y usa `select()`, que tiene un límite de `FD_SETSIZE` (generalmente 1024) fds monitoreables simultáneamente. Para un broker de producción con miles de clientes se usarían:
- `epoll` (Linux): escala a millones de conexiones.
- Arquitectura multi-hilo con pool de hilos.
- Framework asincrónico (libuv, libevent, Boost.Asio).

### `remove_subscriber()` en TCP usa swap con el último elemento

Cuando un cliente TCP se desconecta, el broker lo elimina del arreglo `clients[]` haciendo un **swap con el último elemento** y decrementando el contador. Esto es O(1) pero no preserva el orden de los clientes. Para el patrón de uso (el orden no importa), es la estrategia correcta.

---

## 10. Escalabilidad: qué pasa con 100 partidos o miles de suscriptores

### Impacto de 100 publishers simultáneos en el broker

**Bajo TCP**: 100 partidos con varios publishers y suscriptores cada uno generarían cientos de conexiones persistentes simultáneas. Cada conexión consume:
- Un file descriptor del sistema operativo.
- Un buffer de recepción de 1024 bytes en el broker (`client_buf[MAX_CLIENTS][BUFFER_SIZE]`).
- Estado en el kernel: ventana deslizante, timers de retransmisión.

El broker implementado usa `select()`, que tiene un **límite duro de `FD_SETSIZE` (~1024)** fds monitoreables. Además, en cada iteración del bucle principal, `select()` debe revisar todos los fds activos — **complejidad O(n)** — lo que se vuelve ineficiente con muchas conexiones. En producción se necesitaría migrar a `epoll` (Linux) o `kqueue` (macOS), que son O(1).

**Bajo UDP**: todos los clientes comparten un **único socket** en el broker. No hay estados de conexión ni límite de file descriptors por cliente. El broker simplemente recibe datagramas con `recvfrom()` y los reenvía con `sendto()` a las direcciones registradas en su tabla de suscriptores. El cuello de botella sería el ancho de banda y la capacidad de procesamiento de la CPU, no los límites del sistema de sockets. Esto lo hace considerablemente **más escalable**.

### Impacto de aumentar el número de suscriptores

Con TCP, cada nuevo suscriptor agrega un fd al conjunto monitoreado por `select()`. Al publicar un mensaje, el broker itera todos los suscriptores del tema y ejecuta `send()` secuencialmente para cada uno. Si algún buffer de envío está lleno, `send()` podría bloquearse, introduciendo latencia para los suscriptores restantes. Con 2 suscriptores el efecto es imperceptible, pero con 1.000 la latencia acumulada sería significativa.

UDP escala mejor aquí: el broker usa un único socket y ejecuta `sendto()` para cada dirección registrada. No hay file descriptors adicionales ni estado de conexión por cliente. Además, UDP soporta **multicast** (ver sección siguiente).

### Uso de CPU y memoria: TCP vs UDP en el broker

| Recurso | Broker TCP | Broker UDP | Broker QUIC |
|---|---|---|---|
| **Sockets abiertos** | 1 (escucha) + N (clientes) | 1 (único) | 1 (único) |
| **Memoria por cliente** | fd + buffer parcial 1KB + estado kernel | Solo entrada en tabla de temas | Entrada en tabla + seq number |
| **CPU por iteración** | O(n) — `select()` revisa todos los fds | O(1) — un `recvfrom()` por datagrama | O(1) + espera activa ACK con `select()` |
| **Estado en kernel** | Ventana, timers, retransmisión por conexión | Solo el socket y su buffer | Solo el socket y su buffer |

---

## 11. UDP Multicast

### Concepto

**Multicast** es un mecanismo de red que permite enviar un **único datagrama** a un grupo de receptores simultáneamente, sin que el emisor necesite enviar copias individuales. Se usa un rango especial de direcciones IP: **224.0.0.0 a 239.255.255.255** (clase D).

```
Unicast:   Broker → Sub1, Broker → Sub2, Broker → Sub3   (3 envíos)
Multicast: Broker → Grupo (224.x.x.x)                    (1 envío, 3 reciben)
```

### Relevancia para el laboratorio

En la implementación actual (tanto TCP como UDP y QUIC), el broker envía los mensajes de forma **secuencial en un bucle** — un `send()`/`sendto()` por cada suscriptor. Esto tiene dos consecuencias:
1. El primer suscriptor recibe el mensaje antes que el último (diferencia de ~0,008 ms observada entre los envíos a 2 suscriptores en TCP).
2. Con muchos suscriptores, el tiempo total para distribuir un mensaje crece linealmente.

Con UDP multicast, el broker enviaría un **único datagrama** a la dirección de grupo, y la infraestructura de red lo replicaría a todos los suscriptores simultáneamente. Esto:
- Elimina el bucle secuencial de envío.
- Logra entrega prácticamente simultánea.
- Reduce el ancho de banda utilizado por el broker.

Sin embargo, multicast **no fue implementado** en el laboratorio y requiere soporte de la infraestructura de red (routers configurados con IGMP).

### Multicast no garantiza fiabilidad

Al igual que UDP unicast, multicast **no es fiable**: los datagramas pueden perderse. Para eventos críticos (goles), sería necesario combinar multicast con ACKs selectivos a nivel de aplicación — exactamente el enfoque del QUIC híbrido pero con entrega multicast.

---

## 12. Preguntas de análisis del laboratorio — Marco teórico

Esta sección proporciona la base teórica para responder las 10 preguntas del enunciado.

### P1: ¿Qué pasa con 100 partidos simultáneos?

→ Ver sección 10. TCP: límite de `FD_SETSIZE`, `select()` O(n), handshake por conexión. UDP: un socket, sin estado por cliente, cuello de botella en CPU/ancho de banda.

### P2: Si un gol se pierde en UDP, ¿qué implicaciones tiene?

En la captura UDP se confirmó experimentalmente la pérdida de mensajes críticos. El suscriptor 1 perdió goles como `[68/105] Gol de penal - Marcador 2-1` (salto de [66/105] a [70/105]). El suscriptor nunca se enteró del gol — el marcador en su pantalla saltaría directamente de 1-1 a un estado posterior sin explicación.

TCP maneja esto automáticamente: detecta la pérdida por falta de ACK y retransmite el segmento. En la captura TCP no se observaron retransmisiones (`TCP Retransmission`) porque todos los segmentos llegaron al primer intento, pero el mecanismo está siempre activo y garantiza la entrega bajo cualquier condición de carga.

El QUIC híbrido también resuelve esto: el broker espera un ACK del suscriptor por cada mensaje y retransmite hasta 3 veces si no lo recibe.

### P3: ¿TCP o UDP para seguimiento en vivo de partidos?

Depende de la criticidad de la información:
- **Eventos críticos** (goles, tarjetas, resultado): TCP o QUIC — no pueden perderse.
- **Eventos de alta frecuencia y baja criticidad** (posesión del balón, posición de jugadores, estadísticas en tiempo real): UDP — aceptable perder algunas actualizaciones a cambio de menor latencia y overhead.

La **solución óptima en producción es híbrida**: TCP (o QUIC) para la ingesta publisher→broker donde los clientes son pocos, y UDP/QUIC para la distribución masiva broker→suscriptores. Este es exactamente el modelo de HTTP/3.

### P4: Overhead TCP vs UDP en Wireshark

| Aspecto | TCP | UDP |
|---|---|---|
| Cabecera de transporte | ~32 bytes (20 fijos + opciones) | 8 bytes fijos |
| Cabecera IP | 20 bytes | 20 bytes |
| **Total overhead por paquete** | **~52 bytes** | **28 bytes** |
| Paquetes de control (sin datos) | 87/150 = 58% (ACKs, SYN, FIN) | 0/528 = 0% |
| Bytes por paquete ACK puro | 56–68 bytes | N/A |

TCP introduce **24 bytes más de overhead por paquete** que UDP. Además, el 58% de sus paquetes son control puro. Sin embargo, este overhead es el **precio de la fiabilidad**.

En el QUIC híbrido, los ACKs de aplicación son datagramas UDP de solo ~**5 bytes de payload** (`"ACK|N"`), mucho más ligeros que los ACK puros de TCP (56-68 bytes). Esto permite obtener confiabilidad con un overhead significativamente menor: 74 paquetes y 5.046 bytes (vs 150 paquetes y 12.342 bytes de TCP).

### P5: Mensajes desordenados en UDP (recibir 2-1 antes que 1-1)

Si el suscriptor recibe el marcador 2-1 antes que el 1-1, la experiencia del usuario sería confusa: vería al equipo ganar 2-1 y luego recibiría que el marcador es 1-1, contradiciendo la información anterior.

En la captura UDP del laboratorio no se observó desorden real (los mensajes que sí llegaron mantuvieron el orden creciente de secuencia), pero sí se observó pérdida. En una red con múltiples saltos (no loopback), los datagramas podrían tomar rutas distintas y llegar desordenados.

**Solución a nivel de aplicación**: agregar **números de secuencia** a cada mensaje, como se hizo en el formato `[N/105]` del publisher UDP y en el protocolo QUIC (`MSG|seq|...`). El suscriptor puede:
1. Si llega un `seq` mayor al esperado → almacenarlo en buffer y esperar los faltantes.
2. Si llega un `seq` menor o igual al último mostrado → descartarlo como duplicado.

TCP ofrece esto de forma **nativa y gratuita**: reordena automáticamente los segmentos antes de entregarlos a la aplicación.

### P6: Más suscriptores en un mismo partido

→ Ver sección 10. TCP: `send()` secuencial por suscriptor, posible bloqueo. UDP: `sendto()` secuencial sin estado, posibilidad de multicast.

### P7: ¿Qué pasa si el broker se cae?

| Protocolo | Comportamiento ante caída del broker |
|---|---|
| **TCP** | Los clientes detectan la caída inmediatamente: `recv()` retorna 0 (si se envió FIN) o -1 con `ECONNRESET` (si el proceso murió). Permite implementar lógica de reconexión automática. |
| **UDP** | La caída es **invisible**: publishers siguen enviando datagramas que el kernel descarta silenciosamente, y suscriptores quedan bloqueados en `recvfrom()` para siempre. Se necesita un mecanismo de **heartbeat** a nivel de aplicación. |
| **QUIC híbrido** | Detección **parcial**: el publisher detecta que no recibe ACKs tras 3 reintentos (1,5 s total). El suscriptor no tiene mecanismo automático de detección — igual que UDP puro por el lado receptor. |

### P8: Entrega simultánea a todos los suscriptores

Ninguna implementación del laboratorio logra entrega **exactamente simultánea**: el broker envía mensajes en un bucle secuencial (`send()`/`sendto()` por cada suscriptor). En TCP se observó una diferencia de ~0,008 ms entre envíos a 2 suscriptores — despreciable para noticias deportivas, pero relevante en contextos donde la sincronización estricta es crítica (ej. trading financiero).

**UDP multicast** facilita mejor la sincronización: un único datagrama enviado a una dirección de grupo es recibido por todos los suscriptores simultáneamente desde la infraestructura de red, sin bucle secuencial en el broker. Sin embargo, requiere soporte de red (IGMP) y no fue implementado.

Para TCP, la alternativa sería lanzar los `send()` en **threads paralelos**, reduciendo el desfase entre suscriptores a costa de agregar complejidad de programación concurrente.

### P9: CPU y memoria del broker — TCP vs UDP

→ Ver tabla en sección 10. TCP: estado por conexión en kernel + espacio de usuario (`fd`, buffer parcial de 1KB, `select()` O(n)). UDP: sin estado en kernel, solo tabla de suscriptores en espacio de usuario, procesamiento por datagrama. QUIC: perfil intermedio — un socket UDP pero con espera activa en `select()` con timeout por cada envío confiable.

### P10: Sistema real para millones de usuarios

La solución óptima sería una **combinación por capas**:

1. **Ingesta (Publisher → Broker)**: TCP o QUIC, porque los publishers son pocos (periodistas) y los eventos críticos no pueden perderse.
2. **Distribución masiva (Broker → Suscriptores)**: UDP/QUIC, porque la escalabilidad es prioritaria con millones de usuarios concurrentes. Se podría usar UDP multicast para la distribución base y ACKs selectivos de aplicación solo para eventos críticos (goles, resultado final).

Este es exactamente el modelo de **HTTP/3**, que usa QUIC sobre UDP para combinar confiabilidad a nivel de aplicación con la eficiencia de UDP. La implementación QUIC híbrida del laboratorio demostró que esto es viable: 0% de pérdida, 0 fuera de orden, con un overhead de solo +17,5% de paquetes respecto a UDP puro y 59% menos bytes que TCP.

---

## 13. Resumen consolidado de resultados experimentales

| Métrica | TCP | UDP | QUIC Híbrido |
|---|---|---|---|
| Mensajes enviados (por publisher) | 12 | 105 | 12 |
| Mensajes recibidos (Sub 1, 2 temas) | 24/24 (100%) | 142/210 (67,6%) | 24/24 (100%) |
| Mensajes recibidos (Sub 2, 1 tema) | 12/12 (100%) | 70/105 (66,7%) | 12/12 (100%) |
| Pérdida total | **0%** | **~33%** | **0%** |
| Total paquetes en Wireshark | 150 | 528 | 74 |
| Bytes totales capturados | 12.342 | ~50.500 | 5.046 |
| Duración de la captura | 50,6 s | ~40 s | 39,2 s |
| Paquetes útiles (datos de negocio) | 63 (42%) | 528 (100%) | 38 (51,4%) |
| Paquetes de control | 87 (58%) | 0 (0%) | 36 (48,6%) |
| Establecimiento de conexión | 3 paquetes (SYN, SYN-ACK, ACK) | Ninguno | Ninguno |
| Detección de desconexión | Automática | No detecta | Parcial (1,5 s) |
| Mecanismo de fiabilidad | SO (automático) | Ninguno | Aplicación (ACK+retry) |
