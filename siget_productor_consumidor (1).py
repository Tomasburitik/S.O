"""
SIGET - Sistema Inteligente de Gestión del Tráfico
Simulación Productor-Consumidor con Semáforos
=====================================================
Problema: Sensores de tráfico (productores) envían datos a un
          búfer compartido. Módulos de análisis (consumidores)
          procesan esos datos garantizando integridad y sin pérdida.

Mecanismos de concurrencia:
  - threading.Semaphore  → controla espacios vacíos/llenos del búfer
  - threading.Lock       → exclusión mutua al acceder al búfer
  - threading.Event      → señal de parada controlada

Autor: Simulación SIGET
"""

import threading
import time
import random
import queue
from datetime import datetime

# ─────────────────────────────────────────────────
# Configuración global
# ─────────────────────────────────────────────────
BUFFER_SIZE     = 5       # Capacidad máxima del búfer compartido
NUM_SENSORES    = 3       # Hilos productores (sensores)
NUM_ANALIZADORES = 2      # Hilos consumidores (módulos de análisis)
DURACION_SIM    = 15      # Segundos que dura la simulación

# ─────────────────────────────────────────────────
# Estructuras compartidas + semáforos
# ─────────────────────────────────────────────────
buffer_compartido = []                          # Búfer (lista compartida)
mutex         = threading.Lock()               # Exclusión mutua sobre el búfer
sem_vacios    = threading.Semaphore(BUFFER_SIZE)  # Espacios disponibles
sem_llenos    = threading.Semaphore(0)            # Datos disponibles para leer
evento_parar  = threading.Event()              # Señal de parada global

# Contadores para estadísticas
total_producidos = 0
total_consumidos = 0
stats_lock = threading.Lock()

# ─────────────────────────────────────────────────
# Utilidades de impresión con timestamp
# ─────────────────────────────────────────────────
print_lock = threading.Lock()

def log(mensaje: str, color: str = ""):
    """Imprime con timestamp de forma thread-safe."""
    colores = {
        "verde":    "\033[92m",
        "azul":     "\033[94m",
        "amarillo": "\033[93m",
        "rojo":     "\033[91m",
        "cyan":     "\033[96m",
        "reset":    "\033[0m",
    }
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    prefijo = colores.get(color, "")
    reset   = colores["reset"] if color else ""
    with print_lock:
        print(f"[{ts}] {prefijo}{mensaje}{reset}")

# ─────────────────────────────────────────────────
# Productor: Sensor de tráfico
# ─────────────────────────────────────────────────
def sensor_trafico(sensor_id: int):
    """
    Simula un sensor en una intersección.
    Genera paquetes de datos (velocidad, densidad, incidentes)
    y los deposita en el búfer compartido.
    """
    global total_producidos
    intersecciones = ["Norte-Centro", "Sur-Plaza", "Este-Avenida"]
    nombre = f"Sensor-{sensor_id}({intersecciones[sensor_id - 1]})"

    while not evento_parar.is_set():
        # Simular tiempo de captura del sensor
        intervalo = random.uniform(0.5, 2.0)
        time.sleep(intervalo)

        if evento_parar.is_set():
            break

        # Generar dato de tráfico
        dato = {
            "sensor_id":    sensor_id,
            "interseccion": intersecciones[sensor_id - 1],
            "velocidad_kmh": random.randint(0, 120),
            "densidad":     random.choice(["baja", "media", "alta", "congestion"]),
            "incidente":    random.random() < 0.1,   # 10 % de probabilidad
            "timestamp":    datetime.now().isoformat(timespec="milliseconds"),
        }

        # ── Sección crítica de producción ─────────────────────
        sem_vacios.acquire()          # Espera espacio libre en el búfer
        if evento_parar.is_set():
            sem_vacios.release()
            break

        with mutex:                   # Exclusión mutua para escribir
            buffer_compartido.append(dato)
            ocupacion = len(buffer_compartido)

        sem_llenos.release()          # Notifica que hay un nuevo dato
        # ─────────────────────────────────────────────────────

        with stats_lock:
            total_producidos += 1

        alerta = " ⚠️  INCIDENTE" if dato["incidente"] else ""
        log(
            f"📡 {nombre} → Publicó dato | vel={dato['velocidad_kmh']} km/h "
            f"| densidad={dato['densidad']} | búfer={ocupacion}/{BUFFER_SIZE}{alerta}",
            "verde"
        )

    log(f"🔴 {nombre} finalizó.", "amarillo")


# ─────────────────────────────────────────────────
# Consumidor: Módulo de análisis
# ─────────────────────────────────────────────────
def modulo_analisis(analizador_id: int):
    """
    Simula un módulo de análisis de tráfico.
    Extrae datos del búfer compartido, los procesa
    y genera decisiones de control de semáforos.
    """
    global total_consumidos
    nombre = f"Analizador-{analizador_id}"

    while not evento_parar.is_set():
        # ── Sección crítica de consumo ─────────────────────
        adquirido = sem_llenos.acquire(timeout=1.0)  # Espera dato disponible
        if not adquirido:
            continue   # Timeout → vuelve a comprobar evento_parar

        if evento_parar.is_set():
            sem_llenos.release()
            break

        with mutex:                   # Exclusión mutua para leer
            if not buffer_compartido:  # Salvaguarda extra
                sem_vacios.release()
                continue
            dato = buffer_compartido.pop(0)
            ocupacion = len(buffer_compartido)

        sem_vacios.release()          # Libera espacio en el búfer
        # ─────────────────────────────────────────────────────

        # Simular procesamiento (varía por densidad)
        tiempos = {"baja": 0.2, "media": 0.4, "alta": 0.7, "congestion": 1.0}
        tiempo_proceso = tiempos.get(dato["densidad"], 0.3)
        time.sleep(tiempo_proceso)

        # Decisión de control
        decisiones = {
            "baja":       "⬜ Ciclo normal",
            "media":      "🟡 Ajustar tiempos +10 s",
            "alta":       "🟠 Prioridad vial activa",
            "congestion": "🔴 MODO EMERGENCIA — desviar tráfico",
        }
        decision = decisiones.get(dato["densidad"], "Sin acción")
        if dato["incidente"]:
            decision = "🚨 INCIDENTE DETECTADO — alertar unidades"

        with stats_lock:
            total_consumidos += 1

        log(
            f"🖥  {nombre} ← Procesó dato de {dato['interseccion']} "
            f"| densidad={dato['densidad']} | decisión: {decision} "
            f"| búfer={ocupacion}/{BUFFER_SIZE}",
            "azul"
        )

    log(f"🔵 {nombre} finalizó.", "amarillo")


# ─────────────────────────────────────────────────
# Monitor de estado del búfer
# ─────────────────────────────────────────────────
def monitor_buffer():
    """Imprime el estado del búfer cada 3 segundos."""
    while not evento_parar.is_set():
        time.sleep(3)
        with mutex:
            ocupacion = len(buffer_compartido)
        porcentaje = (ocupacion / BUFFER_SIZE) * 100
        barra = "█" * ocupacion + "░" * (BUFFER_SIZE - ocupacion)
        log(
            f"📊 MONITOR búfer: [{barra}] {ocupacion}/{BUFFER_SIZE} "
            f"({porcentaje:.0f}%) | prod={total_producidos} cons={total_consumidos}",
            "cyan"
        )


# ─────────────────────────────────────────────────
# Función principal
# ─────────────────────────────────────────────────
def main():
    log("=" * 65, "cyan")
    log("  SIGET — Simulación Productor-Consumidor con Semáforos", "cyan")
    log(f"  Búfer={BUFFER_SIZE} | Sensores={NUM_SENSORES} | Analizadores={NUM_ANALIZADORES}", "cyan")
    log(f"  Duración={DURACION_SIM} s", "cyan")
    log("=" * 65, "cyan")

    hilos = []

    # Crear y lanzar sensores (productores)
    for i in range(1, NUM_SENSORES + 1):
        h = threading.Thread(target=sensor_trafico, args=(i,), daemon=True, name=f"Sensor-{i}")
        hilos.append(h)
        h.start()

    # Crear y lanzar módulos de análisis (consumidores)
    for i in range(1, NUM_ANALIZADORES + 1):
        h = threading.Thread(target=modulo_analisis, args=(i,), daemon=True, name=f"Analizador-{i}")
        hilos.append(h)
        h.start()

    # Monitor de estado
    h_monitor = threading.Thread(target=monitor_buffer, daemon=True, name="Monitor")
    h_monitor.start()

    # Dejar correr la simulación
    time.sleep(DURACION_SIM)

    # Señal de parada
    log("\n⏹  Enviando señal de parada a todos los hilos...", "amarillo")
    evento_parar.set()

    # Liberar semáforos bloqueados para que los hilos puedan salir
    for _ in range(NUM_SENSORES + NUM_ANALIZADORES):
        sem_llenos.release()
        sem_vacios.release()

    # Esperar finalización
    for h in hilos:
        h.join(timeout=3)

    # Resumen final
    log("\n" + "=" * 65, "cyan")
    log("  SIMULACIÓN COMPLETADA — Resumen", "cyan")
    log(f"  Total datos producidos : {total_producidos}", "verde")
    log(f"  Total datos consumidos : {total_consumidos}", "azul")
    log(f"  Datos en búfer al cierre: {len(buffer_compartido)}", "amarillo")
    log(f"  Pérdida de datos        : {'NO' if total_producidos - total_consumidos <= len(buffer_compartido) else 'SÍ'}", "verde")
    log("=" * 65, "cyan")


if __name__ == "__main__":
    main()
