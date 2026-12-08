"""
Modbus / TagoTIP gateway: one thread per device in pollees.csv.

Each thread polls Modbus/TCP (ADAM or similar), pushes readings to Tago.io via TagoTIP
over TCP, and persists last values for delta calculations.
"""

import csv
import json
import logging
import os
import random
import socket
import threading
import time
import struct

from dotenv import load_dotenv
from pymodbus.client import ModbusTcpClient
from pymodbus.exceptions import ConnectionException, ModbusException

# ---------------------------------------------------------------------------
# Configuration (env overrides where noted)
# ---------------------------------------------------------------------------

load_dotenv()
AUTH_HASH = os.getenv("AUTH_HASH")
if not AUTH_HASH:
    raise RuntimeError("Missing AUTH_HASH in environment/.env")

ADAM_PORT = 502
POLL_INTERVAL = 600 # poll every 10 mins

# Dry run mode
# When true, no data is actually sent to TagoIO. Frames are logged/printed instead
# so you can see exactly what would be pushed. Enable with DRY_RUN=1 (or true/yes).
# Use state file for a temp dry run last values save
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() in ("1", "true", "yes")
DRY_RUN_STATE_FILE = "last_values_dryrun.json"

def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not str(raw).strip():
        return default
    return float(raw)


# Seconds between uplink frames during Tago idle waits (must stay below server ~5s idle cap).
TAGO_KEEPALIVE_INTERVAL = _float_env("TAGO_KEEPALIVE_INTERVAL", 4.0)
# New TCP session before this many seconds since last Tago connect (stay under server TTL).
TAGO_TTL_RECONNECT_BEFORE = _float_env("TAGO_TTL_RECONNECT_BEFORE", 9.0)

# Optional periodic full Tago reconnect for hygiene (independent of TTL churn).
RECONNECT_INTERVAL_SEC = int(os.getenv("TAGO_SCHEDULED_RECONNECT_SEC", "3600"))

TAGO_HOST = "tcp.tip.us-e1.tago.io"
TAGO_PORT = 5693
DEVICES_FILE = "pollees.csv"
LOG_FILE = "poller.log"
LAST_VALUES_FILE = "last_values.json"

POLL_REGISTER_ADDRESS = 0x0018
POLL_REGISTER_COUNT = 1
TAGO_SENSOR_NAME = "countfreq"

RECONNECT_BACKOFF_BASE = 1
RECONNECT_BACKOFF_CAP = 30

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)
_formatter = logging.Formatter(
    fmt="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
_file_handler = logging.FileHandler(LOG_FILE)
_file_handler.setFormatter(_formatter)
log.addHandler(_file_handler)

if DRY_RUN:
    # Also echo to stdout in dry-run so it's easy to watch live without tailing the log file.
    _stream_handler = logging.StreamHandler()
    _stream_handler.setFormatter(_formatter)
    log.addHandler(_stream_handler)
    log.warning("DRY RUN MODE — no data will be sent to TagoIO. Frames will be logged only.")

# ---------------------------------------------------------------------------
# Encoding
# ---------------------------------------------------------------------------

# Modify device transformations here
def decode_register_value(registers, device_type, data_type_device):
    """Combine raw Modbus register words into a single value per encoding."""
    if device_type == "adam6051":
        # 32 bit high endian rollover bit
        return registers[0] + registers[1] * 65536
    if device_type == "adam6017": 
        # 16 bit analog input with single register
        # when maximum of mA range is 20
        return (registers[0] / 65535) * 20 
    if device_type == "elkor_wattsOn":
        # Recieve 2 unsigned integers and convert to 32 bit signed float with struct
        packed_data = struct.pack(">HH", registers[0], registers[1])
        float_value = struct.unpack(">f", packed_data)[0]
        return float_value
    if device_type == "kta282":
        return registers[0]
    if device_type == "solark":
        if data_type_device == "uint16":
            return registers[0]
        if data_type_device == "int16":
        # 2s complement for signed int
            if registers[0] >= (1 << 15):
                registers[0] -= (1 << 16)
            return registers[0]
        if data_type_device == "uint32":
            return registers[0] + registers[1]
        if data_type_device == "int32":
            raw_bytes = struct.pack('<HH', registers[0], registers[1])
            signed_32bit = struct.unpack('<i', raw_bytes)[0]
            return signed_32bit
        
    # Default: 16 bit
    return registers[0]

# ---------------------------------------------------------------------------
# Persisted state (deltas across restarts)
# ---------------------------------------------------------------------------
# We create a dictionary that we will use to tap off depth sensor readings used by the controller script
depth_sensor_data = {}

def load_last_values_state(filepath):
    if not os.path.exists(filepath):
        return {}
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
        log.warning("State file %s is not a JSON object. Starting empty.", filepath)
        return {}
    except Exception as e:
        log.warning("Failed to load state file %s (%s). Starting empty.", filepath, e)
        return {}


save_lock = threading.Lock()

def save_last_values_state(filepath, state):

    if DRY_RUN:
        filepath = DRY_RUN_STATE_FILE #create specific file for dry run
    temp_path = f"{filepath}.tmp"

    with save_lock:
        try:
            payload = json.dumps(state, indent=2, sort_keys=True)
        except (TypeError, ValueError) as e:
            log.error("State not serializable (%s), skipping save", e)
            return False

        # Atomic path: write temp, then replace
        for attempt in range(1, 6):
            try:
                with open(temp_path, "w", encoding="utf-8") as f:
                    f.write(payload)
                os.replace(temp_path, filepath)
                return True
            except OSError as e:
                log.warning("State save blocked (attempt %s/5): %s", attempt, e)
                time.sleep(0.2 * attempt)

        # Fallback: write directly to the real file (not atomic, but better than nothing)
        try:
            with open(filepath, "w", encoding="utf-8") as f:
                f.write(payload)
            log.warning("State saved via direct write fallback")
            return True
        except OSError as e:
            log.error("State save failed, will retry on next poll: %s", e)
            return False
        finally:
            try:
                os.remove(temp_path)
            except OSError:
                pass

# Protects shared JSON state written from multiple device threads.
state_lock = threading.Lock()

def persist_state():
    """Copy shared state under the lock and save it outside the lock."""
    with state_lock:
        snapshot = json.loads(json.dumps(state))
    save_last_values_state(LAST_VALUES_FILE, snapshot)

def compute_delta(current_value, previous_value):
    if previous_value is None:
        return 0
    delta = current_value - previous_value
    return delta if delta >= 0 else 0


# ---------------------------------------------------------------------------
# Device list (CSV)
# ---------------------------------------------------------------------------

# clean up integers and use defaults if not available
def parse_int(value, default):
    if value is None:
        return default
    text = str(value).strip()
    if not text or text.upper() == "NA":
        return default
    return int(text, 0)

def parse_str(value, default):
    if value is None:
        return default
    text = str(value).strip()
    if not text or text.upper() == "NA":
        return default
    return text

def load_devices(filepath):
    """Build dict of dicts of devices, organized by IP/port, with register_points[] used by the poll loop."""
    devices = {}
    with open(filepath, newline="") as f:
        reader = csv.reader(f)
        heading_names = next(reader)
        n_headings = len(heading_names)
        for row in reader:
            if len(row) != n_headings:
                raise ValueError(
                    "Invalid entry: incorrect column number."
                    f"\nExpected {n_headings} columns: {heading_names}"
                    f"\nReceived {len(row)} columns."
                    f"\nReceived: {row}"
                                )
            ip_port = row[9].strip() + ":" + parse_str(row[10], ADAM_PORT)
            register_points = {
                "variable": row[0].strip().lower(),
                "address": parse_int(row[1].strip(), 0),
                "count": parse_int(row[2].strip(), 0),
                "calculate_delta": row[3].strip(),
                "dev_id": parse_int(row[4].strip(), "NA"), # maps to `slave=` in pymodbus
                "serial": row[5].strip(),
                "data_type_device": row[7].strip()
            }
            if ip_port in devices:
                devices[ip_port]["register_points"].append(register_points)
            else:
                devices[ip_port] = {
                    "name": row[11].strip(),
                    "protocol": parse_str(row[8], "tcp"),
                    "device_type": parse_str(row[6], "unknown"),
                    "register_points": [register_points],
                    "default_serial": row[5].strip(),
                    "ip": row[9].strip(),
                    "port": parse_str(row[10], ADAM_PORT)}
    log.info(f"Loaded {len(devices)} device(s) from {filepath}")
    return devices

# ---------------------------------------------------------------------------
# Modbus drivers (transport abstraction)
# ---------------------------------------------------------------------------

class ModbusTCPDriver:
    """Standard Modbus TCP — your existing ADAM devices."""
    def __init__(self, ip, port=502):
        self.ip = ip
        self.port = port
        self.client = None

    def connect(self):
        while True:
            self.client = ModbusTcpClient(host=self.ip, port=self.port)
            if self.client.connect():
                return
            time.sleep(5)

    def read_registers(self, address, count, device_id):
        return self.client.read_holding_registers(address=address, count=count)

    def close(self):
        if self.client:
            self.client.close()


class ModbusRTUOverTCPDriver:
    """Modbus RTU framed over TCP — serial server devices."""
    def __init__(self, ip, port):
        self.ip = ip
        self.port = port          # e.g. 4001, 4002 — varies per serial server
        self.client = None

    def connect(self):
        from pymodbus.client import ModbusTcpClient
        while True:
            # framer="rtu" tells pymodbus to use RTU framing over the TCP socket
            self.client = ModbusTcpClient(
                host=self.ip,
                port=self.port,
                framer="rtu",
            )
            if self.client.connect():
                return
            time.sleep(5)

    def read_registers(self, address, count, device_id):
        # device_id is the RTU slave address
        return self.client.read_holding_registers(
            address=address,
            count=count,
            device_id=device_id,
        )

    def close(self):
        if self.client:
            self.client.close()


# ---------------------------------------------------------------------------
# TagoTIP (TCP line protocol)
# ---------------------------------------------------------------------------


def connect_tago(name="", *, log_success=True):
    """Block until Tago TCP connects. In DRY_RUN, returns None immediately (no socket)."""
    if DRY_RUN:
        log.info("[%s] [dry-run] Skipping real TagoIO connection", name)
        return None
    attempt = 0
    while True:
        attempt += 1
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            for opt_name, opt_value in (
                ("TCP_KEEPIDLE", 30),
                ("TCP_KEEPINTVL", 5),
                ("TCP_KEEPCNT", 3),
            ):
                opt = getattr(socket, opt_name, None)
                if opt is None:
                    continue
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, opt, opt_value)
                except OSError as e:
                    log.warning("[%s] Keepalive option %s unsupported (%s)", name, opt_name, e)
            sock.settimeout(10)
            sock.connect((TAGO_HOST, TAGO_PORT))
            msg = f"[{name}] Connected to TagoIO (attempt {attempt})"
            log.info(msg) if log_success else log.debug(msg)
            return sock
        except Exception as e:
            wait = min(30, 5 * attempt)
            log.warning("[%s] TagoIO connect failed (%s) — retrying in %ss", name, e, wait)
            time.sleep(wait)


def send_frame(sock, frame, ack_timeout=8):
    """
    Send one line-terminated frame; return ACK text or empty string on recv timeout.
    In DRY_RUN (sock is None), nothing is sent over the wire — the frame is logged
    and a simulated "OK" ack is returned so the rest of the loop behaves normally.
    """
    if DRY_RUN:
        log.info("[dry-run] Would send: %s", frame.strip())
        return "OK (simulated)"
    sock.sendall(frame.encode())
    previous_timeout = sock.gettimeout()
    try:
        sock.settimeout(ack_timeout)
        return sock.recv(1024).decode().strip()
    except socket.timeout:
        return ""
    finally:
        sock.settimeout(previous_timeout)


def reconnect_tago(device, *, log_connect=True):
    """Replace Tago socket; send post-connect PING to satisfy application idle timer."""
    name = device["name"]
    old = device.get("tago_socket")
    if old is not None:
        try:
            old.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            old.close()
        except OSError:
            pass
    device["tago_socket"] = connect_tago(name, log_success=log_connect)
    device["tago_connect_time"] = time.time()
    ping_frame = f"PING|{AUTH_HASH}|{device['default_serial']}\n"
    try:
        ack = send_frame(device["tago_socket"], ping_frame, ack_timeout=6)
        if ack and "ERR" in ack:
            log.warning("[%s] Post-connect PING error (%s)", name, ack)
    except OSError as e:
        log.warning("[%s] Post-connect PING failed (%s)", name, e)
    device["last_ping"] = time.time()


def sleep_reconnect_backoff(device):
    """Exponential backoff with jitter after Tago failures."""
    errors = max(1, device.get("consecutive_errors", 1))
    raw_delay = min(RECONNECT_BACKOFF_CAP, RECONNECT_BACKOFF_BASE * (2 ** (errors - 1)))
    delay = random.uniform(raw_delay * 0.5, raw_delay)
    log.info(
        "[%s] Reconnect backoff: sleeping %.1fs (errors=%s, base=%ss)",
        device["name"], delay, errors, raw_delay,
    )
    time.sleep(delay)


def maintain_tago_socket_during_idle(device, total_sleep_seconds):
    """
    Sleep total_sleep_seconds while keeping TagoTIP alive:
    - PING often enough to beat ~5s idle limit.
    - New TCP session before ~10s connection TTL (Free/Starter).
    In DRY_RUN this just sleeps out the interval — send_frame/reconnect_tago already
    no-op the real network calls, so we don't need to hammer the loop with fast polling.
    """
    if DRY_RUN:
        time.sleep(total_sleep_seconds)
        return

    deadline = time.time() + total_sleep_seconds
    serial = device["default_serial"]
    name = device["name"]

    while time.time() < deadline:
        now = time.time()
        try:
            if now - device["tago_connect_time"] >= TAGO_TTL_RECONNECT_BEFORE:
                log.debug("[%s] Proactive Tago reconnect (connection TTL)", name)
                reconnect_tago(device, log_connect=False)
                continue

            if now - device["last_ping"] >= TAGO_KEEPALIVE_INTERVAL:
                ping_frame = f"PING|{AUTH_HASH}|{serial}\n"
                ack = send_frame(device["tago_socket"], ping_frame, ack_timeout=6)
                log.debug("[%s] Idle PING: %s", name, ack or "<no-ack>")
                device["last_ping"] = time.time()
                if ack and "ERR" in ack:
                    log.warning("[%s] Idle PING error (%s) — reconnecting...", name, ack)
                    reconnect_tago(device, log_connect=False)
                    continue

        except (ConnectionResetError, BrokenPipeError, OSError) as e:
            log.warning("[%s] Tago idle keepalive failed (%s) — reconnecting...", name, e)
            reconnect_tago(device, log_connect=False)
            continue

        remaining = deadline - time.time()
        if remaining <= 0:
            break
        time.sleep(min(1.0, remaining))

    margin = 1.0
    if time.time() - device["tago_connect_time"] >= TAGO_TTL_RECONNECT_BEFORE - margin:
        log.debug("[%s] Refreshing Tago session before uplink (near TTL)", name)
        reconnect_tago(device, log_connect=False)
# Code below is method for uploading button states to tago
def upload_valve_states(valve_states,serial):
    """
    Upload cistern valve states to TagoIO to synchronise
    the dashboard buttons with the controller's stored states.

    Converts Boolean valve states into "open" or "close"
    strings and constructs a PUSH frame containing the
    authorisation key, device serial number and valve payload.

    Establishes a connection with TagoIO, transmits the frame
    and checks the acknowledgement before closing the socket.

    Args:
        valve_states (dict): Valve names mapped to their
            Boolean states (True = open, False = closed).
        serial (str): Serial number of the associated device.

    Returns:
        str: Acknowledgement received from the server.

    Raises:
        ConnectionError: If no acknowledgement is received
            or the server returns an error.
    """
    payload = ";".join(
        f"{valve}={'open' if state else 'close'}"
        for valve, state in valve_states.items()
    )
    # The code below is used to send data to Tago which should alter button states
    #TODO: Replace AUTH_HASH with specific controller autherisation key
    frame = f"PUSH|{AUTH_HASH}|{serial}|[{payload}]\n"
    tago_socket = connect_tago("Valve States")
    try:
        ack = send_frame(tago_socket, frame)
        if not ack or "ERR" in ack:
            raise ConnectionError("Valve state upload failed")

        return ack

    finally:
        if tago_socket is not None:
            tago_socket.close()
# Code to establish a connection with the controller script goes here:
def controller_portal():
    """
    Manage inter-process communication between the gateway
    and the controller.

    Establishes a local TCP server on the loopback address
    and continuously listens for incoming controller requests.

    The portal is designed to handle two types of requests:

        1. Depth sensor requests:
           Returns the latest available depth sensor readings
           to the controller in JSON format.

        2. Valve state updates:
           Receives a JSON payload containing the device serial
           number and updated valve states for synchronisation
           with TagoIO.

    Each incoming connection has a five-second socket timeout.
    Exceptions encountered during request processing are logged.

    Designed to run continuously in a separate thread without
    blocking the gateway's data acquisition operations.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as controller_server:
        controller_server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        controller_server.bind(("127.0.0.1", 5001)) #Safe to go on Github, THIS IS A LOOPBACK ADDRESS
        controller_server.listen()
        print("Controller portal: listening")
        while True:
            conn, addr = controller_server.accept()
            with conn:
                conn.settimeout(5)
                try:
                    with conn.makefile("rb") as reader:
                        request = reader.readline().decode().strip()
                    if request == "get_depth_sensors":
                        depths = depth_sensor_data
                        response = json.dumps(depths) + "\n"
                        conn.sendall(response.encode())
                    else:
                        data = json.loads(request)
                        device_serial = data["serial"]

                except Exception:
                    logging.exception("Controller portal: failed")

# ---------------------------------------------------------------------------
# Per-device thread
# ---------------------------------------------------------------------------


def run_device(device):
    """
    Loop forever: (optional Modbus refresh) > Tago housekeeping > read registers > PUSH >
    sleep POLL_INTERVAL on Tago-only maintenance > repeat.

    first_modbus_poll skips Modbus refresh on the very first iteration (fresh connect above).
    """

    
    name = device["name"]
    serial = device["default_serial"]
    register_points = device["register_points"]

    if device["protocol"] == "rtu_over_tcp":
        driver = ModbusRTUOverTCPDriver(
            ip=device["ip"],
            port=device["port"],
    )
    else:
        driver = ModbusTCPDriver(ip=device["ip"], port=device["port"])

    device["driver"] = driver
    log.info("[%s] Connecting via %s...", name, device["protocol"])
    driver.connect()

    device["tago_socket"] = None
    reconnect_tago(device, log_connect=True)
    device["consecutive_errors"] = 0
    device["cooldown_until"] = 0
    device["last_values"] = {}
    device["next_scheduled_tago_reconnect"] = time.time() + RECONNECT_INTERVAL_SEC

    with state_lock:
        for point in register_points:
            point_state = state.get(point["serial"], {})
            if isinstance(point_state, dict):
                value = point_state.get(point["variable"])
                if isinstance(value, int):
                    device["last_values"][point["variable"]] = value

    first_modbus_poll = True

    while True:
        if time.time() < device["cooldown_until"]:
            rem = device["cooldown_until"] - time.time()
            log.info("[%s] Cooldown — %.0fs remaining", name, rem)
            time.sleep(5)
            continue

        if not first_modbus_poll:
            device["driver"].close()   # close the old Modbus client first
            device["driver"].connect()

        tago_socket = device["tago_socket"]
        driver = device["driver"]
        state_dirty = False # no new data incoming yet

        try:
            # Scheduled reconnect uses its own deadline (not last_reconnect — that updates on every TTL reconnect).
            if time.time() >= device["next_scheduled_tago_reconnect"]:
                log.info("[%s] Scheduled Tago reconnect (%ss interval)", name, RECONNECT_INTERVAL_SEC)
                reconnect_tago(device, log_connect=True)
                tago_socket = device["tago_socket"]
                device["next_scheduled_tago_reconnect"] = time.time() + RECONNECT_INTERVAL_SEC

            if time.time() - device["tago_connect_time"] >= TAGO_TTL_RECONNECT_BEFORE:
                log.debug("[%s] Proactive Tago reconnect before uplink (TTL)", name)
                reconnect_tago(device, log_connect=False)
                tago_socket = device["tago_socket"]

            if time.time() - device["last_ping"] >= TAGO_KEEPALIVE_INTERVAL:
                ping_frame = f"PING|{AUTH_HASH}|{serial}\n"
                try:
                    ack = send_frame(tago_socket, ping_frame, ack_timeout=6)
                except (ConnectionResetError, BrokenPipeError, OSError) as e:
                    raise ConnectionAbortedError(f"Tago PING failed: {e}") from e
                log.info("[%s] PING: %s", name, ack or "<no-ack>")
                device["last_ping"] = time.time()
                if ack and "ERR" in ack:
                    log.warning("[%s] PING error (%s) — reconnecting...", name, ack)
                    reconnect_tago(device, log_connect=True)
                    tago_socket = device["tago_socket"]
                    time.sleep(2)
                    continue

            for point in register_points:
                point_serial = point["serial"]
                try:
                    reg_result = driver.read_registers(
                        address=point["address"],
                        count=point["count"],
                        device_id=point["dev_id"]
                    )
                    read_failed = reg_result is None or reg_result.isError()
                    fail_reason = "bad response"
                except (OSError, ModbusException) as e:
                    read_failed = True
                    fail_reason = f"{type(e).__name__}: {e}"

                if read_failed:
                    log.warning(
                         "[%s] Modbus read failed for %s (address=%s, count=%s): %s - reconnecting Modbus...",
                        name, point["variable"], point["address"], point["count"], fail_reason,
                    )
                    driver.close()
                    driver.connect()
                    break

                value = decode_register_value(reg_result.registers, device["device_type"], point["data_type_device"])
                variable_name = point["variable"]
                previous_value = device["last_values"].get(variable_name)
                if variable_name.startswith("ds"): # we tap off the depth sensor data here
                    depth_sensor_data[variable_name] = value
                encoding = point.get("encoding", "uint16") #uint16 as default if no encoding provided

                delta = compute_delta(value, previous_value)

                frame =  f"PUSH|{AUTH_HASH}|{point_serial}|[{variable_name}:={value}]\n"
                try:
                    ack = send_frame(tago_socket, frame, ack_timeout=8)
                except (ConnectionResetError, BrokenPipeError, OSError) as e:
                    raise ConnectionAbortedError(f"Tago PUSH failed: {e}") from e
                log.info("[%s] Sent: %s", name, frame.strip())
                log.info("[%s] ACK:  %s", name, ack or "<no-ack>")
                if ack and "ERR" in ack:
                    raise ConnectionAbortedError(f"TagoIO returned error ACK: {ack}")
        

                if point["calculate_delta"] != "N": # do not compute deltas when analog input 16 as in 6017
                    delta_frame = f"PUSH|{AUTH_HASH}|{point_serial}|[{variable_name}_delta:={delta}]\n"
                    try:
                        delta_ack = send_frame(tago_socket, delta_frame, ack_timeout=8)
                    except (ConnectionResetError, BrokenPipeError, OSError) as e:
                        raise ConnectionAbortedError(f"Tago PUSH (delta) failed: {e}") from e
                    log.info("[%s] Sent: %s", name, delta_frame.strip()) 
                    log.info("[%s] ACK:  %s", name, delta_ack or "<no-ack>")
                    if delta_ack and "ERR" in delta_ack:
                        raise ConnectionAbortedError(f"TagoIO returned error ACK: {delta_ack}")

                device["last_values"][variable_name] = value
                with state_lock:
                    state.setdefault(point_serial, {})[variable_name] = value
                state_dirty = True # create a dirty state for unsaved data
            else:
                device["consecutive_errors"] = 0

        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError) as e:
            device["consecutive_errors"] += 1
            log.error(
                "[%s] TagoIO connection lost (%s: %s) — error #%s",
                name, type(e).__name__, e, device["consecutive_errors"],
            )
            if device["consecutive_errors"] >= 5:
                device["cooldown_until"] = time.time() + 60
                device["consecutive_errors"] = 0
                log.warning("[%s] Too many errors — cooling down for 60s", name)
            else:
                sleep_reconnect_backoff(device)
                reconnect_tago(device, log_connect=True)
                tago_socket = device["tago_socket"]

        except (ModbusException, ConnectionException) as e:
            log.error("[%s] Modbus error (%s) — reconnecting...", name, e)
            driver.close()
            driver.connect()

        except Exception as e:
            log.error("[%s] Unexpected error (%s)", name, e)
            device["consecutive_errors"] += 1
            sleep_reconnect_backoff(device)
            reconnect_tago(device, log_connect=True)

        finally:
            # one save per poll cycle even if previous failed
            if state_dirty:
                persist_state()

        maintain_tago_socket_during_idle(device, POLL_INTERVAL)
        first_modbus_poll = False


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

devices = load_devices(DEVICES_FILE)
state = load_last_values_state(LAST_VALUES_FILE)

for _dev in devices:
    threading.Thread(target=run_device, args=(devices[_dev],), daemon=True).start()
    log.info("Started thread for [%s]", devices[_dev]["name"])
#start a separate thread for the controller
controller_thread = threading.Thread(target=controller_portal, daemon=True).start()
log.info("Started thread for controller portal..." )
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    log.info("Stopping...")