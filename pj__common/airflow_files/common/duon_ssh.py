import os, sys, socket, time, subprocess, signal, contextlib
from sqlalchemy import create_engine
import pandas as pd
from airflow.models import Variable

# ---------- util ----------
def _find_free_port(host="127.0.0.1"):
    s = socket.socket()
    s.bind((host, 0))
    port = s.getsockname()[1]
    s.close()
    return port

@contextlib.contextmanager
def ssh_tunnel(
    ssh_host: str,
    ssh_user: str,
    key_file: str,
    remote_host: str,
    remote_port: int,
    *,
    ssh_port: int = 22,
    local_host: str = "127.0.0.1",
    connect_timeout_s: float = 20.0,
    server_alive_interval: int = 15,
    server_alive_count: int = 3,
):
    if not os.path.exists(key_file):
        raise FileNotFoundError(f"Chave SSH não encontrada: {key_file}")

    local_port = _find_free_port(local_host)

    base_cmd = [
        "ssh",
        "-i", key_file,
        "-p", str(ssh_port),
        "-o", "StrictHostKeyChecking=no",
        "-o", "IdentitiesOnly=yes",
        "-o", "ExitOnForwardFailure=yes",
        "-o", f"ServerAliveInterval={server_alive_interval}",
        "-o", f"ServerAliveCountMax={server_alive_count}",
        "-L", f"{local_host}:{local_port}:{remote_host}:{remote_port}",
        "-N",
        f"{ssh_user}@{ssh_host}",
    ]

    preexec = os.setsid if os.name == "posix" else None
    creationflags = 0
    if os.name == "nt" and hasattr(subprocess, "CREATE_NEW_PROCESS_GROUP"):
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore

    proc = subprocess.Popen(
        base_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        preexec_fn=preexec,
        creationflags=creationflags,
    )

    try:
        t0 = time.time()
        last_err = b""
        while True:
            if proc.poll() is not None:
                _, err = proc.communicate(timeout=1)
                raise RuntimeError(f"SSH tunnel failed: {err.decode(errors='ignore')}")
            try:
                with socket.create_connection((local_host, local_port), timeout=0.5):
                    break
            except OSError:
                if time.time() - t0 > connect_timeout_s:
                    raise TimeoutError("Timeout esperando o túnel SSH.")
                time.sleep(0.3)
        yield local_port
    finally:
        if proc.poll() is None:
            if os.name == "posix" and preexec is not None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
            else:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()