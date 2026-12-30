"""Integration checks for scripts/test-broker.sh inside its private network namespace."""
import os
import re
import selectors
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BIN = os.environ.get("BENCH_BIN", "target/debug/mqtt_xdp_bench")
HOST = "10.77.0.1"
PRIVATE_LINK = [BIN, "--interface", "xdp0", "--ifaddr", "10.77.0.10-25",
                "--host", HOST, "--xdp-mode", "generic"]
BASE = [*PRIVATE_LINK, "--timeout", "5"]


def check_stats(output, **expected):
    for name, value in expected.items():
        match = re.search(rf"^{name}: (\d+)$", output, re.M)
        assert match and int(match[1]) == value, (name, value, output)


def run(*args):
    result = subprocess.run([*BASE, *args], text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr
    check_stats(result.stdout, Errors=0)
    return result.stdout


def check_mixed_publishers():
    # A slow ramp also catches publishers sending before the full population is online.
    with subprocess.Popen(["mosquitto_sub", "-h", HOST, "-t", "mixed/+", "-F", "%t",
                           "-q", "1", "-C", "4", "-W", "10"], stdout=subprocess.PIPE,
                          text=True) as subscriber:
        try:
            text = run("--clients", "10", "--connect-rate", "10", "--publisher-ratio", "25%",
                       "--interval", "500", "--duration", "1", "--mqtt-version", "4",
                       "--topic", "mixed", "--qos", "1")
            check_stats(text, **{"Peak online": 10, "Fixed publishers": 2, "Idle clients": 8,
                                 "Total Sent": 4, "Total Acked": 4})
            topics, _ = subscriber.communicate(timeout=5)
            assert subscriber.returncode == 0, topics
            assert sorted(topics.splitlines()) == ["mixed/0", "mixed/0", "mixed/1", "mixed/1"], topics
        finally:
            if subscriber.poll() is None:
                subscriber.kill()


def check_sub(version, qos):
    with tempfile.TemporaryFile(mode="w+") as output:
        child = subprocess.Popen([*BASE, "--action", "sub", "--clients", "2", "--messages", "1",
                                  "--topic", "deliver/#", "--mqtt-version", str(version),
                                  "--qos", str(qos), "--tcp-buffer", "64"], stdout=output, stderr=output)
        try:
            deadline = time.monotonic() + 10
            while b"Subscribed: 2/2" not in os.pread(output.fileno(), 8192, 0):
                assert child.poll() is None and time.monotonic() < deadline, os.pread(output.fileno(), 8192, 0)
                time.sleep(.025)
            subprocess.run(["mosquitto_pub", "-h", HOST, "-t", "deliver/test",
                            "-m", "x" * 512, "-q", str(qos)], check=True, timeout=10)
            child.wait(timeout=10)
            output.seek(0)
            text = output.read()
            assert child.returncode == 0, text
            check_stats(text, **{"Total Received": 2, "Errors": 0})
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()


def check_paced_close():
    # Three groups start closing at least 0, 0.5 and 1 s after the hold.
    text = run("--clients", "130", "--connect-rate", "2000", "--duration", "1",
               "--close-rate", "128")
    check_stats(text, **{"Peak online": 130, "Total CONNACK": 130})
    elapsed = float(re.search(r"^Duration: ([0-9.]+) s$", text, re.M)[1])
    assert elapsed >= 2.0, text


def check_interrupt():
    child = subprocess.Popen([*BASE, "--clients", "2", "--keep-alive", "1"], text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(child.stdout, selectors.EVENT_READ)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise RuntimeError("idle benchmark exited during ramp-up")
                if selector.select(.25) and "Online: 2/2" in child.stdout.readline():
                    break
            else:
                raise RuntimeError("idle clients failed to connect")
        child.send_signal(signal.SIGINT)
        output, _ = child.communicate(timeout=10)
        assert child.returncode == 130, output
        check_stats(output, Errors=0)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()


def main():
    with tempfile.TemporaryDirectory() as directory:
        conf = Path(directory) / "mosquitto.conf"
        conf.write_text(f"user nobody\nlistener 1883 {HOST}\nallow_anonymous true\n")
        with subprocess.Popen(["mosquitto", "-c", conf], stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL) as broker:
            try:
                for _ in range(100):
                    assert broker.poll() is None, "mosquitto exited before listening"
                    try:
                        with socket.create_connection((HOST, 1883), timeout=.1):
                            break
                    except OSError:
                        time.sleep(.05)
                else:
                    raise TimeoutError("broker startup")
                if sys.argv[1:2] == ["--density"]:
                    args = sys.argv[2:] or ["--clients", "130", "--duration", "3"]
                    subprocess.run([*PRIVATE_LINK, *args], check=True)
                    return
                if sys.argv[1:]:
                    raise ValueError("use --density followed by benchmark arguments")
                check_mixed_publishers()
                for version in (3, 4, 5):
                    for qos in (0, 1, 2):
                        text = run("--action", "pub", "--clients", "3", "--messages", "4",
                                   "--mqtt-version", str(version), "--qos", str(qos),
                                   "--interval", "2", "--payload-size", "300", "--tcp-buffer", "64")
                        check_stats(text, **{"Total Sent": 12, "Total Acked": 12 if qos else 0})
                        check_sub(version, qos)
                    print(f"MQTT level {version}: publish and subscribe QoS 0/1/2 passed", flush=True)
                check_interrupt()
                check_paced_close()
                clients = int(os.environ.get("DENSITY_CLIENTS", 130))
                text = run("--clients", str(clients), "--connect-rate", "2000", "--keep-alive", "1",
                           "--duration", "5")
                check_stats(text, **{"Peak online": clients, "Total CONNACK": clients})
                latency = re.search(r"^Connection start to CONNACK: .*\((\d+) samples\)$", text, re.M)
                assert latency and int(latency[1]) == clients, text
                kib = int(re.search(r"^RSS at full connection count: (\d+) KiB$", text, re.M)[1])
                assert kib > 0 and f"RSS per connection at full count: {kib * 1024 / clients:.1f} B" in text, text
                pings = int(re.search(r"^PINGREQ: (\d+)", text, re.M)[1])
                pongs = int(re.search(r"^PINGRESP: (\d+)", text, re.M)[1])
                # The 250 ms scheduling margin gives at least six ping cycles
                # per client in the five-second hold with a one-second keep-alive.
                assert pings == pongs and pongs >= clients * 6, text
                print(text)
                failure = subprocess.run([*BASE, "--clients", "2", "--port", "19883"],
                                         capture_output=True, text=True, timeout=10)
                assert failure.returncode == 1, failure.stdout
                check_stats(failure.stdout, Errors=2)
                assert "Connection start to CONNACK" not in failure.stdout, failure.stdout
            finally:
                broker.terminate()


if __name__ == "__main__":
    main()
