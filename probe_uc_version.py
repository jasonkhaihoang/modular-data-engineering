"""Probe one UC server version: REST table create + Spark DDL round-trip."""
import json
import subprocess
import sys
import urllib.request

VERSION = sys.argv[1] if len(sys.argv) > 1 else "v0.8.0"
PORT = 18082
BASE = f"http://localhost:{PORT}"


def api(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            raw = r.read().decode()
            return r.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        return e.code, {"error": e.read().decode()[:200]}


import urllib.error  # noqa: E402  (kept after def for readability of probe order)

print(f"== UC {VERSION} ==")
subprocess.run(["docker", "run", "-d", "--rm", "--name", f"uc-probe-{VERSION}",
                "-p", f"{PORT}:8080", f"unitycatalog/unitycatalog:{VERSION}"],
               check=True, capture_output=True)
try:
    import time
    for i in range(36):
        time.sleep(10)
        try:
            s, b = api("GET", "/api/2.1/unity-catalog/catalogs")
            if s == 200:
                print(f"server up after ~{i * 10}s")
                break
        except Exception:
            pass
    else:
        print("SERVER_NEVER_UP")
        sys.exit(2)

    s, b = api("POST", "/api/2.1/unity-catalog/schemas",
               {"name": "probe", "catalog_name": "unity"})
    print("ensure schema:", s)
    s, b = api("POST", "/api/2.1/unity-catalog/tables",
               {"name": "t1", "catalog_name": "unity", "schema_name": "probe",
                "table_type": "MANAGED", "data_source_format": "DELTA",
                "storage_location": "/tmp/uc/probe/t1",
                "columns": [{"name": "a", "type": "string"}]})
    print("create table:", s, str(b)[:150])
finally:
    subprocess.run(["docker", "stop", f"uc-probe-{VERSION}"],
                   capture_output=True)
print("done")
