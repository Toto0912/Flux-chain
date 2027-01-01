#!/usr/bin/env python3
"""Check a newly installed, disposable deployment; never use on a user's instance."""
import argparse
import json
import re
import secrets
import sys
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--backend", default="http://127.0.0.1:16365")
parser.add_argument("--frontend", default="http://127.0.0.1:16366")
args = parser.parse_args()
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def api(route, body, token=None, *, proxy=False):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = token
    request = urllib.request.Request((args.frontend if proxy else args.backend) + "/api/v1/" + route,
        data=json.dumps(body).encode(), headers=headers)
    with http.open(request, timeout=30) as response:
        return json.load(response)

def admin_login(password, *, require_change):
    result = api("user/login", {"username": "admin_user", "password": password})
    if result.get("code") != 0:
        raise SystemExit("Administrator login failed")
    data = result["data"]
    if data.get("requirePasswordChange") is not require_change or not data.get("token"):
        raise SystemExit("Unexpected administrator initialization state or missing token")
    return data["token"]

credential = sys.stdin.buffer.read(66)
if not re.fullmatch(rb"[0-9a-f]{64}\n?", credential):
    raise SystemExit("Expected the installer's temporary administrator password on stdin")
initial_password = credential.rstrip(b"\n").decode("ascii")

for attempt in range(150):
    try:
        with http.open(args.backend + "/flow/test", timeout=3) as response:
            if response.status == 200:
                break
    except Exception:
        pass
    time.sleep(1)
else:
    raise SystemExit("Backend did not become ready")
for attempt in range(30):
    try:
        with http.open(args.frontend + "/", timeout=3) as response:
            if not (b"FluxChain" in response.read()):
                raise SystemExit("Frontend title was not rebranded")
            break
    except (OSError, TimeoutError):
        time.sleep(1)
else:
    raise SystemExit("Frontend did not become ready")
for method, expected in [("GET", b"test"), ("HEAD", b"")]:
    probe = urllib.request.Request(args.backend + "/flow/test", method=method)
    with http.open(probe, timeout=5) as reply:
        if reply.status != 200 or reply.read() != expected:
            raise SystemExit("Internal health request failed for " + method)
for base in (args.backend, args.frontend):
    for path in ("/flow/config", "/flow/upload", "/flow/usage-v2"):
        try:
            http.open(urllib.request.Request(base + path, data=b"{}"), timeout=5).close()
        except urllib.error.HTTPError as error:
            if error.code in (403, 404, 410):
                continue
            raise
        raise SystemExit("Legacy report endpoint was reachable")
if api("node/list", {}, proxy=True).get("code") != 401:
    raise SystemExit("Administrator endpoint accessible without login")
print("PASS GET/HEAD health, proxy authentication and rejection of legacy uploads")
initial_token = admin_login(initial_password, require_change=True)
new_password = secrets.token_hex(32)
result = api("user/updatePassword", {
    "newUsername": "admin_user",
    "currentPassword": initial_password,
    "newPassword": new_password,
    "confirmPassword": new_password,
}, initial_token)
if result.get("code") != 0:
    raise SystemExit("First administrator password change failed")
token = admin_login(new_password, require_change=False)
print("PASS first administrator password change and fresh login")
result = api("config/get", {"name": "app_name"}, token, proxy=True)
if not (result.get("code") == 0 and result["data"]["value"] == "FluxChain"):
    raise SystemExit("Default site name differs")
print("PASS clean install frontend, administrator login and default site name")
def change_config(name, value):
    current = api("config/list", {}, token)["data"]
    return api("config/update-single", {"original": {name: current[name]}, "changes": {name: value}}, token)


for kind in ["SLIDER", "WORD_IMAGE_CLICK", "ROTATE", "CONCAT"]:
    if change_config("captcha_type", kind)["code"] != 0:
        raise SystemExit("Captcha mode could not be selected: " + kind)
    generated = api("captcha/generate", {}, token)
    if not (generated.get("id")):
        raise SystemExit("Captcha identifier missing: " + kind)
    data = generated.get("captcha")
    if not (isinstance(data, dict) and data.get("type") == kind):
        raise SystemExit("Captcha payload missing: " + kind)
    if not (data.get("backgroundImage")):
        raise SystemExit("Captcha background image missing: " + kind)
    bad = {"id": generated["id"], "data": {}}
    for _ in range(2):
        if api("captcha/verify", bad, proxy=True).get("code") != 4001:
            raise SystemExit("Empty or repeated captcha response accepted")
    print("PASS captcha image generation and rejection of invalid attempts:", kind)
if change_config("captcha_enabled", "true")["code"] != 0:
    raise SystemExit("Captcha requirement could not be enabled")
try:
    if api("captcha/check", {}, proxy=True).get("data") != 1:
        raise SystemExit("Proxy did not expose current captcha policy")
    refused = api("user/login", {"username": "admin_user", "password": new_password,
                                  "captchaId": generated["id"]}, proxy=True)
    if refused.get("code") == 0 or "验证码" not in refused.get("msg", ""):
        raise SystemExit("Failed challenge granted a login")
finally:
    if change_config("captcha_enabled", "false")["code"] != 0:
        raise SystemExit("Captcha requirement could not be reset")
admin_login(new_password, require_change=False)
if change_config("captcha_type", "RANDOM")["code"] != 0:
    raise SystemExit("Could not restore RANDOM captcha mode")
print("All fresh deployment checks passed; RANDOM captcha mode restored")
