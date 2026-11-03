"""
Upstox Authentication - Get access token
Credits: Data For Traders (https://www.youtube.com/watch?v=0XQCb4aSXDQ&list=PLtq1ftYrDPQbPcHdYLsbspmmD_uZox-OR&index=5)
Original Idea: https://www.youtube.com/@DataForTraders
"""
import os
import sys
import time
import json
import fcntl
from datetime import datetime, date
from typing import Optional, List
from urllib.parse import parse_qs, urlparse, quote
import requests
import pyotp
from playwright.sync_api import Playwright, sync_playwright
from dotenv import load_dotenv

# Load environment variables from .env file in the same directory as this script
dotenv_path = os.path.join(os.path.dirname(__file__), '.env')
load_dotenv(dotenv_path)

# Configuration constants from environment variables
API_KEY = os.getenv('UPSTOX_API_KEY')
SECRET_KEY = os.getenv('UPSTOX_SECRET_KEY')
RURL = os.getenv('UPSTOX_REDIRECT_URI', 'https://127.0.0.1:5000/')
TOTP_KEY = os.getenv('UPSTOX_TOTP_KEY')
MOBILE_NO = os.getenv('UPSTOX_MOBILE_NO')
PIN = os.getenv('UPSTOX_PIN')

if not all([API_KEY, SECRET_KEY, TOTP_KEY, MOBILE_NO, PIN]):
    print("❌ Error: Missing required environment variables.")
    print(f"Looked for .env at: {dotenv_path}")
    print("Please ensure UPSTOX_API_KEY, UPSTOX_SECRET_KEY, UPSTOX_TOTP_KEY, UPSTOX_MOBILE_NO, and UPSTOX_PIN are set.")
    sys.exit(1)

rurlEncode = quote(RURL, safe="")
AUTH_URL = f'https://api-v2.upstox.com/login/authorization/dialog?response_type=code&client_id={API_KEY}&redirect_uri={rurlEncode}'

LOCK_FILE = "/tmp/upstox_auth_v2.lock"
AUTH_WAIT_TIMEOUT = 180  # Wait up to 3 minutes for an active kick to produce a fresh token
AUTH_COOLDOWN_SEC = 180  # 3 minutes cooldown before re-kicking

KNOWN_TOKEN_PATHS = [
    os.path.join(os.path.dirname(__file__), 'access_token.json'),
    os.path.join(os.path.dirname(os.path.dirname(__file__)), 'access_token.json'),
    '/Users/prana/Desktop/open_source/Options_data_upstox/access_token.json'
]


def verify_token_api(token: str, timeout: float = 3.0) -> bool:
    """Verifies token validity against Upstox User Profile API."""
    if not token or len(token) < 20:
        return False
    try:
        url = "https://api.upstox.com/v2/user/profile"
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json"
        }
        res = requests.get(url, headers=headers, timeout=timeout)
        if res.status_code == 200:
            data = res.json()
            return data.get("status") == "success"
    except Exception:
        pass
    return False


def get_existing_token() -> Optional[str]:
    """Finds the most recent token from known paths."""
    best_token = None
    best_mtime = 0.0
    for p in KNOWN_TOKEN_PATHS:
        if os.path.exists(p):
            try:
                mtime = os.path.getmtime(p)
                with open(p, "r") as f:
                    data = json.load(f)
                    tok = data.get("access_token", "")
                    if tok and mtime > best_mtime:
                        best_mtime = mtime
                        best_token = tok
            except Exception:
                continue
    return best_token


def save_token_to_all_paths(access_token: str):
    """Synchronizes fresh token across web and Options_data_upstox directories."""
    for target in KNOWN_TOKEN_PATHS:
        try:
            target_dir = os.path.dirname(target)
            if not os.path.exists(target_dir):
                continue
            with open(target, 'w') as f:
                json.dump({'access_token': access_token}, f)
            try:
                os.chmod(target, 0o666)
            except Exception:
                pass
            print(f"💾 Fresh token saved to: {target}")
        except Exception as e:
            print(f"⚠️ Warning saving to {target}: {e}")

    # Record timestamp of last successful auth
    try:
        with open("/tmp/upstox_last_auth_success.json", "w") as f:
            json.dump({
                "timestamp": time.time(),
                "date": date.today().isoformat()
            }, f)
    except Exception:
        pass


def get_access_token(code):
    """Get access token from authorization code"""
    url = 'https://api-v2.upstox.com/login/authorization/token'
    headers = {
        'accept': 'application/json',
        'Api-Version': '2.0',
        'Content-Type': 'application/x-www-form-urlencoded'
    }
    
    data = {
        'code': code,
        'client_id': API_KEY,
        'client_secret': SECRET_KEY,
        'redirect_uri': RURL,
        'grant_type': 'authorization_code'
    }
    
    response = requests.post(url, headers=headers, data=data)
    return response.json()['access_token']


def run_auth(playwright: Playwright) -> str:
    """Handle authentication and get authorization code"""
    try:
        browser = playwright.chromium.launch(headless=True)
    except Exception:
        browser = playwright.chromium.launch(headless=True, channel="chrome")
    context = browser.new_context()
    page = context.new_page()
    
    with page.expect_request(f"*{RURL}?code*") as request:
        page.goto(AUTH_URL)
        page.locator("#mobileNum").click()
        page.locator("#mobileNum").fill(MOBILE_NO)
        page.get_by_role("button", name="Get OTP").click()
        page.locator("#otpNum").click()
        otp = pyotp.TOTP(TOTP_KEY).now()
        page.locator("#otpNum").fill(otp)
        page.get_by_role("button", name="Continue").click()
        page.get_by_label("Enter 6-digit PIN").click()
        page.get_by_label("Enter 6-digit PIN").fill(PIN)
        page.get_by_role("button", name="Continue").click()
        page.wait_for_load_state()
        url = request.value.url
        print(f"Redirect URL with code: {url}")
        parsed = urlparse(url)
        code = parse_qs(parsed.query)['code'][0]
    
    context.close()
    browser.close()
    return code


def main():
    """Main entry point - mutex guarded, rate limited, and de-duplicated with backoff."""
    # 1. Quick check: Is existing token already active and valid right now?
    existing_token = get_existing_token()
    if existing_token and verify_token_api(existing_token):
        print("🪙 Fresh valid access token already active (verified via Upstox API). No need to re-kick the token.")
        save_token_to_all_paths(existing_token)
        return existing_token

    # 2. Concurrency Lock & 2nd Kick Delay:
    # If another auth process is already running (Kick 1), Kick 2 waits a few minutes
    # so it can see the fresh token generated by Kick 1 without triggering a duplicate OTP.
    lock_fd = None
    try:
        lock_fd = open(LOCK_FILE, "w")
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (IOError, BlockingIOError):
        # Lock is held by another process!
        print(f"⏳ Another authentication process is in progress (Kick 1). Waiting a few minutes ({AUTH_WAIT_TIMEOUT}s) to see the fresh token...")
        start_t = time.time()
        while time.time() - start_t < AUTH_WAIT_TIMEOUT:
            time.sleep(3.0)
            candidate_token = get_existing_token()
            if candidate_token and verify_token_api(candidate_token):
                print("✅ Fresh token detected from primary auth kick! No need to re-kick the token.")
                save_token_to_all_paths(candidate_token)
                if lock_fd:
                    try:
                        lock_fd.close()
                    except Exception:
                        pass
                return candidate_token
            # Try to acquire lock non-blocking in case Kick 1 finished
            try:
                if lock_fd is None or lock_fd.closed:
                    lock_fd = open(LOCK_FILE, "w")
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                # If we got the lock, check token one more time
                candidate_token = get_existing_token()
                if candidate_token and verify_token_api(candidate_token):
                    print("✅ Primary auth completed with fresh token! No need to re-kick the token.")
                    save_token_to_all_paths(candidate_token)
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                        lock_fd.close()
                    except Exception:
                        pass
                    return candidate_token
                # Still not valid, but now we hold the lock, so break wait loop and proceed
                break
            except (IOError, BlockingIOError):
                continue

    try:
        # We hold the lock now.
        # Re-check candidate token once more before launching browser
        candidate_token = get_existing_token()
        if candidate_token and verify_token_api(candidate_token):
            print("🪙 Fresh valid token detected. No need to re-kick the token.")
            save_token_to_all_paths(candidate_token)
            return candidate_token

        # Check cooldown to prevent rapid fire within 3 minutes
        try:
            if os.path.exists("/tmp/upstox_last_auth_success.json"):
                with open("/tmp/upstox_last_auth_success.json", "r") as f:
                    meta = json.load(f)
                    elapsed = time.time() - float(meta.get("timestamp", 0))
                    if elapsed < 60:
                        print(f"⏳ Auth completed {elapsed:.1f}s ago. Waiting 10s for propagation before re-kick...")
                        time.sleep(10.0)
                        candidate_token = get_existing_token()
                        if candidate_token and verify_token_api(candidate_token):
                            print("✅ Token valid after brief delay. No need to re-kick.")
                            return candidate_token
        except Exception:
            pass

        print("🔐 Starting Upstox authentication via Playwright...")
        with sync_playwright() as playwright:
            code = run_auth(playwright)

        access_token = get_access_token(code)
        print("✅ Access Token obtained successfully.")

        save_token_to_all_paths(access_token)
        return access_token

    finally:
        if lock_fd:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                lock_fd.close()
            except Exception:
                pass


if __name__ == "__main__":
    main()
