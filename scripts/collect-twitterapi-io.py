#!/usr/bin/env python3
import http.client
import json
import os
import subprocess
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.utils import parsedate_to_datetime
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "config" / "sources.yaml"
RAW_ROOT = ROOT / "raw"
LOCAL_ENV = ROOT / ".env.local"


def load_local_env():
    if not LOCAL_ENV.exists():
        return
    for raw in LOCAL_ENV.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def fail(message, output_path=None):
    payload = {
        "schema_version": 1,
        "provider": "twitterapi.io",
        "status": "skipped",
        "reason": message,
        "accounts": [],
    }
    if output_path:
        output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def get_api_key():
    key = os.environ.get("TWITTERAPI_IO_KEY")
    if key:
        return key

    service = os.environ.get("TWITTERAPI_IO_KEYCHAIN_SERVICE", "twitterapi.io")
    account = os.environ.get("TWITTERAPI_IO_KEYCHAIN_ACCOUNT") or os.environ.get("USER")
    if not account:
        return None

    try:
        key = subprocess.check_output(
            ["security", "find-generic-password", "-a", account, "-s", service, "-w"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).decode("utf-8").strip()
        return key or None
    except Exception:
        return None


def parse_accounts():
    accounts = []
    in_accounts = False
    current = None
    for raw in SOURCES.read_text().splitlines():
        line = raw.rstrip()
        stripped = line.strip()
        if stripped == "x_accounts:":
            in_accounts = True
            continue
        if in_accounts and stripped and not raw.startswith(" ") and not raw.startswith("-"):
            break
        if not in_accounts:
            continue
        if stripped.startswith("- id:"):
            if current:
                accounts.append(current)
            current = {"id": stripped.split(":", 1)[1].strip()}
            continue
        if current and ":" in stripped:
            key, value = stripped.split(":", 1)
            value = value.strip()
            if value in ("true", "false"):
                value = value == "true"
            current[key] = value
    if current:
        accounts.append(current)
    return [a for a in accounts if a.get("enabled") is True and a.get("handle")]


def curl_json(url, api_key):
    cmd = [
        "curl",
        "-sS",
        "--max-time",
        "30",
        "--get",
        url,
        "--header",
        f"X-API-Key: {api_key}",
    ]
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=40,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError("curl timed out") from None

    text = proc.stdout.decode("utf-8", errors="replace")
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"curl failed with exit_code={proc.returncode}; stderr={stderr}") from None

    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid JSON response: {exc}") from None


def extract_tweets(data):
    if isinstance(data, dict):
        if isinstance(data.get("tweets"), list):
            return data["tweets"]
        nested = data.get("data")
        if isinstance(nested, dict) and isinstance(nested.get("tweets"), list):
            return nested["tweets"]
    return []


def response_status(data):
    if not isinstance(data, dict):
        return {}
    return {
        "status": data.get("status"),
        "message": data.get("message") or data.get("msg"),
        "has_more": data.get("has_next_page") or data.get("hasMore"),
    }


def classify_response(data):
    meta = response_status(data)
    message = (meta.get("message") or "").lower()
    if meta.get("status") == "success":
        return "ok"
    if "qps" in message or "rate" in message or "limit" in message:
        return "rate_limited"
    if meta.get("message"):
        return "failed"
    return "ok"


def parse_created_at(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        pass
    try:
        return parsedate_to_datetime(value)
    except Exception:
        return None


def get_last_tweets(handle, api_key):
    params = urllib.parse.urlencode({"userName": handle, "includeReplies": "false"})
    url = f"https://api.twitterapi.io/twitter/user/last_tweets?{params}"
    return curl_json(url, api_key)


def sorsa_tweet(post, handle):
    """Keep the fields consumed by topic scoring, the audit and official link discovery."""
    tweet_id = str(post.get("id") or "")
    if not tweet_id.isdigit():
        raise ValueError("Missing Sorsa post ID")
    username = (post.get("user") or {}).get("username") or handle.lstrip("@")
    links = [{"expanded_url": e["link"]} for e in post.get("entities") or []
             if e.get("type") == "url" and e.get("link")]
    return {
        "id": tweet_id, "url": f"https://x.com/{username}/status/{tweet_id}",
        "createdAt": post.get("created_at"), "text": post.get("full_text") or "",
        "isReply": bool(post.get("is_reply")), "retweeted_tweet": post.get("retweeted_status"),
        "retweetCount": post.get("retweet_count") or 0, "replyCount": post.get("reply_count") or 0,
        "likeCount": post.get("likes_count") or 0, "quoteCount": post.get("quote_count") or 0,
        "entities": {"urls": links},
    }


def get_sorsa_tweets(handle, api_key):
    """One metered page per enabled account. Never put the key in a process argument."""
    body = json.dumps({"username": handle.lstrip("@"), "type": "posts", "with_replies": False})
    conn = http.client.HTTPSConnection("api.sorsa.io", timeout=30)
    try:
        conn.request("POST", "/v3/user-tweets", body=body,
                     headers={"Content-Type": "application/json", "ApiKey": api_key})
        response = conn.getresponse()
        if response.status == 429:
            return {"message": "Sorsa rate limit reached", "tweets": []}
        if response.status != 200:
            raise RuntimeError(f"Sorsa returned HTTP {response.status}")
        data = json.load(response)
    except (OSError, http.client.HTTPException, ValueError) as exc:
        raise RuntimeError(f"Sorsa request failed ({type(exc).__name__})") from None
    finally:
        conn.close()
    if not isinstance(data, dict) or not isinstance(data.get("tweets"), list):
        raise ValueError("Invalid Sorsa timeline")
    return {"status": "success", "hasMore": bool(data.get("next_cursor")),
            "tweets": [sorsa_tweet(t, handle) for t in data["tweets"] if not t.get("is_reply")]}


def collect_account(account, api_key, since, fetch_page=get_last_tweets):
    handle = account["handle"]
    try:
        data = fetch_page(handle, api_key)
        tweets = extract_tweets(data)
        kept = []
        for tweet in tweets:
            created_dt = parse_created_at(tweet.get("createdAt"))
            keep = created_dt is None or created_dt >= since
            if keep:
                kept.append(tweet)
        status = classify_response(data)
        return {
            "account_id": account.get("id"),
            "name": account.get("name"),
            "handle": handle,
            "status": status,
            "response": response_status(data),
            "raw_count": len(tweets),
            "kept_count": len(kept),
            "tweets": kept,
        }
    except Exception as exc:
        return {
            "account_id": account.get("id"),
            "name": account.get("name"),
            "handle": handle,
            "status": "failed",
            "error": repr(exc),
            "tweets": [],
        }


def main():
    run_date = os.environ.get("RUN_DATE") or datetime.now().strftime("%Y-%m-%d")
    output_dir = RAW_ROOT / run_date
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "twitterapi-io-results.json"

    load_local_env()
    sorsa_key = os.environ.get("SORSA_API_KEY", "").strip()
    provider = "sorsa.io" if sorsa_key else "twitterapi.io"
    fetch_page = get_sorsa_tweets if sorsa_key else get_last_tweets
    api_key = sorsa_key or get_api_key()
    if not api_key:
        return fail("Set SORSA_API_KEY or TWITTERAPI_IO_KEY, or configure the existing Keychain fallback", output_path)

    now = datetime.now(timezone.utc)
    since = now - timedelta(hours=int(os.environ.get("TWITTERAPI_IO_WINDOW_HOURS", "36")))
    accounts = parse_accounts()
    request_interval = float(os.environ.get("TWITTERAPI_IO_REQUEST_INTERVAL_SECONDS", "0"))
    max_workers = max(1, int(os.environ.get("TWITTERAPI_IO_MAX_WORKERS", "5")))

    indexed_results = {}
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {}
        for index, account in enumerate(accounts):
            if index > 0 and request_interval > 0:
                time.sleep(request_interval)
            future = executor.submit(collect_account, account, api_key, since, fetch_page)
            futures[future] = index

        for future in as_completed(futures):
            indexed_results[futures[future]] = future.result()

    results = [indexed_results[index] for index in range(len(accounts))]

    payload = {
        "schema_version": 1,
        "provider": provider,
        "status": "ok",
        "collected_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "run_date": run_date,
        "window_hours": int(os.environ.get("TWITTERAPI_IO_WINDOW_HOURS", "36")),
        "request_interval_seconds": request_interval,
        "max_workers": max_workers,
        "endpoint": ("POST https://api.sorsa.io/v3/user-tweets" if sorsa_key
                     else "GET https://api.twitterapi.io/twitter/user/last_tweets"),
        "include_replies": False,
        "accounts": results,
    }
    output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    summary = {
        "schema_version": 1,
        "provider": provider,
        "status": payload["status"],
        "output": str(output_path.relative_to(ROOT.parent)),
        "accounts": [
            {
                "handle": item["handle"],
                "status": item["status"],
                "raw_count": item.get("raw_count", 0),
                "kept_count": item.get("kept_count", 0),
                "message": item.get("response", {}).get("message"),
            }
            for item in results
        ],
    }
    if os.environ.get("TWITTERAPI_IO_PRINT_FULL") == "1":
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
