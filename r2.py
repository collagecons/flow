#!/usr/bin/env python3
# ==========================================================================
#  CLOUDFLARE R2 COPY OF THE RECORDED DATA
#  A separate program. app.py does not import it, call it or wait for it.
#
#    python r2.py live   runs beside the recorder: reads the SQL files the recorder
#                        writes in out/ and refreshes today's files in R2
#    python r2.py full   after close: rebuilds finished days from Hugging Face and
#                        repairs days that were missed (R2_DATE = date | all | empty)
#
#  It only READS out/ and Hugging Face. No Angel login. Off unless R2_* are set.
#
#  days/<date>/<INDEX>/spot | futures | option-<expiry> .json.gz
#  days/<date>/stocks/<SYMBOL>.json.gz    days/<date>/constituents.json    index.json
# ==========================================================================
import os, sys, re, json, gzip, time, glob, tempfile
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def env(name, default=""):
    return (os.getenv(name) or default).strip()


def now_ist():
    return datetime.now(IST)


def log(msg):
    print(f"[{now_ist():%H:%M:%S}] R2: {msg}", flush=True)


HF_TOKEN = env("HF_TOKEN")
HF_REPO_ID = env("HF_REPO_ID")
R2_ACCOUNT_ID = env("R2_ACCOUNT_ID")
R2_ACCESS_KEY_ID = env("R2_ACCESS_KEY_ID")
R2_SECRET_ACCESS_KEY = env("R2_SECRET_ACCESS_KEY")
R2_BUCKET = env("R2_BUCKET")
STOP_FILE = env("R2_STOP_FILE", "/tmp/r2.stop")
OUT_DIR = env("OUT_DIR", "out")
MAX_GB = 9.0                      # above this the oldest days are removed from R2 ...
TRIM_GB = 8.5                     # ... until it is down to this
HEAL_DAYS = 7                     # "full" also repairs unfinished days among the last N
POLL = 20                         # live: seconds between looks at out/
FIRST_MINUTE, LAST_MINUTE = 9 * 60 + 14, 15 * 60 + 46
INDEX_ROOTS = ("NIFTY", "BANKNIFTY", "SENSEX")
SQL_ROW = re.compile(
    r"^INSERT INTO public\.history_buckets_fyers \(root, exchange, expiry, minute, data\) VALUES "
    r"\('((?:[^']|'')*)', '((?:[^']|'')*)', '((?:[^']|'')*)', '([^']*)', '(.*)'::jsonb\) ON CONFLICT ")


def mm(minute):
    return f"{minute // 60:02d}:{minute % 60:02d}"


def today():
    return now_ist().strftime("%Y-%m-%d")


def closed(date):
    """True once nothing more will be recorded for this date."""
    n = now_ist()
    return date < today() or (date == today() and n.hour * 60 + n.minute >= LAST_MINUTE)


def retry(fn, n=4, wait=20):
    for i in range(n):
        try:
            return fn()
        except Exception as e:
            if i == n - 1:
                raise
            log(f"retry {i + 1}/{n - 1} after: {str(e)[:120]}")
            time.sleep(wait)


# ---------------------------------------------------------------- R2 (S3 API)
def r2_client():
    import boto3
    from botocore.config import Config
    url = R2_ACCOUNT_ID if R2_ACCOUNT_ID.startswith("http") else f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
    return boto3.client("s3", endpoint_url=url, region_name="auto", aws_access_key_id=R2_ACCESS_KEY_ID,
                        aws_secret_access_key=R2_SECRET_ACCESS_KEY,
                        config=Config(retries={"max_attempts": 4, "mode": "standard"}, connect_timeout=10, read_timeout=60,
                                      request_checksum_calculation="when_required",
                                      response_checksum_validation="when_required"))


def r2_list(s3, prefix=""):
    found = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=R2_BUCKET, Prefix=prefix):
        for o in page.get("Contents") or []:
            found[o["Key"]] = o["Size"]
    return found


def r2_get(s3, key):
    """Bytes of an object, or None if it does not exist."""
    try:
        return s3.get_object(Bucket=R2_BUCKET, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return None


def r2_put(s3, key, data):
    kind = "application/gzip" if key.endswith(".gz") else "application/json"
    s3.put_object(Bucket=R2_BUCKET, Key=key, Body=data, ContentType=kind)


def r2_delete(s3, keys):
    keys = list(keys)
    for i in range(0, len(keys), 1000):
        res = s3.delete_objects(Bucket=R2_BUCKET, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})
        if res.get("Errors"):
            raise RuntimeError(f"delete failed: {str(res['Errors'][:2])[:200]}")


def r2_index(s3, date):
    raw = r2_get(s3, f"days/{date}/index.json")
    return json.loads(raw) if raw else None


def index_minutes(index):
    """The set of minutes an index.json says it holds."""
    if not index or not index.get("last_minute"):
        return set()
    last = int(index["last_minute"][:2]) * 60 + int(index["last_minute"][3:])
    return {mm(t) for t in range(FIRST_MINUTE, last + 1)} - set(index.get("missing_minutes") or [])


# ---------------------------------------------------------------- Hugging Face (read only)
def hf_api():
    from huggingface_hub import HfApi
    return HfApi(token=HF_TOKEN or None)


def hf_tree(api, path, recursive=False):
    from huggingface_hub.utils import EntryNotFoundError
    try:
        return list(api.list_repo_tree(HF_REPO_ID, path_in_repo=path, recursive=recursive, repo_type="dataset"))
    except EntryNotFoundError:
        return []


def hf_day_listing(api, date):
    return {f.path: f.size for f in hf_tree(api, f"data/{date}", True) if f.path.endswith((".sql", ".sql.gz"))}


def hf_dates(api):
    names = (e.path.split("/")[-1] for e in hf_tree(api, "data"))
    return sorted(d for d in names if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d))


def hf_exists(api, path):
    return api.file_exists(repo_id=HF_REPO_ID, filename=path, repo_type="dataset")


def hf_download(patterns, folder):
    """Many files in one call; waits out Hugging Face rate limits and resumes by itself."""
    from huggingface_hub import snapshot_download
    snapshot_download(HF_REPO_ID, repo_type="dataset", token=HF_TOKEN or None,
                      allow_patterns=patterns, local_dir=folder, max_workers=8)


# ---------------------------------------------------------------- a day in memory
def day_file_name(root, expiry):
    if root not in INDEX_ROOTS:
        return f"stocks/{root}.json.gz"
    if expiry == "Index Spot":
        return f"{root}/spot.json.gz"
    if expiry.startswith("Index Fut"):
        return f"{root}/futures.json.gz"
    return f"{root}/{expiry.replace('Option ', 'option-').replace(' ', '-')}.json.gz"


class Day:
    def __init__(self, date):
        self.date = date
        self.files = {}            # file name -> {(root, exchange, expiry): {"HH:MM": data-json-text}}
        self.read = set()          # SQL files already taken in, as "wsN/HHMM-HHMM.sql"
        self.minutes = set()
        self.meta = {}             # file name -> {"bytes", "minutes"} for what is in R2
        self.dirty = set()         # file names that R2 does not have the latest of

    def add(self, key, minute, data, replace=True):
        name = day_file_name(key[0], key[2])
        rows = self.files.setdefault(name, {}).setdefault(key, {})
        if not replace and minute in rows:
            return
        rows[minute] = data
        self.minutes.add(minute)
        self.dirty.add(name)

    def add_sql(self, path):
        """Takes in one SQL file. False (and nothing taken) if it is not completely written."""
        tag = "/".join(path.replace(os.sep, "/").split("/")[-2:])
        if tag in self.read:
            return True
        try:
            with (gzip.open if path.endswith(".gz") else open)(path, "rt", encoding="utf-8") as f:
                text = f.read()
        except (EOFError, OSError, UnicodeDecodeError):
            return False
        head = re.match(r"-- ws=\d+ date=\S+ minutes=\S+ rows=(\d+)\n", text)
        if not head or not text.endswith("\n"):
            return False
        rows, plain = [], lambda v: v.replace("''", "'")
        for line in text.split("\n"):
            if line.startswith("INSERT "):
                m = SQL_ROW.match(line)
                if not m or m.group(4)[:10] != self.date:
                    return False
                rows.append(((plain(m.group(1)), plain(m.group(2)), plain(m.group(3))), m.group(4)[11:16], plain(m.group(5))))
        if len(rows) != int(head.group(1)):
            return False
        for row in rows:
            self.add(*row)
        self.read.add(tag)
        return True

    def add_saved(self, raw):
        """Takes minutes from a day file already in R2, without replacing anything."""
        doc = json.loads(gzip.decompress(raw))
        for b in doc["buckets"]:
            for t, data in b["minutes"].items():
                self.add((doc["root"], b["exchange"], b["expiry"]), t, json.dumps(data, separators=(",", ":")), False)

    def build(self, name):
        parts, minutes, buckets = [], set(), self.files[name]
        for key in sorted(buckets):
            rows = buckets[key]
            minutes |= set(rows)
            body = ",".join(f"{json.dumps(t)}:{rows[t]}" for t in sorted(rows))
            parts.append(f'{{"exchange":{json.dumps(key[1])},"expiry":{json.dumps(key[2])},"minutes":{{{body}}}}}')
        root = next(iter(buckets))[0]
        text = f'{{"date":{json.dumps(self.date)},"root":{json.dumps(root)},"buckets":[{",".join(parts)}]}}'
        return gzip.compress(text.encode("utf-8"), 5, mtime=0), len(minutes)

    def gaps(self):
        """Minutes missing between the open and the newest minute held."""
        if not self.minutes:
            return []
        last = max(self.minutes)
        return [mm(t) for t in range(FIRST_MINUTE, LAST_MINUTE + 1) if mm(t) <= last and mm(t) not in self.minutes]

    def upload(self, s3, complete, weights=None):
        """Sends what changed, then index.json. What fails stays marked and is sent next time."""
        prefix = f"days/{self.date}/"
        for name in sorted(self.dirty):
            data, count = self.build(name)
            r2_put(s3, prefix + name, data)
            self.meta[name] = {"file": name, "bytes": len(data), "minutes": count}
            self.dirty.discard(name)
        if weights:
            r2_put(s3, prefix + "constituents.json", weights)
        index = {"date": self.date, "complete": complete, "updated": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
                 "minutes": len(self.minutes), "last_minute": max(self.minutes), "missing_minutes": self.gaps(),
                 "files": [self.meta[n] for n in sorted(self.meta)]}
        r2_put(s3, prefix + "index.json", json.dumps(index).encode())


# ---------------------------------------------------------------- live
class Live:
    def __init__(self):
        self.date = today()
        self.day = Day(self.date)
        self.s3 = None
        self.api = None
        self.healed_at = 0.0
        self.weights = None
        self.weights_sent = False
        self.remote = None         # minutes R2 already had when this process started

    def take_local(self):
        for path in sorted(glob.glob(os.path.join(OUT_DIR, "data", self.date, "ws*", "*.sql*"))):
            self.day.add_sql(path)          # one not fully written yet is taken on the next look

    def heal_from_hf(self):
        """Fills what this machine does not have (the morning, or a restart) from Hugging Face."""
        if not HF_REPO_ID or not self.day.gaps() or time.time() - self.healed_at < 240:
            return
        self.healed_at = time.time()
        self.api = self.api or hf_api()
        missing = [p for p in hf_day_listing(self.api, self.date) if "/".join(p.split("/")[-2:]) not in self.day.read]
        if not missing:
            return
        with tempfile.TemporaryDirectory() as folder:
            hf_download(missing, folder)
            for p in sorted(missing):
                local = os.path.join(folder, p)
                if os.path.isfile(local):
                    self.day.add_sql(local)
        log(f"took {len(missing)} earlier file(s) from Hugging Face")

    def get_weights(self):
        if self.weights or not HF_REPO_ID:
            return
        self.api = self.api or hf_api()
        path = f"constituents/{self.date}.json"
        if not hf_exists(self.api, path):
            return
        with tempfile.TemporaryDirectory() as folder:
            hf_download([path], folder)
            with open(os.path.join(folder, path), "rb") as f:
                self.weights = f.read()

    def cycle(self):
        self.take_local()
        if len(self.day.minutes) < 2:       # nothing yet, or a holiday (it leaves a single minute)
            return
        for step in (self.heal_from_hf, self.get_weights):
            try:
                step()
            except Exception as e:
                log(f"Hugging Face read failed, will try again: {str(e)[:120]}")
        if not self.day.dirty and (self.weights_sent or not self.weights):
            return
        self.s3 = self.s3 or r2_client()
        if self.remote is None:
            self.remote = index_minutes(r2_index(self.s3, self.date))
        if not self.remote <= self.day.minutes:
            log(f"waiting: R2 holds {len(self.remote - self.day.minutes)} minute(s) not read here yet")
            return                          # never replace a fuller copy with a smaller one
        n = len(self.day.dirty)
        self.day.upload(self.s3, False, self.weights)
        self.weights_sent = bool(self.weights)
        self.remote = set(self.day.minutes)
        log(f"live copy up to {max(self.day.minutes)} ({n} file(s))")


def live():
    state, started = Live(), time.time()
    log(f"live copy started for {state.date}")
    while True:
        stopping = os.path.exists(STOP_FILE)
        try:
            state.cycle()
        except Exception as e:
            log(f"problem, will try again: {type(e).__name__}: {str(e)[:200]}")
        if stopping or time.time() - started > 6 * 3600:
            break
        time.sleep(POLL)
    log("live copy finished")


# ---------------------------------------------------------------- full day, from Hugging Face
def publish_day(s3, api, date):
    prefix = f"days/{date}/"
    if hf_exists(api, f"_handoff/{date}.holiday"):
        r2_delete(s3, r2_list(s3, prefix))
        log(f"{date} was a holiday")
        return False
    listing = retry(lambda: hf_day_listing(api, date))
    if not listing:
        log(f"{date}: nothing in Hugging Face")
        return False
    day = Day(date)
    with tempfile.TemporaryDirectory() as folder:
        log(f"{date}: downloading {len(listing)} files ({sum(listing.values()) / 1e6:.0f} MB)")
        patterns = [f"data/{date}/*"]
        if hf_exists(api, f"constituents/{date}.json"):
            patterns.append(f"constituents/{date}.json")
        retry(lambda: hf_download(patterns, folder), n=5, wait=60)
        for path, size in sorted(listing.items(), key=lambda kv: (kv[0].split("/")[-1], kv[0])):
            local = os.path.join(folder, path)
            if not os.path.isfile(local) or os.path.getsize(local) != size or not day.add_sql(local):
                raise RuntimeError(f"{path} is incomplete or unreadable; nothing changed in R2")
        weights = None
        if os.path.isfile(os.path.join(folder, "constituents", f"{date}.json")):
            with open(os.path.join(folder, "constituents", f"{date}.json"), "rb") as f:
                weights = f.read()
    if len(day.minutes) < 2:
        log(f"{date}: only {len(day.minutes)} minute(s), skipped")
        return False
    # minutes the live copy has and Hugging Face does not (a failed HF upload) are kept
    extra = index_minutes(r2_index(s3, date)) - day.minutes
    if extra:
        for key in r2_list(s3, prefix):
            if key.endswith(".json.gz"):
                day.add_saved(r2_get(s3, key))
        log(f"{date}: kept {len(extra)} minute(s) that are in R2 but not in Hugging Face")
    day.upload(s3, closed(date), weights)
    stored = r2_list(s3, prefix)
    wrong = [n for n, m in day.meta.items() if stored.get(prefix + n) != m["bytes"]]
    if wrong:
        raise RuntimeError(f"check failed for {len(wrong)} file(s), e.g. {wrong[0]}")
    keep = {prefix + n for n in day.meta} | {prefix + "index.json", prefix + "constituents.json"}
    r2_delete(s3, set(stored) - keep)
    gaps = day.gaps()
    log(f"{date}: saved {len(day.meta)} files, {sum(m['bytes'] for m in day.meta.values()) / 1e6:.0f} MB, "
        f"{len(day.minutes)} minutes" + (f" | {len(gaps)} missing, first {gaps[0]}" if gaps else ""))
    return True


def trim(s3, api, just_saved):
    """Keeps the bucket under MAX_GB: whole days, oldest first, and only if Hugging Face still has them."""
    everything = r2_list(s3)
    total = sum(everything.values())
    log(f"{total / 1e9:.2f} GB used (limit {MAX_GB:g} GB)")
    if total <= MAX_GB * 1e9:
        return
    days = {}
    for key, size in everything.items():
        m = re.match(r"days/(\d{4}-\d{2}-\d{2})/", key)
        if m:
            days.setdefault(m.group(1), {})[key] = size
    for date in sorted(days):
        if total <= TRIM_GB * 1e9:
            break
        if date == just_saved:
            continue
        if not hf_day_listing(api, date):
            log(f"WARNING {date} is not in Hugging Face, so it is kept in R2")
            continue
        r2_delete(s3, days[date])
        total -= sum(days[date].values())
        log(f"removed {date} to free space")


def full(which=""):
    """which: a date, "all", or "" = today plus any recent day that was never finished."""
    if not HF_REPO_ID:
        log("HF_REPO_ID is not set")
        return 1
    s3, api = r2_client(), hf_api()
    if which and which.lower() != "all":
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", which):
            log('the date must be YYYY-MM-DD or "all"')
            return 1
        dates = [which]
    else:
        dates = retry(lambda: hf_dates(api))
        if which:
            dates = [d for d in dates if d != today() or closed(d)]
        else:
            def unfinished(d):
                try:
                    return d == today() or not (r2_index(s3, d) or {}).get("complete")
                except Exception:
                    return True
            dates = [d for d in dates[-HEAL_DAYS:] if unfinished(d)]
    failed = []
    for date in dates:
        for attempt in (1, 2, 3):
            try:
                if publish_day(s3, api, date):
                    trim(s3, api, date)
                break
            except Exception as e:
                log(f"{date} attempt {attempt}/3 failed: {type(e).__name__}: {str(e)[:250]}")
                if attempt < 3:
                    time.sleep(int(env("R2_RETRY_WAIT", "60")) * attempt)
        else:
            failed.append(date)
    if failed:
        log(f"FAILED for {', '.join(failed)}. The recording in Hugging Face is not affected; "
            "the next run repairs it, or run the r2-publish workflow.")
        return 1
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode not in ("live", "full"):
        sys.exit("use: python r2.py live | full")
    if not all((R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET)):
        log("R2 secrets are not set, so there is nothing to do")
        sys.exit(0)
    if mode == "live":
        live()
    else:
        sys.exit(full(env("R2_DATE")))
