from flask import Flask, request, jsonify, render_template, Response, stream_with_context
import urllib.parse, json, urllib.request, urllib.error, re, base64, time, random, threading, os
from datetime import date, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

app = Flask(__name__)

CITIES = {
    "Paris": "/m/05qtj",
    "Le Cap": "/m/01yj2",
    "New York": "/m/02_286",
    "Tokyo": "/m/07dfk",
    "Sydney": "/m/06y57",
    "Dubai": "/m/01f08p",
    "Bangkok": "/m/05l64",
    "Singapour": "/m/06t2t",
    "Los Angeles": "/m/030qb3t",
    "Buenos Aires": "/m/01c8qr",
    "Nairobi": "/m/05qtj",
    "Johannesburg": "/m/0d05q4",
    "Bali": "/m/0164_c",
    "Montréal": "/m/0n2z",
    "Mexico": "/m/0cvk4",
}

API_URL = (
    "https://www.google.com/_/FlightsFrontendUi/data/"
    "travel.frontend.flights.FlightsFrontendService/GetCalendarGrid"
    "?hl=fr&gl=FR&soc-app=162&soc-platform=1&soc-device=1&rt=c"
)
HEADERS = {
    "content-type": "application/x-www-form-urlencoded;charset=UTF-8",
    "x-same-domain": "1",
    "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36",
    "x-goog-ext-259736195-jspb": '["fr","FR","EUR",1,null,[360],null,null,1,[]]',
    "referer": "https://www.google.com/travel/flights",
    "origin": "https://www.google.com",
}

MAX_WORKERS = 4
MAX_RETRIES = 4
BASE_DELAY  = 0.4
DEBUG = os.environ.get("FLEXFLIGHT_DEBUG") == "1"


class AdaptiveThrottle:
    def __init__(self):
        self._errors = 0
        self._lock = threading.Lock()

    def delay(self):
        with self._lock:
            base = BASE_DELAY + self._errors * 0.35
        return base + random.uniform(0, 0.25)

    def fail(self):
        with self._lock:
            self._errors = min(self._errors + 2, 20)

    def ok(self):
        with self._lock:
            self._errors = max(self._errors - 1, 0)


throttle = AdaptiveThrottle()


def fmt(d):
    return d.strftime("%Y-%m-%d")


def build_body(orig_id, dest_id, dep_start, ret_start):
    dep_end = dep_start + timedelta(6)
    ret_end = ret_start + timedelta(6)
    anchor_dep = fmt(dep_start + timedelta(3))
    anchor_ret = fmt(ret_start + timedelta(3))
    inner = [
        None,
        [
            None, None, 1, None, [], 1, [1, 0, 0, 0],
            None, None, None, None, None, None,
            [
                [[[[ orig_id, 5]]], [[[dest_id, 5]]], None, 0, None, None, anchor_dep, None, None, None, None, None, None, None, 3],
                [[[[dest_id, 5]]], [[[orig_id, 5]]], None, 0, None, None, anchor_ret, None, None, None, None, None, None, None, 3],
            ],
            None, None, None, 1,
        ],
        [fmt(dep_start), fmt(dep_end)],
        [fmt(ret_start), fmt(ret_end)],
    ]
    return ("f.req=" + urllib.parse.quote(json.dumps([None, json.dumps(inner)]))).encode()


def call_api_safe(orig_id, dest_id, dep_start, ret_start):
    pattern = r'\\"(\d{4}-\d{2}-\d{2})\\",\\"(\d{4}-\d{2}-\d{2})\\",\[\[null,(\d+)\]'
    for attempt in range(MAX_RETRIES):
        time.sleep(throttle.delay())
        req = urllib.request.Request(
            API_URL,
            data=build_body(orig_id, dest_id, dep_start, ret_start),
            headers=HEADERS,
        )
        try:
            resp = urllib.request.urlopen(req, timeout=20)
            text = resp.read().decode()
            results = [(m[0], m[1], int(m[2])) for m in re.findall(pattern, text)]
            if not results:
                # La réponse est arrivée (200) mais le regex n'a rien trouvé :
                # soit Google a changé le format de réponse, soit la requête a été
                # bloquée/redirigée (page de consentement, captcha, etc.).
                print(
                    f"[scraper] 0 résultat parsé pour {orig_id}->{dest_id} "
                    f"({fmt(dep_start)}/{fmt(ret_start)}), longueur réponse={len(text)}"
                )
                if DEBUG:
                    print("[scraper] début de la réponse brute :")
                    print(text[:1500])
            throttle.ok()
            return results
        except urllib.error.HTTPError as e:
            throttle.fail()
            if e.code in (429, 503, 500):
                wait = (2 ** attempt) + random.uniform(0, 1.5)
                print(f"HTTP {e.code} on attempt {attempt+1}, sleeping {wait:.1f}s")
                time.sleep(wait)
            else:
                print(f"HTTP {e.code}, giving up on this call")
                if DEBUG:
                    try:
                        print("[scraper] corps de l'erreur :", e.read().decode()[:1500])
                    except Exception:
                        pass
                return []
        except Exception as e:
            throttle.fail()
            print(f"Error on attempt {attempt+1}: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(1.5 * (attempt + 1))
    return []


def make_booking_link(dep_date, ret_date, orig_id, dest_id):
    def encode_place(place_id):
        pb = place_id.encode()
        return bytes([0x08, 0x03, 0x12, len(pb)]) + pb

    def encode_leg(date_str, o_id, d_id):
        db = date_str.encode()
        date_proto = bytes([0x12, len(db)]) + db
        op = encode_place(o_id)
        dp = encode_place(d_id)
        leg = date_proto + bytes([0x6A, len(op)]) + op + bytes([0x72, len(dp)]) + dp
        return bytes([0x1A, len(leg)]) + leg

    outbound = encode_leg(dep_date, orig_id, dest_id)
    inbound = encode_leg(ret_date, dest_id, orig_id)
    header = bytes([0x08, 0x1C, 0x10, 0x02])
    footer = bytes([
        0x40, 0x01, 0x48, 0x01, 0x70, 0x01,
        0x82, 0x01, 0x0B, 0x08,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01,
        0x98, 0x01, 0x01,
    ])
    proto = header + outbound + inbound + footer
    tfs = base64.urlsafe_b64encode(proto).decode().rstrip("=")
    return f"https://www.google.com/travel/flights/search?tfs={tfs}&hl=fr&gl=FR&curr=EUR"


@app.route("/")
def index():
    return render_template("index.html", cities=sorted(CITIES.keys()))


@app.route("/search", methods=["POST"])
def search():
    data = request.json
    orig_name = data.get("origin", "Paris")
    dest_name = data.get("dest", "Le Cap")
    try:
        period_start = date.fromisoformat(data["period_start"])
        period_end   = date.fromisoformat(data["period_end"])
        min_days = max(1,  int(data.get("min_days", 7)))
        max_days = min(90, int(data.get("max_days", 21)))
    except (KeyError, ValueError) as e:
        return jsonify({"error": f"Paramètre invalide : {e}"}), 400

    orig_id = CITIES.get(orig_name)
    dest_id = CITIES.get(dest_name)
    if not orig_id or not dest_id:
        return jsonify({"error": "Ville non trouvée"}), 400
    if period_end <= period_start:
        return jsonify({"error": "La date de fin doit être après la date de début"}), 400

    dep_starts = []
    d = period_start
    while d <= period_end:
        dep_starts.append(d)
        d += timedelta(7)

    ret_offsets = set()
    for o in range(0, max_days + 14, 7):
        if o + 6 >= min_days and o <= max_days:
            ret_offsets.add(max(o, 0))
    ret_offsets = sorted(ret_offsets)

    tasks = [(dep, dep + timedelta(offset)) for dep in dep_starts for offset in ret_offsets]
    total_tasks = len(tasks)

    def generate():
        all_prices = []
        completed = 0
        lock = threading.Lock()

        yield f"data: {json.dumps({'type': 'start', 'total': total_tasks})}\n\n"

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_map = {
                executor.submit(call_api_safe, orig_id, dest_id, dep, ret): (dep, ret)
                for dep, ret in tasks
            }
            for future in as_completed(future_map):
                results = future.result()
                with lock:
                    all_prices.extend(results)
                    completed += 1
                    pct = round(completed / total_tasks * 100)
                    found = len(all_prices)

                yield f"data: {json.dumps({'type': 'progress', 'completed': completed, 'total': total_tasks, 'pct': pct, 'found': found})}\n\n"

        # Filtrer, dédupliquer, trier
        seen = set()
        unique = []
        for dep_s, ret_s, price in sorted(all_prices, key=lambda x: x[2]):
            if (dep_s, ret_s) in seen:
                continue
            dur = (date.fromisoformat(ret_s) - date.fromisoformat(dep_s)).days
            if not (min_days <= dur <= max_days):
                continue
            seen.add((dep_s, ret_s))
            unique.append({
                "dep": dep_s,
                "ret": ret_s,
                "duration": dur,
                "price": price,
                "link": make_booking_link(dep_s, ret_s, orig_id, dest_id),
            })

        yield f"data: {json.dumps({'type': 'done', 'results': unique[:60], 'total': len(unique)})}\n\n"

    return Response(
        stream_with_context(generate()),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    app.run(debug=True, port=5001, threaded=True)
