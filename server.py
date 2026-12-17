import http.server
import json
import os
import queue
import socket
import socketserver
import threading
import time
import random
from datetime import datetime

PORT = int(os.environ.get("PORT", 3000))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_FILE = os.path.join(DATA_DIR, "db.json")
PUBLIC_HTML = os.path.join(BASE_DIR, "public", "index.html")

DEFAULT_MENU = [
    {"id": "m1", "stock": 40, "name": "Ayran", "category": "Soğuk İçecekler", "price": 25, "available": True},
    {"id": "m2", "stock": 30, "name": "Sade Soda", "category": "Soğuk İçecekler", "price": 25, "available": True},
    {"id": "m3", "stock": 30, "name": "Limonlu Soda", "category": "Soğuk İçecekler", "price": 30, "available": True},
    {"id": "m4", "stock": 24, "name": "Gazoz", "category": "Soğuk İçecekler", "price": 40, "available": True},
    {"id": "m5", "stock": 24, "name": "Le Cola / Fanta", "category": "Soğuk İçecekler", "price": 50, "available": True},
    {"id": "m6", "stock": 60, "name": "Su", "category": "Soğuk İçecekler", "price": 15, "available": True},
    {"id": "m7", "stock": 150, "name": "Çay", "category": "Sıcak İçecekler", "price": 15, "available": True},
    {"id": "m8", "stock": 50, "name": "Türk Kahvesi", "category": "Sıcak İçecekler", "price": 40, "available": True},
    {"id": "m9", "stock": 50, "name": "Nescafe", "category": "Sıcak İçecekler", "price": 40, "available": True},
    {"id": "m10", "stock": 40, "name": "Karadut", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m11", "stock": 40, "name": "Kuşburnu", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m12", "stock": 40, "name": "Nane Limon", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m13", "stock": 40, "name": "Elma", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m14", "stock": 40, "name": "Oralet", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m15", "stock": 40, "name": "Kakao", "category": "Sıcak İçecekler", "price": 20, "available": True},
    {"id": "m16", "stock": 20, "name": "Pilav Üstü Tavuk Döner", "category": "Yemekler", "price": 150, "available": True},
    {"id": "m17", "stock": 25, "name": "Yarım Tavuk Ekmek + Ayran", "category": "Tostlar ve Ekmek Arası", "price": 150, "available": True},
    {"id": "m18", "stock": 15, "name": "Tam Tavuk Döner + Ayran", "category": "Tostlar ve Ekmek Arası", "price": 250, "available": True},
    {"id": "m19", "stock": 20, "name": "Yarım Köfte Ekmek + Ayran", "category": "Tostlar ve Ekmek Arası", "price": 200, "available": True},
    {"id": "m20", "stock": 12, "name": "Tam Köfte Ekmek + Ayran", "category": "Tostlar ve Ekmek Arası", "price": 300, "available": True},
    {"id": "m21", "stock": 25, "name": "Kaşarlı Tost", "category": "Tostlar ve Ekmek Arası", "price": 100, "available": True},
    {"id": "m22", "stock": 25, "name": "Sucuklu Tost", "category": "Tostlar ve Ekmek Arası", "price": 100, "available": True},
    {"id": "m23", "stock": 20, "name": "Kaşarlı Sucuklu Tost", "category": "Tostlar ve Ekmek Arası", "price": 150, "available": True},
    {"id": "m24", "stock": 20, "name": "Yarım Sucuk Ekmek", "category": "Tostlar ve Ekmek Arası", "price": 150, "available": True},
    {"id": "m25", "stock": 12, "name": "Tam Sucuk Ekmek", "category": "Tostlar ve Ekmek Arası", "price": 250, "available": True},
]


def load_db():
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(DB_FILE):
        try:
            with open(DB_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    initial = {
        "businessName": "Kuzey Ege Aile Çay Bahçesi",
        "menu": [dict(x) for x in DEFAULT_MENU],
        "tables": [{"id": f"t{i}", "number": i, "name": f"Masa {i}", "items": []} for i in range(1, 21)],
        "closedBills": [],
        "dailyReports": [],
        "closeTime": "00:00",
        "autoCloseEnabled": True,
        "lastClosedDate": "",
    }
    with open(DB_FILE, "w", encoding="utf-8") as f:
        json.dump(initial, f, ensure_ascii=False, indent=2)
    return initial


db_lock = threading.Lock()
db = load_db()
clients_lock = threading.Lock()
sse_queues = set()


def get_lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "localhost"


def save_and_broadcast():
    with open(DB_FILE, "w", encoding="utf-8") as f:
        json.dump(db, f, ensure_ascii=False, indent=2)
    payload = f"event: state\ndata: {json.dumps(db, ensure_ascii=False)}\n\n"
    with clients_lock:
        dead = []
        for q in sse_queues:
            try:
                q.put_nowait(payload)
            except Exception:
                dead.append(q)
        for q in dead:
            sse_queues.discard(q)


def apply_action(action):
    t = action.get("type")
    p = action.get("payload") or {}
    now = int(time.time() * 1000)

    with db_lock:
        if t == "add_table":
            n = len(db["tables"]) + 1
            db["tables"].append({"id": f"t{now}", "number": n, "name": f"Masa {n}", "items": []})
        elif t == "add_waiter_item":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            m = next((x for x in db["menu"] if x["id"] == p.get("menuId")), None)
            if table and m and m.get("available"):
                ex = next((i for i in table["items"] if i["menuId"] == m["id"] and i["status"] == "draft" and not i.get("note")), None)
                if ex:
                    ex["qty"] += 1
                else:
                    table["items"].append({
                        "uid": f"oi_{now}_{random.randint(100,999)}",
                        "menuId": m["id"], "name": m["name"], "price": m["price"],
                        "qty": 1, "note": "", "status": "draft", "source": "Garson"
                    })
        elif t == "inc_item":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                it = next((i for i in table["items"] if i["uid"] == p.get("uid")), None)
                if it:
                    it["qty"] += 1
        elif t == "dec_item":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                for idx, it in enumerate(table["items"]):
                    if it["uid"] == p.get("uid"):
                        if it["qty"] > 1:
                            it["qty"] -= 1
                        else:
                            table["items"].pop(idx)
                        break
        elif t == "set_item_note":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                it = next((i for i in table["items"] if i["uid"] == p.get("uid")), None)
                if it:
                    it["note"] = str(p.get("note", "")).strip()
        elif t == "send_to_kitchen":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                for it in table["items"]:
                    if it["status"] == "draft":
                        m = next((x for x in db["menu"] if x["id"] == it.get("menuId")), None)
                        if m and isinstance(m.get("stock"), (int, float)):
                            m["stock"] = max(0, int(m["stock"]) - int(it.get("qty", 1)))
                            m["available"] = m["stock"] > 0
                        it["status"] = "pending"
                        it["sentAt"] = now
        elif t == "place_qr_order":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table and isinstance(p.get("cart"), list):
                for idx, c in enumerate(p["cart"]):
                    m = next((x for x in db["menu"] if x["id"] == c.get("menuId")), None)
                    if m and m.get("available") and c.get("qty", 0) > 0:
                        req_qty = int(c["qty"])
                        allowed = min(req_qty, int(m["stock"])) if isinstance(m.get("stock"), (int, float)) else req_qty
                        if allowed > 0:
                            if isinstance(m.get("stock"), (int, float)):
                                m["stock"] = max(0, int(m["stock"]) - allowed)
                                m["available"] = m["stock"] > 0
                            table["items"].append({
                                "uid": f"qr_{now}_{idx}_{random.randint(100,999)}",
                                "menuId": m["id"], "name": m["name"], "price": m["price"],
                                "qty": allowed,
                                "note": str(p.get("note", "")).strip() if idx == 0 else "",
                                "status": "pending", "source": "QR", "sentAt": now
                            })
        elif t == "serve_item":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                it = next((i for i in table["items"] if i["uid"] == p.get("uid")), None)
                if it:
                    it["status"] = "served"
        elif t == "kitchen_item_status":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                it = next((i for i in table["items"] if i["uid"] == p.get("uid")), None)
                if it:
                    it["status"] = p.get("status")
        elif t == "kitchen_table_status":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table:
                st = p.get("status")
                for it in table["items"]:
                    if st == "ready" and it["status"] in ("pending", "preparing"):
                        it["status"] = "ready"
                    elif st == "served" and it["status"] == "ready":
                        it["status"] = "served"
        elif t == "close_bill":
            table = next((x for x in db["tables"] if x["id"] == p.get("tableId")), None)
            if table and table["items"]:
                total = sum(i["price"] * i["qty"] for i in table["items"])
                cnt = sum(i["qty"] for i in table["items"])
                db["closedBills"].append({
                    "id": f"b_{now}",
                    "tableName": table["name"],
                    "total": total,
                    "itemCount": cnt,
                    "method": p.get("method", "Nakit"),
                    "time": datetime.now().strftime("%H:%M")
                })
                table["items"] = []
        elif t == "save_menu_item":
            st_val = max(0, int(p.get("stock") or 0))
            if p.get("id"):
                m = next((x for x in db["menu"] if x["id"] == p["id"]), None)
                if m:
                    m["name"] = p.get("name")
                    m["category"] = p.get("category")
                    m["price"] = float(p.get("price") or 0)
                    m["stock"] = st_val
                    m["available"] = st_val > 0
            else:
                db["menu"].append({
                    "id": f"m_{now}",
                    "name": p.get("name"),
                    "category": p.get("category") or "Genel",
                    "price": float(p.get("price") or 0),
                    "stock": st_val,
                    "available": st_val > 0
                })
        elif t == "adjust_stock":
            m = next((x for x in db["menu"] if x["id"] == p.get("id")), None)
            if m:
                nxt = max(0, int(m.get("stock") or 0) + int(p.get("delta") or 0))
                m["stock"] = nxt
                m["available"] = nxt > 0
        elif t == "toggle_menu_item":
            m = next((x for x in db["menu"] if x["id"] == p.get("id")), None)
            if m:
                m["available"] = not m["available"]
                if m["available"] and int(m.get("stock") or 0) <= 0:
                    m["stock"] = 10
                if not m["available"]:
                    m["stock"] = 0
        elif t == "delete_menu_item":
            db["menu"] = [x for x in db["menu"] if x["id"] != p.get("id")]
        elif t == "reset_menu":
            db["menu"] = [dict(x) for x in DEFAULT_MENU]
        elif t == "set_business_name":
            db["businessName"] = str(p.get("name", ""))
        elif t == "reset_day":
            bills = db.get("closedBills") or []
            if bills:
                tot = sum(float(b.get("total") or 0) for b in bills)
                csh = sum(float(b.get("total") or 0) for b in bills if b.get("method") == "Nakit")
                crd = sum(float(b.get("total") or 0) for b in bills if b.get("method") == "Kart")
                db.setdefault("dailyReports", []).append({
                    "id": f"dr_{now}",
                    "date": datetime.now().strftime("%d.%m.%Y"),
                    "closedAt": datetime.now().strftime("%H:%M"),
                    "mode": "Manuel",
                    "billCount": len(bills),
                    "total": tot,
                    "cash": csh,
                    "card": crd,
                })
            db["closedBills"] = []
            db["lastClosedDate"] = datetime.now().strftime("%Y-%m-%d")
        elif t == "set_close_settings":
            ct = p.get("closeTime")
            if isinstance(ct, str) and len(ct) == 5 and ":" in ct:
                db["closeTime"] = ct
            if isinstance(p.get("autoCloseEnabled"), bool):
                db["autoCloseEnabled"] = p["autoCloseEnabled"]

        save_and_broadcast()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        path_only = self.path.split("?")[0]
        if path_only == "/":
            with open(PUBLIC_HTML, "rb") as f:
                data = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif path_only == "/api/info":
            ip = get_lan_ip()
            body = json.dumps({"serverUrl": f"http://{ip}:{PORT}", "port": PORT}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
        elif path_only == "/api/state":
            with db_lock:
                body = json.dumps(db, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
        elif path_only == "/api/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = queue.Queue()
            with db_lock:
                initial = f"event: state\ndata: {json.dumps(db, ensure_ascii=False)}\n\n"
            with clients_lock:
                sse_queues.add(q)
            try:
                self.wfile.write(initial.encode("utf-8"))
                self.wfile.flush()
                while True:
                    msg = q.get(timeout=20)
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()
            except queue.Empty:
                try:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                except Exception:
                    pass
            except Exception:
                pass
            finally:
                with clients_lock:
                    sse_queues.discard(q)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        if self.path.split("?")[0] == "/api/action":
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length).decode("utf-8")
            action = json.loads(raw or "{}")
            apply_action(action)
            with db_lock:
                body = json.dumps({"ok": True, "state": db}, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


if __name__ == "__main__":
    ip = get_lan_ip()
    print("====================================================")
    print("  KUZEY EGE AILE CAY BAHCESI - SIPARIS SISTEMI")
    print("====================================================")
    print(f"  Mutfak PC (Yerel):   http://localhost:{PORT}")
    print(f"  Garson & QR (Wi-Fi): http://{ip}:{PORT}")
    print("====================================================")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
