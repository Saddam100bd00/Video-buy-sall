import asyncio

# ================= ১. ইভেন্ট লুপ ফিক্স (Render / Python 3.11-3.14 Compatible) =================
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

import os
import re
import html
import time
import json
import uuid
import traceback
from datetime import datetime, timedelta, timezone
from aiohttp import web
from pyrogram import Client, filters, idle
from pyrogram.enums import ParseMode, ChatMemberStatus
from pyrogram.types import (
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    Message,
    CallbackQuery,
)
try:
    from pyrogram.errors import (
        FloodWait,
        UserIsBlocked,
        InputUserDeactivated,
        UserDeactivated,
        PeerIdInvalid,
        UserNotParticipant,
        MessageNotModified,
    )
except Exception:
    FloodWait = Exception
    UserIsBlocked = Exception
    InputUserDeactivated = Exception
    UserDeactivated = Exception
    PeerIdInvalid = Exception
    UserNotParticipant = Exception
    MessageNotModified = Exception

import firebase_admin
from firebase_admin import credentials, firestore

# ================= ২. বাংলাদেশ টাইম জোন (BST / GMT+6) =================
BD_TZ = timezone(timedelta(hours=6))


def get_bd_now() -> datetime:
    return datetime.now(BD_TZ)


def format_bd_time(ts_or_dt) -> str:
    try:
        if ts_or_dt is None:
            return "N/A"
        if isinstance(ts_or_dt, (int, float)):
            dt = datetime.fromtimestamp(ts_or_dt, tz=BD_TZ)
        elif isinstance(ts_or_dt, datetime):
            dt = ts_or_dt.replace(tzinfo=BD_TZ) if ts_or_dt.tzinfo is None else ts_or_dt.astimezone(BD_TZ)
        else:
            return str(ts_or_dt)
        return dt.strftime("%d/%m/%Y %I:%M %p (BST)")
    except Exception:
        return str(ts_or_dt)


def esc(text) -> str:
    return html.escape(str(text or ""))


def fmt_bdt(val) -> str:
    try:
        f = round(float(val or 0), 2)
        if f.is_integer():
            return f"{int(f):,}"
        return f"{f:,.2f}"
    except Exception:
        return "0"


def fmt_usdt(bdt_val, rate) -> str:
    try:
        r = float(rate or 124)
        if r <= 0:
            r = 124.0
        u = float(bdt_val or 0) / r
        return f"{u:.2f}"
    except Exception:
        return "0.00"


def fmt_duration(secs) -> str:
    try:
        s = int(secs or 0)
        m, s = divmod(s, 60)
        h, m = divmod(m, 60)
        if h > 0:
            return f"{h}ঘ {m}মি"
        if m > 0:
            return f"{m}মি {s}সে"
        return f"{s}সে"
    except Exception:
        return "0সে"


def make_safe_url(url: str, fallback: str = "https://t.me/telegram") -> str:
    if not url:
        return fallback
    u = str(url).strip()
    if u.startswith(("http://", "https://", "tg://")):
        return u
    if u.startswith("@"):
        return f"https://t.me/{u[1:]}"
    if u.startswith("t.me/"):
        return f"https://{u}"
    return fallback


def normalize_trx_id(raw: str) -> str:
    return re.sub(r"[^A-Za-z0-9]", "", (raw or "").strip().upper())


# ================= ৩. এনভায়রনমেন্ট কনফিগারেশন (GitHub + Render Safe) =================
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0"))
PORT = int(os.environ.get("PORT", "8080"))

if not API_ID or not API_HASH or not BOT_TOKEN or not ADMIN_ID:
    print("⚠️ WARNING: API_ID, API_HASH, BOT_TOKEN, এবং ADMIN_ID Render Environment Variables-এ সেট করুন!")

app = Client(
    "market_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    parse_mode=ParseMode.HTML,
)

# ================= ৪. গ্লোবাল স্টেট ও ইন-মেমোরি ক্যাশ =================
db = None
GLOBAL_BOT_USERNAME = ""
BOT_START_TIME = time.time()

cached_settings = None
last_settings_ts = 0.0
SETTINGS_CACHE_TTL = 180

cached_categories = None
last_categories_ts = 0.0
CATEGORIES_CACHE_TTL = 120

user_states = {}          # user_id -> {"step": ..., "data": ...}
admin_states = {}         # admin_id -> {"step": ..., "data": ...}
seller_batches = {}       # user_id -> {"cat_id": ..., "videos": [...], "dups": int, "rejected": int, "status_msg_id": int, ...}
admin_bulk_batches = {}   # admin_id -> {"cat_id": ..., "videos": [...], "dups": int, "status_msg_id": int, ...}
active_deliveries = {}    # order_id -> {"paused": bool, "cancelled": bool, "task": Task}
preview_cleanup_map = {}  # sub_id -> [msg_id, ...]
processing_locks = set()  # in-memory instant lock against double-click ("sub:ID", "ord:ID", "wd:ID")
batch_update_tasks = {}   # key -> debounced asyncio.Task for single-message live updates
batch_locks = {}          # user_id -> asyncio.Lock

TRUST_BADGES = [
    (2000, "👑 VIP Seller"),
    (500, "🥇 Gold Seller"),
    (100, "🥈 Silver Seller"),
    (0, "🥉 Bronze Seller"),
]

DEFAULT_GATEWAYS = {
    "bkash": {"name": "বিকাশ", "label": "🩷 বিকাশ (Personal)", "address": "017XXXXXXXX", "type": "fiat", "enabled": True},
    "nagad": {"name": "নগদ", "label": "🧡 নগদ (Personal)", "address": "018XXXXXXXX", "type": "fiat", "enabled": True},
    "rocket": {"name": "রকেট", "label": "💜 রকেট (Personal)", "address": "019XXXXXXXX", "type": "fiat", "enabled": True},
    "upay": {"name": "উপায়", "label": "💛 উপায় (Personal)", "address": "016XXXXXXXX", "type": "fiat", "enabled": False},
    "binance_pay": {"name": "Binance Pay ID", "label": "🟡 Binance Pay ID", "address": "Not Set", "type": "crypto", "network": "Binance Pay (UID/Pay ID)", "enabled": True},
    "usdt_bep20": {"name": "USDT (BEP20)", "label": "🟡 USDT (BEP20)", "address": "Not Set", "type": "crypto", "network": "BNB Smart Chain (BEP20)", "enabled": True},
    "usdt_trc20": {"name": "USDT (TRC20)", "label": "🟡 USDT (TRC20)", "address": "Not Set", "type": "crypto", "network": "TRON (TRC20)", "enabled": True},
    "usdt_erc20": {"name": "USDT (ERC20)", "label": "🟡 USDT (ERC20)", "address": "Not Set", "type": "crypto", "network": "Ethereum (ERC20)", "enabled": True},
}

DEFAULT_WELCOME = (
    "🛍 <b>ভিডিও বাই-সেল মার্কেটপ্লেস বটে স্বাগতম!</b>\n\n"
    "এখানে আপনি আমাদের কালেকশন থেকে <b>পছন্দের সংখ্যায় ভিডিও কিনতে</b> পারবেন "
    "এবং নিজের কাছে থাকা <b>ভিডিও বিক্রি করে টাকা আয়</b> করতে পারবেন!\n\n"
    "✨ <b>প্রধান সুবিধাসমূহ:</b>\n"
    "• ক্যাটাগরি অনুযায়ী আলাদা ভিডিও স্টক ও স্বচ্ছ রেট\n"
    "• একবার কেনা ভিডিও আর কখনো ডুপ্লিকেট যাবে না\n"
    "• বিক্রি করা ভিডিও অ্যাপ্রুভ হলেই সাথে সাথে ওয়ালেটে টাকা\n"
    "• বিকাশ, নগদ, রকেট ও Binance (Pay ID / BEP20 / TRC20 / ERC20)\n"
    "• ওয়ালেট ব্যালেন্স দিয়ে ১ ক্লিকেই ইনস্ট্যান্ট অটো-ডেলিভারি\n\n"
    "👇 নিচের মেনু থেকে আপনার পছন্দের অপশনটি বেছে নিন:"
)

DEFAULT_RULES = (
    "📜 <b>মার্কেটপ্লেস নিয়মাবলী ও সচরাচর জিজ্ঞাসা</b>\n\n"
    "<b>১. ভিডিও বিক্রির নিয়ম (Seller):</b>\n"
    "• ক্যাটাগরি সিলেক্ট করার পর শুধু ওই ক্যাটাগরির সাথে মিল থাকা ভিডিও পাঠাবেন।\n"
    "• ডুপ্লিকেট, অস্পষ্ট বা নির্ধারিত সময়ের ছোট ভিডিও বট/এডমিন বাদ দিয়ে দেবেন।\n"
    "• এডমিন রিভিউ করে অ্যাপ্রুভ করলে সাথে সাথে আপনার উইথড্রঅ্যাবল ব্যালেন্সে টাকা যোগ হবে।\n\n"
    "<b>২. ভিডিও কেনার নিয়ম (Buyer):</b>\n"
    "• যেকোনো ক্যাটাগরি থেকে আপনার প্রয়োজনীয় সংখ্যা লিখলেই বট সঠিক বিল দেখাবে।\n"
    "• বট আপনার আগে কেনা ভিডিও বাদ দিয়ে সবসময় নতুন ইউনিক ভিডিও পাঠাবে।\n"
    "• ওয়ালেট ব্যালেন্স দিয়ে কিনলে সাথে সাথেই ডেলিভারি শুরু হবে।\n\n"
    "<b>৩. পেমেন্ট ও উইথড্র নিয়ম:</b>\n"
    "• Crypto (USDT) পাঠানোর সময় অবশ্যই সঠিক নেটওয়ার্ক (BEP20 / TRC20 / ERC20 / Pay ID) ব্যবহার করবেন।\n"
    "• ভুয়া স্ক্রিনশট বা পুরোনো TrxID দিলে একাউন্ট স্থায়ীভাবে ব্যান করা হবে।"
)

PURCHASE_CHUNK_SIZE = 1500


# ================= ৫. ফায়ারবেস ইনিশিয়ালাইজেশন =================
def _load_firebase_cred():
    env_val = os.environ.get("FIREBASE_CRED_JSON", "").strip()
    if env_val:
        if env_val.startswith("{"):
            try:
                return credentials.Certificate(json.loads(env_val))
            except Exception as e:
                print(f"⚠️ FIREBASE_CRED_JSON JSON parse error: {e}")
        elif os.path.isfile(env_val):
            try:
                return credentials.Certificate(env_val)
            except Exception as e:
                print(f"⚠️ FIREBASE_CRED_JSON file error: {e}")

    for path in (
        "/etc/secrets/FIREBASE_CRED_JSON",
        "/etc/secrets/firebase_cred.json",
        "/etc/secrets/serviceAccountKey.json",
        "FIREBASE_CRED_JSON",
        "firebase_cred.json",
        "serviceAccountKey.json",
    ):
        if os.path.isfile(path):
            try:
                c = credentials.Certificate(path)
                print(f"✅ Firebase credential loaded from: {path}")
                return c
            except Exception:
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        return credentials.Certificate(json.load(f))
                except Exception as e2:
                    print(f"⚠️ Could not load {path}: {e2}")
    return None


def init_firebase():
    global db
    cred = _load_firebase_cred()
    if cred:
        try:
            fb_app = firebase_admin.initialize_app(cred)
            db = firestore.client(app=fb_app)
            print("✅ Firebase Firestore connected successfully.")
        except Exception as e:
            print(f"❌ Firebase init failed: {e}")
    else:
        print("❌ FIREBASE_CRED_JSON পাওয়া যায়নি! Render Secret File বা Env Var সেট করুন।")


# ================= ৬. সেটিংস ও ক্যাটাগরি ডাটাবেস হেল্পার =================
def invalidate_settings_cache():
    global cached_settings, last_settings_ts
    cached_settings = None
    last_settings_ts = 0.0


def invalidate_categories_cache():
    global cached_categories, last_categories_ts
    cached_categories = None
    last_categories_ts = 0.0


def get_default_settings() -> dict:
    return {
        "usdt_rate": 124.0,
        "min_withdraw": 100.0,
        "max_withdraw": 50000.0,
        "withdraw_fee_pct": 0.0,
        "protect_content": True,
        "storage_channel_id": 0,
        "proof_channel_id": 0,
        "proof_channel_link": "",
        "fsub_enabled": False,
        "fsub_channel_id": 0,
        "fsub_channel_link": "",
        "referral_enabled": True,
        "ref_buy_pct": 5.0,
        "ref_sell_pct": 3.0,
        "bulk_discount_50_pct": 5.0,
        "bulk_discount_100_pct": 10.0,
        "gateways": json.loads(json.dumps(DEFAULT_GATEWAYS)),
        "welcome_text": DEFAULT_WELCOME,
        "rules_text": DEFAULT_RULES,
        "moderators": [],
        "extra_admins": [],
        "live_feed_enabled": True,
        "daily_bonus_enabled": True,
        "daily_bonus_amount": 1.0,
        "daily_streak_bonus": 5.0,
        "maintenance_mode": False,
    }


def get_settings() -> dict:
    global cached_settings, last_settings_ts
    now = time.time()
    if cached_settings is not None and (now - last_settings_ts) < SETTINGS_CACHE_TTL:
        return json.loads(json.dumps(cached_settings))

    settings = get_default_settings()
    if db is not None:
        try:
            doc = db.collection("market_config").document("settings").get()
            if doc.exists:
                saved = doc.to_dict() or {}
                for k, v in saved.items():
                    if k == "gateways" and isinstance(v, dict):
                        for gk, gv in v.items():
                            if gk in settings["gateways"] and isinstance(gv, dict):
                                settings["gateways"][gk].update(gv)
                    else:
                        settings[k] = v
            else:
                db.collection("market_config").document("settings").set(settings)
        except Exception as e:
            print(f"⚠️ get_settings error: {e}")

    cached_settings = json.loads(json.dumps(settings))
    last_settings_ts = now
    return settings


def save_settings(updates: dict):
    if db is not None:
        try:
            db.collection("market_config").document("settings").set(updates, merge=True)
        except Exception as e:
            print(f"⚠️ save_settings error: {e}")
    invalidate_settings_cache()


def is_admin(user_id: int) -> bool:
    if not user_id:
        return False
    if int(user_id) == int(ADMIN_ID):
        return True
    s = get_settings()
    return int(user_id) in [int(x) for x in s.get("extra_admins", []) if str(x).isdigit()]


def is_reviewer(user_id: int) -> bool:
    if is_admin(user_id):
        return True
    s = get_settings()
    return int(user_id) in [int(x) for x in s.get("moderators", []) if str(x).isdigit()]


def get_all_admin_ids() -> list:
    s = get_settings()
    ids = {int(ADMIN_ID)} if ADMIN_ID else set()
    for x in s.get("extra_admins", []):
        try:
            ids.add(int(x))
        except Exception:
            pass
    return list(ids)


def get_all_reviewer_ids() -> list:
    s = get_settings()
    ids = set(get_all_admin_ids())
    for x in s.get("moderators", []):
        try:
            ids.add(int(x))
        except Exception:
            pass
    return list(ids)


def get_categories(only_active: bool = True) -> list:
    global cached_categories, last_categories_ts
    now = time.time()
    if cached_categories is None or (now - last_categories_ts) >= CATEGORIES_CACHE_TTL:
        cats = []
        if db is not None:
            try:
                for doc in db.collection("market_categories").stream():
                    d = doc.to_dict() or {}
                    d["cat_id"] = doc.id
                    cats.append(d)
            except Exception as e:
                print(f"⚠️ get_categories error: {e}")
        cats.sort(key=lambda x: x.get("created_at", 0))
        cached_categories = cats
        last_categories_ts = now

    if only_active:
        return [c for c in cached_categories if c.get("active", True)]
    return list(cached_categories)


def get_category(cat_id: str):
    for c in get_categories(only_active=False):
        if c.get("cat_id") == cat_id:
            return c
    if db is not None:
        try:
            doc = db.collection("market_categories").document(cat_id).get()
            if doc.exists:
                d = doc.to_dict() or {}
                d["cat_id"] = doc.id
                return d
        except Exception:
            pass
    return None


def get_trust_badge(sold_count: int) -> str:
    for threshold, label in TRUST_BADGES:
        if sold_count >= threshold:
            return label
    return "🥉 Bronze Seller"


def make_progress_bar(current: float, total: float, width: int = 8) -> str:
    if total <= 0:
        return "▰" * width
    ratio = max(0.0, min(1.0, float(current) / float(total)))
    filled = int(round(ratio * width))
    return "▰" * filled + "▱" * (width - filled)


def get_next_trust_info(sold_count: int) -> str:
    tiers = [(0, "🥉 Bronze"), (100, "🥈 Silver"), (500, "🥇 Gold"), (2000, "👑 VIP Seller")]
    for idx in range(len(tiers) - 1):
        low, _ = tiers[idx]
        nxt_t, nxt_name = tiers[idx + 1]
        if sold_count < nxt_t:
            bar = make_progress_bar(sold_count - low, nxt_t - low, width=8)
            return f"{bar} ({nxt_t - sold_count} টি বাকি → {nxt_name})"
    return "▰▰▰▰▰▰▰▰ সর্বোচ্চ লেভেল অর্জিত!"


def mask_user_label(name: str, uid: int) -> str:
    """ইউজারকে অন্য ইউজার থেকে সম্পূর্ণ গোপন রাখে (কোনো ID/Username/লিংক নেই)"""
    clean = (name or "VIP").strip()
    prefix = clean[:2] + "***" if len(clean) >= 2 else clean[:1] + "***"
    code = ((int(uid or 0) * 2654435761) >> 16) % 900 + 100
    return f"{prefix} (#{code})"


def log_audit(actor_id: int, action: str, target_id: str, details: str = ""):
    if db is None:
        return
    try:
        aid = f"LOG{int(time.time() * 1000)}{uuid.uuid4().hex[:3].upper()}"
        db.collection("market_audit_logs").document(aid).set(
            {
                "actor_id": int(actor_id),
                "action": action,
                "target_id": str(target_id),
                "details": str(details)[:160],
                "ts": time.time(),
            }
        )
    except Exception:
        pass


# ================= ৭. ইউজার, ওয়ালেট, ডুপ্লিকেট ও স্টক হেল্পার =================
def upsert_user(user, referred_by: int = None) -> dict:
    uid = str(user.id)
    name = f"{user.first_name or ''} {user.last_name or ''}".strip() or "User"
    username = user.username or ""
    now = time.time()

    if db is None:
        return {"user_id": user.id, "name": name, "balance": 0.0, "pending_balance": 0.0}

    ref = db.collection("market_users").document(uid)
    doc = ref.get()
    if doc.exists:
        d = doc.to_dict() or {}
        if d.get("name") != name or d.get("username") != username:
            ref.set({"name": name, "username": username, "last_seen": now}, merge=True)
            d["name"] = name
            d["username"] = username
        return d

    new_doc = {
        "user_id": user.id,
        "name": name,
        "username": username,
        "joined_at": now,
        "last_seen": now,
        "balance": 0.0,
        "pending_balance": 0.0,
        "total_earned": 0.0,
        "total_spent": 0.0,
        "total_sold": 0,
        "total_bought": 0,
        "referred_by": None,
        "referral_count": 0,
        "referral_earnings": 0.0,
        "saved_payout": "",
        "is_banned": False,
        "ban_buy": False,
        "ban_sell": False,
        "live_alerts_on": True,
        "last_daily_ts": 0.0,
        "daily_streak": 0,
    }
    if referred_by and int(referred_by) != int(user.id):
        try:
            ref_doc = db.collection("market_users").document(str(referred_by))
            if ref_doc.get().exists:
                new_doc["referred_by"] = int(referred_by)
                ref_doc.set({"referral_count": firestore.Increment(1)}, merge=True)
        except Exception:
            pass
    ref.set(new_doc)
    return new_doc


def get_user_doc(user_id: int) -> dict:
    if db is None:
        return {}
    try:
        doc = db.collection("market_users").document(str(user_id)).get()
        return doc.to_dict() or {} if doc.exists else {}
    except Exception:
        return {}


def adjust_user_wallet(user_id: int, field: str, delta: float):
    if db is None:
        return
    try:
        db.collection("market_users").document(str(user_id)).set(
            {field: firestore.Increment(round(float(delta), 2))}, merge=True
        )
    except Exception as e:
        print(f"⚠️ adjust_user_wallet error: {e}")


def deduct_balance_atomic(user_id: int, amount: float) -> bool:
    """অ্যাটমিক ট্রানজেকশনে ব্যালেন্স কেটে নেয় যাতে ডাবল-স্পেন্ডিং অসম্ভব হয়"""
    if db is None:
        return False
    amt = round(float(amount), 2)
    ref = db.collection("market_users").document(str(user_id))

    @firestore.transactional
    def _txn(transaction):
        snap = ref.get(transaction=transaction)
        if not snap.exists:
            return False
        bal = float((snap.to_dict() or {}).get("balance", 0.0))
        if bal + 1e-6 < amt:
            return False
        transaction.update(ref, {"balance": round(bal - amt, 2)})
        return True

    try:
        txn = db.transaction()
        return bool(_txn(txn))
    except Exception as e:
        print(f"⚠️ deduct_balance_atomic error: {e}")
        return False


def claim_doc_status_atomic(collection: str, doc_id: str, expected_status: str = "pending", new_status: str = "processing", extra_fields: dict = None):
    """অ্যাটমিক Firestore ট্রানজেকশনে ডকুমেন্ট লক করে (ডাবল ক্লিক/ডাবল ব্যালেন্স ১০০% অসম্ভব)"""
    if db is None:
        return None
    ref = db.collection(collection).document(str(doc_id))

    @firestore.transactional
    def _txn(transaction):
        snap = ref.get(transaction=transaction)
        if not snap.exists:
            return None
        d = snap.to_dict() or {}
        if d.get("status") != expected_status:
            return None
        upd = {"status": new_status}
        if extra_fields:
            upd.update(extra_fields)
        transaction.update(ref, upd)
        return d

    try:
        txn = db.transaction()
        return _txn(txn)
    except Exception as e:
        print(f"⚠️ claim_doc_status_atomic error ({collection}/{doc_id}): {e}")
        return None


def make_fingerprint(duration: int, file_size: int) -> str:
    return f"{int(duration or 0)}_{int(file_size or 0)}"


def is_video_duplicate(file_unique_id: str, duration: int, file_size: int) -> bool:
    """৩-লেয়ার ডুপ্লিকেট চেক: file_unique_id + (duration + file_size) ফিংগারপ্রিন্ট"""
    if db is None:
        return False
    try:
        if file_unique_id and db.collection("video_uniques").document(file_unique_id).get().exists:
            return True
        if int(duration or 0) > 0 and int(file_size or 0) > 0:
            fp = make_fingerprint(duration, file_size)
            if db.collection("video_fps").document(fp).get().exists:
                return True
    except Exception:
        pass
    return False


def get_user_purchased_ids(user_id: int, cat_id: str) -> set:
    purchased = set()
    if db is None:
        return purchased
    try:
        chunks_ref = (
            db.collection("market_users")
            .document(str(user_id))
            .collection("purchased_chunks")
        )
        for doc in chunks_ref.where("cat_id", "==", cat_id).stream():
            d = doc.to_dict() or {}
            purchased.update(d.get("ids", []))
    except Exception as e:
        print(f"⚠️ get_user_purchased_ids error: {e}")
    return purchased


def save_user_purchased_ids(user_id: int, cat_id: str, new_ids: list):
    if db is None or not new_ids:
        return
    try:
        chunks_ref = (
            db.collection("market_users")
            .document(str(user_id))
            .collection("purchased_chunks")
        )
        existing_docs = list(chunks_ref.where("cat_id", "==", cat_id).stream())
        existing_docs.sort(key=lambda x: (x.to_dict() or {}).get("idx", 0))

        target_doc = None
        if existing_docs:
            last_d = existing_docs[-1].to_dict() or {}
            if len(last_d.get("ids", [])) < PURCHASE_CHUNK_SIZE:
                target_doc = existing_docs[-1]

        idx = len(existing_docs)
        remaining = list(new_ids)
        while remaining:
            if target_doc is not None:
                td = target_doc.to_dict() or {}
                cur_ids = td.get("ids", [])
                space = PURCHASE_CHUNK_SIZE - len(cur_ids)
                take = remaining[:space]
                remaining = remaining[space:]
                target_doc.reference.set({"ids": cur_ids + take}, merge=True)
                target_doc = None
            else:
                take = remaining[:PURCHASE_CHUNK_SIZE]
                remaining = remaining[PURCHASE_CHUNK_SIZE:]
                chunks_ref.document(f"{cat_id}_{idx}").set(
                    {"cat_id": cat_id, "idx": idx, "ids": take}
                )
                idx += 1
    except Exception as e:
        print(f"⚠️ save_user_purchased_ids error: {e}")


def get_available_videos_for_buyer(user_id: int, cat_id: str, limit: int = 0) -> list:
    if db is None:
        return []
    bought = get_user_purchased_ids(user_id, cat_id)
    avail = []
    try:
        for doc in db.collection("market_videos").where("cat_id", "==", cat_id).stream():
            if doc.id in bought:
                continue
            d = doc.to_dict() or {}
            if not d.get("active", True):
                continue
            d["vid_id"] = doc.id
            avail.append(d)
            if limit > 0 and len(avail) >= limit:
                break
    except Exception as e:
        print(f"⚠️ get_available_videos_for_buyer error: {e}")
    return avail


def count_unbought_for_buyer(user_id: int, cat_id: str) -> int:
    if db is None:
        return 0
    bought = get_user_purchased_ids(user_id, cat_id)
    cat = get_category(cat_id)
    total = int(cat.get("stock_count", 0)) if cat else 0
    return max(0, total - len(bought))


def is_trx_used(trx_id: str) -> bool:
    norm = normalize_trx_id(trx_id)
    if not norm or len(norm) < 5 or db is None:
        return False
    try:
        return db.collection("market_used_trxids").document(norm).get().exists
    except Exception:
        return False


def mark_trx_used(trx_id: str, ref_id: str, user_id: int):
    norm = normalize_trx_id(trx_id)
    if not norm or len(norm) < 5 or db is None:
        return
    try:
        db.collection("market_used_trxids").document(norm).set(
            {"trx_id": norm, "ref_id": ref_id, "user_id": user_id, "used_at": time.time()}
        )
    except Exception:
        pass


def get_coupon(code: str):
    if not code or db is None:
        return None
    norm = code.strip().upper()
    try:
        doc = db.collection("market_coupons").document(norm).get()
        if not doc.exists:
            return None
        d = doc.to_dict() or {}
        if not d.get("active", True):
            return None
        if d.get("max_uses", 0) > 0 and d.get("used_count", 0) >= d.get("max_uses", 0):
            return None
        return d
    except Exception:
        return None


def compute_order_pricing(cat: dict, qty: int, settings: dict, coupon: dict = None) -> dict:
    sell_rate = float(cat.get("sell_price", 0))
    subtotal = round(qty * sell_rate, 2)

    bulk_pct = 0.0
    if qty >= 100:
        bulk_pct = float(settings.get("bulk_discount_100_pct", 0))
    elif qty >= 50:
        bulk_pct = float(settings.get("bulk_discount_50_pct", 0))
    bulk_disc = round(subtotal * bulk_pct / 100.0, 2) if bulk_pct > 0 else 0.0

    after_bulk = max(0.0, subtotal - bulk_disc)
    cpn_disc = 0.0
    if coupon:
        val = float(coupon.get("value", 0))
        if coupon.get("discount_type") == "percent":
            cpn_disc = round(after_bulk * min(val, 90.0) / 100.0, 2)
        else:
            cpn_disc = min(val, max(0.0, after_bulk - 1.0))
    final_bdt = max(1.0, round(after_bulk - cpn_disc, 2))
    usdt_rate = float(settings.get("usdt_rate", 124.0))
    final_usdt = fmt_usdt(final_bdt, usdt_rate)
    return {
        "sell_rate": sell_rate,
        "subtotal": subtotal,
        "bulk_pct": bulk_pct,
        "bulk_disc": bulk_disc,
        "cpn_disc": cpn_disc,
        "final_bdt": final_bdt,
        "usdt_rate": usdt_rate,
        "final_usdt": final_usdt,
    }


def extract_video_meta(message: Message):
    """মেসেজ থেকে ভিডিও অথবা ভিডিও-ডকুমেন্ট মেটাডাটা বের করে"""
    if message.video:
        v = message.video
        return {
            "file_id": v.file_id,
            "file_unique_id": v.file_unique_id,
            "duration": int(v.duration or 0),
            "file_size": int(v.file_size or 0),
            "file_name": v.file_name or "video.mp4",
            "media_type": "video",
            "src_chat_id": message.chat.id,
            "src_msg_id": message.id,
        }
    if message.document and (message.document.mime_type or "").startswith("video/"):
        d = message.document
        return {
            "file_id": d.file_id,
            "file_unique_id": d.file_unique_id,
            "duration": 0,
            "file_size": int(d.file_size or 0),
            "file_name": d.file_name or "video.mp4",
            "media_type": "document",
            "src_chat_id": message.chat.id,
            "src_msg_id": message.id,
        }
    return None


# ================= ৮. মেসেজিং, FSub ও প্রুফ চ্যানেল হেল্পার =================
async def safe_send(client: Client, chat_id: int, text: str, reply_markup=None):
    try:
        return await client.send_message(
            chat_id, text, reply_markup=reply_markup, disable_web_page_preview=True
        )
    except FloodWait as fw:
        await asyncio.sleep(getattr(fw, "value", 3) + 1)
        try:
            return await client.send_message(
                chat_id, text, reply_markup=reply_markup, disable_web_page_preview=True
            )
        except Exception:
            return None
    except Exception:
        return None


async def safe_edit(cb: CallbackQuery, text: str, reply_markup=None):
    try:
        await cb.message.edit_text(text, reply_markup=reply_markup, disable_web_page_preview=True)
    except MessageNotModified:
        pass
    except Exception:
        await safe_send(cb._client, cb.message.chat.id, text, reply_markup=reply_markup)


async def check_force_sub(client: Client, user_id: int) -> bool:
    if is_admin(user_id):
        return True
    s = get_settings()
    if not s.get("fsub_enabled") or not s.get("fsub_channel_id"):
        return True
    try:
        m = await client.get_chat_member(int(s["fsub_channel_id"]), int(user_id))
        return m.status in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    except UserNotParticipant:
        return False
    except Exception:
        return True


async def post_proof_channel(client: Client, kind: str, data: dict, settings: dict):
    proof_ch_id = int(settings.get("proof_channel_id") or 0)
    if not proof_ch_id:
        return
    name = data.get("user_name") or "User"
    mname = name[:3] + "***" if len(name) > 3 else name + "***"
    uid_s = str(data.get("user_id", ""))
    muid = uid_s[:3] + "****" + uid_s[-2:] if len(uid_s) > 5 else "*****"
    gw_key = data.get("gateway", "bkash")
    gw_name = settings.get("gateways", DEFAULT_GATEWAYS).get(gw_key, {}).get("name", gw_key.upper())
    bot_uname = GLOBAL_BOT_USERNAME or "telegram"

    if kind == "buy":
        title = "✅ <b>নতুন ভিডিও অর্ডার কমপ্লিট হয়েছে!</b>"
        body = (
            f"👤 <b>ক্রেতা:</b> {esc(mname)} (<code>{muid}</code>)\n"
            f"📂 <b>ক্যাটাগরি:</b> {esc(data.get('cat_name'))}\n"
            f"🎬 <b>পরিমাণ:</b> {data.get('qty')} টি ইউনিক ভিডিও\n"
            f"💵 <b>মোট:</b> {fmt_bdt(data.get('final_bdt'))}৳ ({fmt_usdt(data.get('final_bdt'), settings.get('usdt_rate', 124))} USDT)\n"
            f"💳 <b>মাধ্যম:</b> {esc(gw_name)}"
        )
    elif kind == "withdraw":
        title = "💸 <b>নতুন সেলার পেআউট সম্পন্ন হয়েছে!</b>"
        body = (
            f"👤 <b>সেলার:</b> {esc(mname)} (<code>{muid}</code>)\n"
            f"💰 <b>উইথড্র:</b> {fmt_bdt(data.get('amount'))}৳ ({fmt_usdt(data.get('amount'), settings.get('usdt_rate', 124))} USDT)\n"
            f"💳 <b>মাধ্যম:</b> {esc(gw_name)}\n"
            f"🧾 <b>TrxID:</b> <code>{esc((data.get('payout_trx') or 'Verified')[:5] + '****')}</code>"
        )
    else:
        title = "💰 <b>নতুন ওয়ালেট ডিপোজিট কনফার্ম!</b>"
        body = (
            f"👤 <b>ইউজার:</b> {esc(mname)} (<code>{muid}</code>)\n"
            f"💵 <b>পরিমাণ:</b> {fmt_bdt(data.get('final_bdt'))}৳\n"
            f"💳 <b>মাধ্যম:</b> {esc(gw_name)}"
        )

    txt = (
        f"{title}\n━━━━━━━━━━━━━━━━━━\n{body}\n"
        f"🕒 <b>সময়:</b> {format_bd_time(time.time())}\n"
        f"━━━━━━━━━━━━━━━━━━\n🚀 <i>১০০% ট্রাস্টেড ভিডিও মার্কেটপ্লেস!</i>"
    )
    kb = InlineKeyboardMarkup(
        [[InlineKeyboardButton("🛍 ভিডিও কিনুন / বিক্রি করে আয় করুন", url=f"https://t.me/{bot_uname}?start=proof")]]
    )
    try:
        await client.send_message(proof_ch_id, txt, reply_markup=kb)
    except Exception as e:
        print(f"⚠️ post_proof_channel error: {e}")


async def _broadcast_live_activity(client: Client, kind: str, data: dict, settings: dict):
    """কেউ ভিডিও কিনলে বা বিক্রি করলে সবার কাছে গোপন পরিচয়ে লাইভ অ্যালার্ট পাঠায় (শুধু এডমিন আসল পরিচয় দেখবে)"""
    if not settings.get("live_feed_enabled", True) or db is None:
        return
    actor_id = int(data.get("user_id", 0))
    masked = mask_user_label(data.get("user_name", "Member"), actor_id)
    cat_name = esc(data.get("cat_name", "ভিডিও"))
    qty = int(data.get("qty", 0))
    amt = fmt_bdt(data.get("amount", 0))

    if kind == "sell":
        txt = (
            f"🟢 <b>লাইভ মার্কেট আপডেট (বিক্রি)</b>\n"
            f"──────────────────\n"
            f"📤 এক মেম্বার (<b>{esc(masked)}</b>) এইমাত্র <b>{qty} টি {cat_name}</b> ভিডিও বিক্রি করে "
            f"<b>{amt}৳</b> আয় করেছেন! 🎉\n"
            f"<i>🔒 গোপনীয়তার কারণে পরিচয় গোপন রাখা হয়েছে।</i>"
        )
    else:
        txt = (
            f"🔵 <b>লাইভ মার্কেট আপডেট (ক্রয়)</b>\n"
            f"──────────────────\n"
            f"🛒 এক মেম্বার (<b>{esc(masked)}</b>) এইমাত্র <b>{qty} টি {cat_name}</b> ভিডিও কিনেছেন! 🔥\n"
            f"<i>🔒 গোপনীয়তার কারণে পরিচয় গোপন রাখা হয়েছে।</i>"
        )

    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🛒 আমিও কিনবো", callback_data="m_buy"),
                InlineKeyboardButton("📤 বিক্রি করবো", callback_data="m_sell"),
            ],
            [InlineKeyboardButton("🔕 এই অ্যালার্ট বন্ধ করুন", callback_data="mute_live")],
        ]
    )

    targets = []
    try:
        for doc in db.collection("market_users").stream():
            u = doc.to_dict() or {}
            tid = int(u.get("user_id") or doc.id)
            if tid == actor_id or u.get("is_banned"):
                continue
            if u.get("live_alerts_on", True):
                targets.append(tid)
    except Exception as e:
        print(f"⚠️ live activity load error: {e}")
        return

    for tid in targets:
        try:
            await client.send_message(tid, txt, reply_markup=kb, disable_web_page_preview=True)
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 3)) + 1)
        except Exception:
            pass
        await asyncio.sleep(0.05)


def _render_batch_status_text(batch: dict, is_bulk: bool = False, finished: bool = False) -> str:
    accepted = len(batch.get("videos", []))
    dups = int(batch.get("dups", 0))
    rej = int(batch.get("rejected", 0))
    total_seen = accepted + dups + rej
    cat_name = esc(batch.get("cat_name", ""))
    header = "📤 <b>ডাইরেক্ট স্টক আপলোড</b>" if is_bulk else f"📥 <b>ভিডিও আপলোড লাইভ ড্যাশবোর্ড</b>"
    status_line = "⏳ <i>ভিডিও রিসিভ হচ্ছে... এক মেসেজেই লাইভ আপডেট হবে</i>" if not finished else "✅ <i>সব ভিডিও প্রসেস সম্পন্ন!</i>"
    lines = [
        f"{header}",
        f"╭────────────────────",
        f"│ 📂 <b>ক্যাটাগরি:</b> {cat_name}",
        f"│ {status_line}",
        f"├────────────────────",
        f"│ 📨 <b>মোট পাঠানো:</b> <b>{total_seen} টি</b>",
        f"│ ✅ <b>গৃহীত (নতুন):</b> <b>{accepted} টি</b>",
        f"│ ⚠️ <b>ডুপ্লিকেট বাদ:</b> <b>{dups} টি</b>",
    ]
    if not is_bulk:
        est = round(accepted * float(batch.get("buy_price", 0)), 2)
        lines.append(f"│ 🚫 <b>ছোট/অযোগ্য বাদ:</b> <b>{rej} টি</b>")
        lines.append(f"│ 💰 <b>সম্ভাব্য আয়:</b> <b>{fmt_bdt(est)} টাকা</b>")
    if batch.get("last_note"):
        lines.append(f"│ ℹ️ <i>{esc(batch['last_note'])}</i>")
    lines.append("╰────────────────────")
    if not is_bulk:
        lines.append("👇 আরও ভিডিও দিন অথবা শেষ হলে <b>এডমিন রিভিউতে পাঠান</b> চাপুন:")
    else:
        lines.append("👇 আরও ভিডিও দিন অথবা শেষ হলে <b>স্টকে সেভ করুন</b> চাপুন:")
    return "\n".join(lines)


def _bulk_batch_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("✅ স্টকে সেভ করুন", callback_data="blk_save")],
            [InlineKeyboardButton("❌ বাতিল", callback_data="blk_cancel")],
        ]
    )


async def _flush_batch_status(client: Client, uid: int, is_bulk: bool = False):
    await asyncio.sleep(0.9)
    key = f"{'blk' if is_bulk else 'sell'}:{uid}"
    lock = batch_locks.setdefault(key, asyncio.Lock())
    async with lock:
        batch_update_tasks.pop(key, None)
        batch = admin_bulk_batches.get(uid) if is_bulk else seller_batches.get(uid)
        if not batch:
            return
        txt = _render_batch_status_text(batch, is_bulk=is_bulk)
        kb = _bulk_batch_kb() if is_bulk else _sell_batch_kb()
        old_msg_id = batch.get("status_msg_id")
        # আগের উপরের মেসেজটি ডিলিট করে সব ভিডিওর নিচে নতুন করে একটিই লাইভ মেসেজ পাঠানো
        if old_msg_id:
            try:
                await client.delete_messages(uid, old_msg_id)
            except Exception:
                pass
        sent = await safe_send(client, uid, txt, reply_markup=kb)
        if sent:
            batch["status_msg_id"] = sent.id


async def _notify_batch_status(client: Client, uid: int, is_bulk: bool = False, force_create: bool = False):
    batch = admin_bulk_batches.get(uid) if is_bulk else seller_batches.get(uid)
    if not batch:
        return
    key = f"{'blk' if is_bulk else 'sell'}:{uid}"
    if force_create or not batch.get("status_msg_id"):
        lock = batch_locks.setdefault(key, asyncio.Lock())
        async with lock:
            if not batch.get("status_msg_id"):
                kb = _bulk_batch_kb() if is_bulk else _sell_batch_kb()
                sent = await safe_send(client, uid, _render_batch_status_text(batch, is_bulk=is_bulk), reply_markup=kb)
                if sent:
                    batch["status_msg_id"] = sent.id
                return
    # নতুন ভিডিও এলে আগের টাইমার রিসেট করে দিই যাতে একসাথে ফরোয়ার্ড করা সব ভিডিওর নিচেই একটি মেসেজ আসে
    prev_task = batch_update_tasks.get(key)
    if prev_task and not prev_task.done():
        prev_task.cancel()
    batch_update_tasks[key] = asyncio.create_task(_flush_batch_status(client, uid, is_bulk=is_bulk))


# ================= ৯. মেইন মেনু কিবোর্ড ও প্রিমিয়াম হোম UI =================
def build_home_text(user, settings: dict) -> str:
    udoc = get_user_doc(user.id)
    bal = float(udoc.get("balance", 0.0))
    pend = float(udoc.get("pending_balance", 0.0))
    sold = int(udoc.get("total_sold", 0))
    rate = float(settings.get("usdt_rate", 124.0))
    badge = get_trust_badge(sold)
    cats = get_categories(only_active=True)
    total_stock = sum(int(c.get("stock_count", 0)) for c in cats)
    welcome = settings.get("welcome_text") or DEFAULT_WELCOME
    return (
        f"╭━━━〔 <b>👑 ভিডিও মার্কেটপ্লেস</b> 〕━━━╮\n"
        f"│ 👋 স্বাগতম, <b>{esc(user.first_name)}</b>\n"
        f"│ 🏅 <b>লেভেল:</b> {badge}\n"
        f"│ 💰 <b>ব্যালেন্স:</b> <b>{fmt_bdt(bal)}৳</b> (${fmt_usdt(bal, rate)})\n"
        f"│ ⏳ <b>পেন্ডিং:</b> {fmt_bdt(pend)}৳\n"
        f"├────────────────────\n"
        f"│ 📂 ক্যাটাগরি: <b>{len(cats)}</b>  •  🎬 স্টক: <b>{total_stock:,}</b>\n"
        f"│ 💱 রেট: <b>১$ = {fmt_bdt(rate)}৳</b>\n"
        f"╰━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"{welcome}"
    )


def build_home_kb(user_id: int, settings: dict) -> InlineKeyboardMarkup:
    udoc = get_user_doc(user_id)
    alert_on = bool(udoc.get("live_alerts_on", True))
    rows = [
        [
            InlineKeyboardButton("🛒 ভিডিও কিনুন", callback_data="m_buy"),
            InlineKeyboardButton("📤 ভিডিও বিক্রি করুন", callback_data="m_sell"),
        ],
        [
            InlineKeyboardButton("💰 আমার ওয়ালেট", callback_data="m_wallet"),
            InlineKeyboardButton("💸 টাকা তুলুন", callback_data="m_withdraw"),
        ],
        [
            InlineKeyboardButton("📦 আমার অর্ডার", callback_data="m_orders"),
            InlineKeyboardButton("🎁 ডেইলি বোনাস", callback_data="m_daily"),
        ],
        [
            InlineKeyboardButton("🏆 লিডারবোর্ড", callback_data="m_top"),
            InlineKeyboardButton("🤝 রেফারেল আয়", callback_data="m_ref"),
        ],
        [
            InlineKeyboardButton("📊 লাইভ রেট বোর্ড", callback_data="m_rates"),
            InlineKeyboardButton("🎟 কুপন যাচাই", callback_data="m_coupon"),
        ],
    ]
    proof_link = settings.get("proof_channel_link", "").strip()
    alert_btn = InlineKeyboardButton(
        f"🔔 অ্যালার্ট: {'ON' if alert_on else 'OFF'}", callback_data="m_toggle_alert"
    )
    if proof_link:
        rows.append(
            [
                InlineKeyboardButton("📢 পেমেন্ট প্রুফ", url=make_safe_url(proof_link)),
                alert_btn,
            ]
        )
    else:
        rows.append([alert_btn])

    rows.append(
        [
            InlineKeyboardButton("📜 রেট ও নিয়মাবলী", callback_data="m_rules"),
            InlineKeyboardButton("🆘 এডমিন সাপোর্ট", callback_data="m_support"),
        ]
    )

    if is_admin(user_id):
        rows.append([InlineKeyboardButton("⚙️ এডমিন কন্ট্রোল প্যানেল", callback_data="adm_home")])
    elif is_reviewer(user_id):
        rows.append([InlineKeyboardButton("👮 মডারেটর রিভিউ প্যানেল", callback_data="adm_subs")])

    return InlineKeyboardMarkup(rows)


def build_gateways_kb(prefix: str, settings: dict, allow_wallet: bool = False, wallet_bal: float = 0.0, need_amt: float = 0.0, extra_btn=None) -> InlineKeyboardMarkup:
    gws = settings.get("gateways", DEFAULT_GATEWAYS)
    rows = []
    if allow_wallet:
        ok_mark = "✅" if wallet_bal + 1e-6 >= need_amt else "⚠️"
        rows.append(
            [
                InlineKeyboardButton(
                    f"💳 ওয়ালেট দিয়ে কিনুন ({fmt_bdt(wallet_bal)}৳) {ok_mark}",
                    callback_data=f"{prefix}|wallet",
                )
            ]
        )
    fiat_btns = []
    crypto_btns = []
    for gk in ("bkash", "nagad", "rocket", "upay"):
        g = gws.get(gk, DEFAULT_GATEWAYS[gk])
        if g.get("enabled", True):
            fiat_btns.append(InlineKeyboardButton(g["label"], callback_data=f"{prefix}|{gk}"))
    for gk in ("binance_pay", "usdt_bep20", "usdt_trc20", "usdt_erc20"):
        g = gws.get(gk, DEFAULT_GATEWAYS[gk])
        if g.get("enabled", True):
            crypto_btns.append(InlineKeyboardButton(g["label"], callback_data=f"{prefix}|{gk}"))

    for i in range(0, len(fiat_btns), 2):
        rows.append(fiat_btns[i : i + 2])
    for i in range(0, len(crypto_btns), 2):
        rows.append(crypto_btns[i : i + 2])
    if extra_btn:
        rows.append(extra_btn)
    rows.append([InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")])
    return InlineKeyboardMarkup(rows)


# ================= ১০. ডেলিভারি ইঞ্জিন (Pause/Resume + Protect Content + Anti-Duplicate) =================
async def _deliver_videos_task(client: Client, order: dict, videos: list):
    oid = order["order_id"]
    buyer_id = int(order["user_id"])
    cat_id = order["cat_id"]
    total = len(videos)
    settings = get_settings()
    protect = bool(settings.get("protect_content", True))

    ctrl = active_deliveries.setdefault(oid, {"paused": False, "cancelled": False})
    ctrl_kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("⏸ পজ করুন", callback_data=f"dlv_p_{oid}"),
                InlineKeyboardButton("▶️ চালু করুন", callback_data=f"dlv_r_{oid}"),
            ]
        ]
    )
    prog_msg = await safe_send(
        client,
        buyer_id,
        f"🚀 <b>ভিডিও ডেলিভারি শুরু হয়েছে!</b>\n"
        f"🆔 Order: <code>{oid}</code>\n"
        f"📦 ক্যাটাগরি: {esc(order.get('cat_name'))}\n"
        f"📊 অগ্রগতি: <b>0/{total}</b>\n"
        f"🔒 ডাউনলোড/ফরোয়ার্ড লক: {'চালু (Protected)' if protect else 'খোলা'}",
        reply_markup=ctrl_kb,
    )

    sent_ids = []
    sent_cnt = 0
    for idx, v in enumerate(videos, 1):
        while ctrl.get("paused") and not ctrl.get("cancelled"):
            await asyncio.sleep(1.5)
        if ctrl.get("cancelled"):
            break

        delivered = False
        for attempt in range(2):
            try:
                if v.get("storage_chat_id") and v.get("storage_msg_id"):
                    await client.copy_message(
                        chat_id=buyer_id,
                        from_chat_id=int(v["storage_chat_id"]),
                        message_id=int(v["storage_msg_id"]),
                        protect_content=protect,
                    )
                elif v.get("media_type") == "document":
                    await client.send_document(buyer_id, v["file_id"], protect_content=protect)
                else:
                    await client.send_video(buyer_id, v["file_id"], protect_content=protect)
                delivered = True
                break
            except FloodWait as fw:
                wait_s = int(getattr(fw, "value", 5)) + 2
                await asyncio.sleep(wait_s)
            except (UserIsBlocked, InputUserDeactivated, UserDeactivated):
                ctrl["cancelled"] = True
                break
            except Exception as e:
                print(f"⚠️ Delivery error {oid} item {idx}: {e}")
                break

        if delivered:
            sent_cnt += 1
            sent_ids.append(v["vid_id"])

        if prog_msg and (idx % 10 == 0 or idx == total):
            try:
                await prog_msg.edit_text(
                    f"🚀 <b>ভিডিও ডেলিভারি চলছে...</b>\n"
                    f"🆔 Order: <code>{oid}</code>\n"
                    f"📊 অগ্রগতি: <b>{sent_cnt}/{total}</b> টি পাঠানো হয়েছে",
                    reply_markup=ctrl_kb if idx < total else None,
                )
            except Exception:
                pass
        await asyncio.sleep(0.35)

    # ক্রেতার হিস্ট্রিতে সেভ করা যাতে পরবর্তীতে ডুপ্লিকেট না যায়
    if sent_ids:
        save_user_purchased_ids(buyer_id, cat_id, sent_ids)
        adjust_user_wallet(buyer_id, "total_bought", sent_cnt)
        if db is not None:
            try:
                db.collection("market_categories").document(cat_id).set(
                    {"total_sold_count": firestore.Increment(sent_cnt)}, merge=True
                )
            except Exception:
                pass

    if db is not None:
        try:
            db.collection("market_orders").document(oid).set(
                {
                    "delivery_status": "completed" if sent_cnt == total else "partial",
                    "delivered_count": sent_cnt,
                    "delivered_at": time.time(),
                },
                merge=True,
            )
        except Exception:
            pass

    active_deliveries.pop(oid, None)
    await safe_send(
        client,
        buyer_id,
        f"✅ <b>ডেলিভারি সম্পন্ন হয়েছে!</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 Order ID: <code>{oid}</code>\n"
        f"🎬 পাঠানো হয়েছে: <b>{sent_cnt}/{total} টি ইউনিক ভিডিও</b>\n\n"
        f"কোনো সমস্যা থাকলে <b>📦 আমার অর্ডার</b> থেকে রিপোর্ট করতে পারেন। ধন্যবাদ!",
        reply_markup=InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("🛒 আরও কিনুন", callback_data="m_buy")],
                [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
            ]
        ),
    )


async def _finalize_buy_order(client: Client, order: dict, settings: dict):
    """পেইড (ওয়ালেট বা এডমিন অ্যাপ্রুভ) অর্ডারের ভিডিও বাছাই ও ডেলিভারি শুরু"""
    oid = order["order_id"]
    buyer_id = int(order["user_id"])
    cat_id = order["cat_id"]
    qty = int(order["qty"])

    videos = get_available_videos_for_buyer(buyer_id, cat_id, limit=qty)
    if not videos:
        # কোনো ভিডিও পাওয়া না গেলে ওয়ালেটে অটো রিফান্ড
        adjust_user_wallet(buyer_id, "balance", float(order["final_bdt"]))
        await safe_send(
            client,
            buyer_id,
            f"⚠️ দুঃখিত! অর্ডার <code>{oid}</code>-এর জন্য নতুন ভিডিও স্টকে শেষ হয়ে যাওয়ায় আপনার "
            f"<b>{fmt_bdt(order['final_bdt'])}৳</b> ওয়ালেট ব্যালেন্সে রিফান্ড করা হয়েছে।",
        )
        return

    adjust_user_wallet(buyer_id, "total_spent", float(order["final_bdt"]))

    # রেফারেল বায়ার কমিশন
    udoc = get_user_doc(buyer_id)
    ref_id = udoc.get("referred_by")
    if ref_id and settings.get("referral_enabled", True):
        pct = float(settings.get("ref_buy_pct", 5.0))
        comm = round(float(order["final_bdt"]) * pct / 100.0, 2)
        if comm > 0:
            adjust_user_wallet(int(ref_id), "balance", comm)
            adjust_user_wallet(int(ref_id), "total_earned", comm)
            adjust_user_wallet(int(ref_id), "referral_earnings", comm)
            await safe_send(
                client,
                int(ref_id),
                f"🎉 <b>রেফারেল কমিশন!</b> আপনার রেফার করা ইউজার ভিডিও কিনেছেন।\n"
                f"💰 আপনার ওয়ালেটে <b>+{fmt_bdt(comm)}৳</b> ({pct}%) যোগ হয়েছে!",
            )

    # পেমেন্ট প্রুফ চ্যানেলে অটো পোস্ট
    await post_proof_channel(client, "buy", order, settings)

    # লাইভ মার্কেট অ্যাক্টিভিটি ব্রডকাস্ট (পরিচয় গোপন রেখে)
    asyncio.create_task(
        _broadcast_live_activity(
            client,
            "buy",
            {
                "user_id": buyer_id,
                "user_name": order.get("user_name", "VIP"),
                "cat_name": order.get("cat_name", "ভিডিও"),
                "qty": qty,
                "amount": float(order["final_bdt"]),
            },
            settings,
        )
    )

    # ব্যাকগ্রাউন্ডে ডেলিভারি চালু
    asyncio.create_task(_deliver_videos_task(client, order, videos))


# ================= ১১. /start, /admin, /id কমান্ড =================
@app.on_message(filters.command("start") & filters.private)
async def cmd_start(client: Client, message: Message):
    user = message.from_user
    user_states.pop(user.id, None)
    admin_states.pop(user.id, None)

    ref_by = None
    if len(message.command) > 1 and message.command[1].startswith("ref_"):
        try:
            ref_by = int(message.command[1].replace("ref_", ""))
        except Exception:
            ref_by = None

    udoc = upsert_user(user, referred_by=ref_by)
    if udoc.get("is_banned"):
        await message.reply_text("🚫 আপনাকে এই বট থেকে স্থায়ীভাবে ব্যান করা হয়েছে।")
        return

    settings = get_settings()
    if settings.get("maintenance_mode") and not is_reviewer(user.id):
        await message.reply_text("🛠️ <b>বটটি এখন মেইনটেন্যান্সে আছে!</b>\nকিছুক্ষণ পর আবার চেষ্টা করুন। ধন্যবাদ!")
        return

    if not await check_force_sub(client, user.id):
        link = make_safe_url(settings.get("fsub_channel_link", ""))
        await message.reply_text(
            "🔒 বট ব্যবহার করতে আগে আমাদের অফিসিয়াল চ্যানেলে জয়েন করুন:",
            reply_markup=InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("📢 চ্যানেলে জয়েন করুন", url=link)],
                    [InlineKeyboardButton("✅ জয়েন করেছি", callback_data="verify_fsub")],
                ]
            ),
        )
        return

    await message.reply_text(
        build_home_text(user, settings),
        reply_markup=build_home_kb(user.id, settings),
        disable_web_page_preview=True,
    )


@app.on_message(filters.command("admin") & filters.private)
async def cmd_admin(client: Client, message: Message):
    uid = message.from_user.id
    if is_admin(uid):
        admin_states.pop(uid, None)
        await show_admin_panel(client, uid)
    elif is_reviewer(uid):
        await message.reply_text(
            "👮 <b>মডারেটর রিভিউ প্যানেল</b>",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("⏳ পেন্ডিং ভিডিও রিভিউ কিউ", callback_data="adm_subs")]]
            ),
        )
    else:
        await message.reply_text("⛔ এই কমান্ডটি শুধুমাত্র এডমিনের জন্য।")


@app.on_message(filters.command("id"))
async def cmd_id(client: Client, message: Message):
    await message.reply_text(
        f"🆔 <b>Chat ID:</b> <code>{message.chat.id}</code>\n"
        f"👤 <b>User ID:</b> <code>{message.from_user.id if message.from_user else 'N/A'}</code>"
    )


# ================= ১২. এডমিন প্যানেল বিল্ডার =================
async def show_admin_panel(client: Client, chat_id: int, cb: CallbackQuery = None):
    s = get_settings()
    cats = get_categories(only_active=False)
    p_subs = p_ords = p_wds = 0
    if db is not None:
        try:
            p_subs = sum(1 for _ in db.collection("market_submissions").where("status", "==", "pending").stream())
            p_ords = sum(1 for _ in db.collection("market_orders").where("status", "==", "pending").stream())
            p_wds = sum(1 for _ in db.collection("market_withdrawals").where("status", "==", "pending").stream())
        except Exception:
            pass

    prot_lbl = "ON 🔒" if s.get("protect_content", True) else "OFF 🔓"
    txt = (
        f"⚙️ <b>মার্কেটপ্লেস এডমিন কন্ট্রোল প্যানেল</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📂 ক্যাটাগরি: <b>{len(cats)} টি</b> | 💵 USDT রেট: <b>{fmt_bdt(s.get('usdt_rate', 124))}৳</b>\n"
        f"🔒 ভিডিও প্রটেক্ট লক: <b>{prot_lbl}</b> | 💸 মিন উইথড্র: <b>{fmt_bdt(s.get('min_withdraw', 100))}৳</b>\n"
        f"⏳ পেন্ডিং: ভিডিও <b>{p_subs}</b> | অর্ডার <b>{p_ords}</b> | উইথড্র <b>{p_wds}</b>"
    )
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(f"🎬 ভিডিও রিভিউ ({p_subs})", callback_data="adm_subs"),
                InlineKeyboardButton(f"💳 পেমেন্ট কিউ ({p_ords})", callback_data="adm_orders"),
            ],
            [
                InlineKeyboardButton(f"💸 উইথড্র কিউ ({p_wds})", callback_data="adm_wds"),
                InlineKeyboardButton("📊 প্রফিট অ্যানালিটিক্স", callback_data="adm_stats"),
            ],
            [
                InlineKeyboardButton("📂 ক্যাটাগরি ও প্রাইসিং", callback_data="adm_cats"),
                InlineKeyboardButton("📤 ডাইরেক্ট স্টক আপলোড", callback_data="adm_bulk"),
            ],
            [InlineKeyboardButton("📥 চ্যানেল থেকে অটো ইম্পোর্ট (bot.py)", callback_data="adm_imp")],
            [
                InlineKeyboardButton("💰 গেটওয়ে ও Binance", callback_data="adm_gws"),
                InlineKeyboardButton("⚙️ সেটিংস ও প্রটেক্ট লক", callback_data="adm_cfg"),
            ],
            [
                InlineKeyboardButton("🎟 কুপন ম্যানেজার", callback_data="adm_cpns"),
                InlineKeyboardButton("👤 ইউজার ও ওয়ালেট", callback_data="adm_user"),
            ],
            [
                InlineKeyboardButton("👮 মডারেটর রোল", callback_data="adm_mods"),
                InlineKeyboardButton("📣 স্মার্ট ব্রডকাস্ট", callback_data="adm_bc"),
            ],
            [InlineKeyboardButton("🕵️ অডিট লগ (হিস্ট্রি)", callback_data="adm_audit")],
            [InlineKeyboardButton("🏠 ইউজার মেইন মেনু", callback_data="back_home")],
        ]
    )
    if cb:
        await safe_edit(cb, txt, kb)
    else:
        await client.send_message(chat_id, txt, reply_markup=kb)


# ================= ১৩. সকল কলব্যাক কোয়েরি হ্যান্ডলার =================
@app.on_callback_query()
async def on_callback(client: Client, cb: CallbackQuery):
    data = cb.data or ""
    user = cb.from_user
    uid = user.id
    s = get_settings()

    if data == "verify_fsub":
        if await check_force_sub(client, uid):
            await cb.answer("✅ ভেরিফাই সম্পন্ন!")
            await safe_edit(cb, build_home_text(user, s), build_home_kb(uid, s))
        else:
            await cb.answer("❌ আগে চ্যানেলে জয়েন করুন!", show_alert=True)
        return

    udoc = get_user_doc(uid)
    if udoc.get("is_banned") and not is_admin(uid):
        await cb.answer("🚫 আপনার একাউন্টটি ব্যান করা হয়েছে।", show_alert=True)
        return

    if s.get("maintenance_mode") and not is_reviewer(uid) and data not in ("mute_live", "m_toggle_alert"):
        await cb.answer("🛠️ বটে মেইনটেন্যান্স চলছে! কিছুক্ষণ পর আবার চেষ্টা করুন।", show_alert=True)
        return

    # --- ডেলিভারি Pause/Resume ---
    if data.startswith("dlv_p_"):
        oid = data.replace("dlv_p_", "")
        if oid in active_deliveries:
            active_deliveries[oid]["paused"] = True
            await cb.answer("⏸ ডেলিভারি পজ করা হয়েছে।")
        return

    if data.startswith("dlv_r_"):
        oid = data.replace("dlv_r_", "")
        if oid in active_deliveries:
            active_deliveries[oid]["paused"] = False
            await cb.answer("▶️ ডেলিভারি পুনরায় চালু হয়েছে!")
        return

    # --- মেইন মেনু ---
    if data == "back_home":
        user_states.pop(uid, None)
        admin_states.pop(uid, None)
        await cb.answer()
        await safe_edit(cb, build_home_text(user, s), build_home_kb(uid, s))
        return

    # --- ১) ভিডিও কিনুন ---
    if data == "m_buy":
        if udoc.get("ban_buy"):
            await cb.answer("🚫 আপনার কেনার সুবিধা সাময়িকভাবে বন্ধ।", show_alert=True)
            return
        await cb.answer()
        cats = get_categories(only_active=True)
        if not cats:
            await safe_edit(
                cb,
                "🛒 <b>ভিডিও স্টোর</b>\n\nএখনো কোনো ক্যাটাগরি যোগ করা হয়নি। এডমিন ক্যাটাগরি যোগ করলেই এখানে দেখতে পাবেন।",
                InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
            )
            return
        lines = ["🛒 <b>ভিডিও কিনুন — ক্যাটাগরি সিলেক্ট করুন</b>\n━━━━━━━━━━━━━━━━━━\n"]
        rows = []
        for c in cats:
            cid = c["cat_id"]
            st = int(c.get("stock_count", 0))
            pr = float(c.get("sell_price", 0))
            lines.append(f"• <b>{esc(c.get('name'))}</b> — স্টক: <b>{st:,}</b> টি | দাম: <b>{fmt_bdt(pr)}৳</b>/টি")
            rows.append([InlineKeyboardButton(f"🎬 {c.get('name')} ({st:,} টি) — {fmt_bdt(pr)}৳", callback_data=f"b_cat|{cid}")])
        rows.append([InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("b_cat|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if not c or not c.get("active", True):
            await cb.answer("ক্যাটাগরি পাওয়া যায়নি!", show_alert=True)
            return
        await cb.answer()
        total_stock = int(c.get("stock_count", 0))
        unbought = count_unbought_for_buyer(uid, cid)
        rate = float(c.get("sell_price", 0))
        usdt_rate = float(s.get("usdt_rate", 124.0))
        if unbought <= 0:
            await safe_edit(
                cb,
                f"🎬 <b>{esc(c.get('name'))}</b>\n\n"
                f"মোট স্টক: {total_stock:,} টি\n"
                f"⚠️ আপনার জন্য কোনো নতুন (আগে না কেনা) ভিডিও স্টকে অবশিষ্ট নেই! নতুন ভিডিও অ্যাপ্রুভ হলে আবার কিনতে পারবেন।",
                InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("🔙 ক্যাটাগরি লিস্ট", callback_data="m_buy")],
                        [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
                    ]
                ),
            )
            return

        user_states[uid] = {"step": "buy_qty", "data": {"cat_id": cid}}
        b50 = s.get("bulk_discount_50_pct", 0)
        b100 = s.get("bulk_discount_100_pct", 0)
        disc_txt = f"\n🎁 <b>বাল্ক ছাড়:</b> ৫০+ এ {b50}% | ১০০+ এ {b100}%" if (b50 or b100) else ""
        txt = (
            f"🎬 <b>{esc(c.get('name'))}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📝 {esc(c.get('description', 'প্রিমিয়াম ভিডিও কালেকশন'))}\n"
            f"📦 মোট স্টক: <b>{total_stock:,} টি</b>\n"
            f"✨ আপনার জন্য নতুন (ইউনিক): <b>{unbought:,} টি</b>\n"
            f"💰 প্রতি ভিডিও মূল্য: <b>{fmt_bdt(rate)}৳</b> (${fmt_usdt(rate, usdt_rate)}){disc_txt}\n\n"
            f"👇 আপনি কয়টি ভিডিও কিনতে চান সংখ্যা লিখুন (যেমন <code>125</code>) অথবা নিচের কুইক বাটনে চাপ দিন:"
        )
        quick = [q for q in (10, 25, 50, 100) if q <= unbought]
        rows = []
        if quick:
            rows.append([InlineKeyboardButton(f"{q} টি", callback_data=f"b_qty|{cid}|{q}") for q in quick])
        rows.append([InlineKeyboardButton("🔙 ক্যাটাগরি লিস্ট", callback_data="m_buy")])
        await safe_edit(cb, txt, InlineKeyboardMarkup(rows))
        return

    if data.startswith("b_qty|"):
        _, cid, qty_s = data.split("|", 2)
        qty = int(qty_s)
        await cb.answer()
        await _show_order_summary(client, cb.message.chat.id, uid, cid, qty, s, coupon_code="", edit_cb=cb)
        return

    if data.startswith("b_cpn|"):
        _, cid, qty_s = data.split("|", 2)
        await cb.answer()
        user_states[uid] = {"step": "buy_coupon", "data": {"cat_id": cid, "qty": int(qty_s)}}
        await safe_edit(
            cb,
            "🎟 আপনার কুপন কোডটি লিখে পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data=f"b_qty|{cid}|{qty_s}")]]),
        )
        return

    if data.startswith("b_pay|"):
        parts = data.split("|")
        # b_pay|cat_id|qty|cpn|gw
        cid, qty, cpn_code, gw_key = parts[1], int(parts[2]), parts[3], parts[4]
        c = get_category(cid)
        if not c:
            return
        cpn = get_coupon(cpn_code) if cpn_code else None
        pricing = compute_order_pricing(c, qty, s, cpn)

        # ওয়ালেট পেমেন্ট -> সাথে সাথে ইনস্ট্যান্ট ডেলিভারি!
        if gw_key == "wallet":
            bal = float(get_user_doc(uid).get("balance", 0.0))
            if bal + 1e-6 < pricing["final_bdt"]:
                await cb.answer(
                    f"⚠️ অপর্যাপ্ত ব্যালেন্স! দরকার {fmt_bdt(pricing['final_bdt'])}৳, আছে {fmt_bdt(bal)}৳",
                    show_alert=True,
                )
                return
            if not deduct_balance_atomic(uid, pricing["final_bdt"]):
                await cb.answer("ব্যালেন্স যাচাইয়ে সমস্যা হয়েছে, আবার চেষ্টা করুন।", show_alert=True)
                return
            await cb.answer("✅ ওয়ালেট পেমেন্ট সফল! ডেলিভারি শুরু হচ্ছে...", show_alert=False)
            oid = f"ORD{uuid.uuid4().hex[:7].upper()}"
            order_doc = {
                "order_id": oid,
                "kind": "buy",
                "user_id": uid,
                "user_name": f"{user.first_name or ''} {user.last_name or ''}".strip(),
                "username": user.username or "",
                "cat_id": cid,
                "cat_name": c.get("name"),
                "qty": qty,
                "subtotal": pricing["subtotal"],
                "discount": round(pricing["bulk_disc"] + pricing["cpn_disc"], 2),
                "final_bdt": pricing["final_bdt"],
                "final_usdt": pricing["final_usdt"],
                "coupon_code": cpn_code if cpn else "",
                "gateway": "wallet",
                "trx_id": "WALLET_INSTANT",
                "status": "approved",
                "delivery_status": "running",
                "created_at": time.time(),
                "reviewed_at": time.time(),
            }
            if db is not None:
                db.collection("market_orders").document(oid).set(order_doc)
                if cpn:
                    db.collection("market_coupons").document(cpn_code).set(
                        {"used_count": firestore.Increment(1)}, merge=True
                    )
            await safe_edit(cb, f"✅ অর্ডার <code>{oid}</code> ওয়ালেট থেকে পেইড হয়েছে! এখনই {qty}টি ভিডিও পাঠানো হচ্ছে...")
            await _finalize_buy_order(client, order_doc, s)
            return

        # ম্যানুয়াল গেটওয়ে (bKash / Nagad / Rocket / Upay / Binance USDT)
        await cb.answer()
        await _show_gateway_instruction(cb, "buy", gw_key, pricing["final_bdt"], pricing["final_usdt"], s, f"b_paid|{cid}|{qty}|{cpn_code}|{gw_key}")
        return

    if data.startswith("b_paid|"):
        _, cid, qty_s, cpn_code, gw_key = data.split("|", 4)
        qty = int(qty_s)
        c = get_category(cid)
        if not c:
            return
        cpn = get_coupon(cpn_code) if cpn_code else None
        pricing = compute_order_pricing(c, qty, s, cpn)
        user_states[uid] = {
            "step": "order_proof",
            "data": {
                "kind": "buy",
                "cat_id": cid,
                "cat_name": c.get("name"),
                "qty": qty,
                "subtotal": pricing["subtotal"],
                "discount": round(pricing["bulk_disc"] + pricing["cpn_disc"], 2),
                "final_bdt": pricing["final_bdt"],
                "final_usdt": pricing["final_usdt"],
                "coupon_code": cpn_code if cpn else "",
                "gateway": gw_key,
            },
        }
        await cb.answer()
        await safe_edit(
            cb,
            f"📸 <b>পেমেন্ট প্রুফ জমা দিন</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💵 পরিশোধযোগ্য: <b>{fmt_bdt(pricing['final_bdt'])}৳</b> ({pricing['final_usdt']} USDT)\n\n"
            f"অনুগ্রহ করে <b>পেমেন্ট স্ক্রিনশট (Photo)</b> অথবা <b>TrxID / Binance Order ID / TxHash</b> পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="back_home")]]),
        )
        return

    # --- ২) ভিডিও বিক্রি করুন ---
    if data == "m_sell":
        if udoc.get("ban_sell"):
            await cb.answer("🚫 আপনার বিক্রি করার সুবিধা সাময়িকভাবে বন্ধ।", show_alert=True)
            return
        await cb.answer()
        cats = [c for c in get_categories(only_active=True) if c.get("buying_open", True)]
        if not cats:
            await safe_edit(
                cb,
                "📤 <b>ভিডিও বিক্রি করুন</b>\n\nএই মুহূর্তে কোনো ক্যাটাগরিতে ভিডিও কেনা চালু নেই।",
                InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
            )
            return
        lines = ["📤 <b>ভিডিও বিক্রি করুন — ক্যাটাগরি বেছে নিন</b>\n━━━━━━━━━━━━━━━━━━\n"]
        rows = []
        for c in cats:
            cid = c["cat_id"]
            br = float(c.get("buy_price", 0))
            cap = int(c.get("stock_cap", 0))
            st = int(c.get("stock_count", 0))
            if cap > 0 and st >= cap:
                lines.append(f"• <b>{esc(c.get('name'))}</b> — স্টক পূর্ণ (সাময়িক বন্ধ)")
                continue
            lines.append(f"• <b>{esc(c.get('name'))}</b> — বট দেবে: <b>{fmt_bdt(br)}৳</b>/ভিডিও")
            rows.append([InlineKeyboardButton(f"📤 {c.get('name')} — {fmt_bdt(br)}৳/টি", callback_data=f"s_cat|{cid}")])
        rows.append([InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("s_cat|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if not c:
            return
        await cb.answer()
        br = float(c.get("buy_price", 0))
        min_dur = int(c.get("min_duration", 0))
        min_mb = float(c.get("min_size_mb", 0))
        max_batch = int(c.get("max_batch", 200))
        txt = (
            f"📤 <b>{esc(c.get('name'))} — ভিডিও বিক্রির অফার</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>প্রতি ভিডিওতে পাবেন:</b> <b>{fmt_bdt(br)} টাকা</b>\n"
            f"⏱ মিনিমাম সময়: {fmt_duration(min_dur) if min_dur > 0 else 'যেকোনো'}\n"
            f"📦 মিনিমাম সাইজ: {f'{min_mb} MB' if min_mb > 0 else 'যেকোনো'}\n"
            f"🔢 এক ব্যাচে সর্বোচ্চ: <b>{max_batch} টি</b> ভিডিও\n\n"
            f"<i>দাম ও নিয়ম পছন্দ হলে নিচের বাটনে ক্লিক করে সব ভিডিও একে একে বা একসাথে ফরোয়ার্ড করুন!</i>"
        )
        await safe_edit(
            cb,
            txt,
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("✅ হ্যাঁ, দাম পছন্দ — ভিডিও পাঠাবো", callback_data=f"s_start|{cid}")],
                    [InlineKeyboardButton("🔙 ক্যাটাগরি লিস্ট", callback_data="m_sell")],
                ]
            ),
        )
        return

    if data.startswith("s_start|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if not c:
            return
        await cb.answer("ব্যাচ শুরু হয়েছে! এখন ভিডিও পাঠান।")
        sent = await safe_send(
            client,
            uid,
            f"📥 <b>ভিডিও আপলোড লাইভ ড্যাশবোর্ড</b>\n"
            f"╭────────────────────\n"
            f"│ 📂 <b>ক্যাটাগরি:</b> {esc(c.get('name'))}\n"
            f"│ ⏳ <i>এখন আপনার ভিডিওগুলো Forward/Send করুন...</i>\n"
            f"├────────────────────\n"
            f"│ 📨 <b>মোট পাঠানো:</b> <b>0 টি</b>\n"
            f"│ ✅ <b>গৃহীত (নতুন):</b> <b>0 টি</b>\n"
            f"│ ⚠️ <b>ডুপ্লিকেট বাদ:</b> <b>0 টি</b>\n"
            f"│ 🚫 <b>ছোট/অযোগ্য বাদ:</b> <b>0 টি</b>\n"
            f"│ 💰 <b>সম্ভাব্য আয়:</b> <b>0 টাকা</b>\n"
            f"╰────────────────────\n"
            f"👇 সব ভিডিও দেওয়া হলে <b>এডমিন রিভিউতে পাঠান</b> চাপুন:",
            reply_markup=_sell_batch_kb(),
        )
        seller_batches[uid] = {
            "cat_id": cid,
            "cat_name": c.get("name"),
            "buy_price": float(c.get("buy_price", 0)),
            "videos": [],
            "seen_uniques": set(),
            "seen_fps": set(),
            "dups": 0,
            "rejected": 0,
            "status_msg_id": sent.id if sent else 0,
            "last_note": "",
        }
        user_states[uid] = {"step": "sell_upload", "data": {"cat_id": cid}}
        return

    if data == "s_more":
        await cb.answer("আরও ভিডিও পাঠাতে থাকুন — এই মেসেজেই লাইভ আপডেট হবে!")
        return

    if data == "s_cancel":
        t = batch_update_tasks.pop(f"sell:{uid}", None)
        if t:
            t.cancel()
        seller_batches.pop(uid, None)
        user_states.pop(uid, None)
        await cb.answer("❌ ব্যাচ বাতিল করা হয়েছে।")
        await safe_edit(cb, build_home_text(user, s), build_home_kb(uid, s))
        return

    if data == "s_submit":
        t = batch_update_tasks.pop(f"sell:{uid}", None)
        if t:
            t.cancel()
        batch = seller_batches.get(uid)
        if not batch or not batch.get("videos"):
            await cb.answer("⚠️ এখনো কোনো নতুন ভিডিও পাওয়া যায়নি!", show_alert=True)
            return
        await cb.answer("এডমিন রিভিউতে পাঠানো হচ্ছে...")
        seller_batches.pop(uid, None)
        user_states.pop(uid, None)

        sid = f"SUB{uuid.uuid4().hex[:7].upper()}"
        vids = batch["videos"]
        qty = len(vids)
        est = round(qty * float(batch["buy_price"]), 2)
        sub_doc = {
            "sub_id": sid,
            "user_id": uid,
            "user_name": f"{user.first_name or ''} {user.last_name or ''}".strip(),
            "username": user.username or "",
            "cat_id": batch["cat_id"],
            "cat_name": batch["cat_name"],
            "buy_price": float(batch["buy_price"]),
            "qty": qty,
            "approved_qty": 0,
            "est_amount": est,
            "dups_skipped": batch["dups"],
            "rejected_quality": batch["rejected"],
            "videos": vids,
            "status": "pending",
            "created_at": time.time(),
        }
        if db is not None:
            db.collection("market_submissions").document(sid).set(sub_doc)
        adjust_user_wallet(uid, "pending_balance", est)

        for rid in get_all_reviewer_ids():
            await _send_submission_review_card(client, rid, sub_doc)

        await safe_edit(
            cb,
            f"✅ <b>আপনার ভিডিও ব্যাচ এডমিন রিভিউতে পাঠানো হয়েছে!</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🆔 <b>Submission ID:</b> <code>{sid}</code>\n"
            f"📂 <b>ক্যাটাগরি:</b> {esc(batch['cat_name'])}\n"
            f"🎬 <b>মোট নতুন ভিডিও:</b> {qty} টি\n"
            f"💰 <b>সম্ভাব্য আয় (Pending):</b> <b>{fmt_bdt(est)} টাকা</b>\n\n"
            f"⏳ এডমিন প্রিভিউ করে অ্যাপ্রুভ করলেই সাথে সাথে আপনার উইথড্রঅ্যাবল ব্যালেন্সে টাকা যোগ হবে!",
            InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
        )
        return

    # --- ৩) ওয়ালেট, ডিপোজিট, উইথড্র ---
    if data == "m_wallet":
        await cb.answer()
        bal = float(udoc.get("balance", 0.0))
        pend = float(udoc.get("pending_balance", 0.0))
        rate = float(s.get("usdt_rate", 124.0))
        sold_cnt = int(udoc.get("total_sold", 0))
        badge = get_trust_badge(sold_cnt)
        nxt_info = get_next_trust_info(sold_cnt)
        txt = (
            f"💰 <b>আমার ওয়ালেট ও প্রোফাইল</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🆔 <b>ইউজার আইডি:</b> <code>{uid}</code>\n"
            f"🏅 <b>সেলার লেভেল:</b> {badge}\n"
            f"📈 <b>প্রগ্রেস:</b> {nxt_info}\n\n"
            f"💵 <b>উইথড্রঅ্যাবল ব্যালেন্স:</b> <b>{fmt_bdt(bal)}৳</b> (${fmt_usdt(bal, rate)})\n"
            f"⏳ <b>পেন্ডিং (রিভিউতে):</b> {fmt_bdt(pend)}৳\n"
            f"📈 <b>মোট আয়:</b> {fmt_bdt(udoc.get('total_earned', 0))}৳\n"
            f"🛒 <b>মোট খরচ:</b> {fmt_bdt(udoc.get('total_spent', 0))}৳\n"
            f"🎬 বিক্রি: <b>{sold_cnt}</b> টি | কেনা: <b>{udoc.get('total_bought', 0)}</b> টি\n\n"
            f"💱 <i>বর্তমান এক্সচেঞ্জ রেট: ১ USDT = {fmt_bdt(rate)}৳</i>"
        )
        await safe_edit(
            cb,
            txt,
            InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("➕ ব্যালেন্স ডিপোজিট", callback_data="m_deposit"),
                        InlineKeyboardButton("💸 টাকা তুলুন", callback_data="m_withdraw"),
                    ],
                    [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
                ]
            ),
        )
        return

    if data == "m_deposit":
        await cb.answer()
        user_states[uid] = {"step": "dep_amount", "data": {}}
        await safe_edit(
            cb,
            f"➕ <b>ওয়ালেট ব্যালেন্স ডিপোজিট</b>\n\n"
            f"আপনি কত টাকা ডিপোজিট করতে চান সংখ্যায় লিখুন (সর্বনিম্ন <code>20</code> টাকা):\n"
            f"<i>(বর্তমান রেট: ১ USDT = {fmt_bdt(s.get('usdt_rate', 124))}৳)</i>",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="m_wallet")]]),
        )
        return

    if data.startswith("d_pay|"):
        _, amt_s, gw_key = data.split("|", 2)
        amt = float(amt_s)
        usdt_amt = fmt_usdt(amt, s.get("usdt_rate", 124.0))
        await cb.answer()
        await _show_gateway_instruction(cb, "deposit", gw_key, amt, usdt_amt, s, f"d_paid|{amt}|{gw_key}")
        return

    if data.startswith("d_paid|"):
        _, amt_s, gw_key = data.split("|", 2)
        amt = float(amt_s)
        user_states[uid] = {
            "step": "order_proof",
            "data": {
                "kind": "deposit",
                "final_bdt": amt,
                "final_usdt": fmt_usdt(amt, s.get("usdt_rate", 124.0)),
                "gateway": gw_key,
            },
        }
        await cb.answer()
        await safe_edit(
            cb,
            f"📸 ডিপোজিট (<b>{fmt_bdt(amt)}৳</b>) এর <b>স্ক্রিনশট</b> অথবা <b>TrxID / TxHash</b> পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="m_wallet")]]),
        )
        return

    if data == "m_withdraw":
        await cb.answer()
        bal = float(udoc.get("balance", 0.0))
        min_w = float(s.get("min_withdraw", 100.0))
        fee_pct = float(s.get("withdraw_fee_pct", 0.0))
        if bal + 1e-6 < min_w:
            await safe_edit(
                cb,
                f"💸 <b>টাকা উত্তোলন (Withdraw)</b>\n\n"
                f"• আপনার ব্যালেন্স: <b>{fmt_bdt(bal)}৳</b>\n"
                f"• সর্বনিম্ন উইথড্র: <b>{fmt_bdt(min_w)}৳</b>\n\n"
                f"⚠️ টাকা তুলতে কমপক্ষে <b>{fmt_bdt(min_w)}৳</b> ব্যালেন্স থাকতে হবে। আরও ভিডিও বিক্রি করে আয় করুন!",
                InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("📤 ভিডিও বিক্রি করুন", callback_data="m_sell")],
                        [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
                    ]
                ),
            )
            return
        await safe_edit(
            cb,
            f"💸 <b>উইথড্র মেথড সিলেক্ট করুন</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"• উত্তোলনযোগ্য ব্যালেন্স: <b>{fmt_bdt(bal)}৳</b>\n"
            f"• সর্বনিম্ন: {fmt_bdt(min_w)}৳ | ফি: {fee_pct}%\n\n"
            f"কোন মাধ্যমে টাকা তুলতে চান বেছে নিন:",
            build_gateways_kb("w_gw", s),
        )
        return

    if data.startswith("w_gw|"):
        gw_key = data.split("|", 1)[1]
        await cb.answer()
        user_states[uid] = {"step": "wd_amount", "data": {"gateway": gw_key}}
        min_w = float(s.get("min_withdraw", 100.0))
        bal = float(udoc.get("balance", 0.0))
        await safe_edit(
            cb,
            f"💸 কত টাকা তুলতে চান সংখ্যায় লিখুন?\n"
            f"(সর্বনিম্ন <b>{fmt_bdt(min_w)}৳</b>, সর্বোচ্চ আপনার ব্যালেন্স <b>{fmt_bdt(bal)}৳</b>):",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="m_withdraw")]]),
        )
        return

    # --- ৪) অর্ডার হিস্ট্রি, লিডারবোর্ড, রেফারেল, রেট, কুপন, সাপোর্ট ---
    if data == "m_orders":
        await cb.answer()
        orders = []
        if db is not None:
            for doc in db.collection("market_orders").where("user_id", "==", uid).stream():
                orders.append(doc.to_dict() or {})
            orders.sort(key=lambda x: x.get("created_at", 0), reverse=True)
        lines = ["📦 <b>আমার সাম্প্রতিক অর্ডারসমূহ</b>\n━━━━━━━━━━━━━━━━━━"]
        rows = []
        if orders:
            st_map = {"pending": "⏳ পেন্ডিং", "approved": "✅ সম্পন্ন", "rejected": "❌ রিজেক্ট"}
            for o in orders[:8]:
                oid = o.get("order_id")
                k_lbl = f"{o.get('qty')}টি {o.get('cat_name')}" if o.get("kind") == "buy" else "ওয়ালেট ডিপোজিট"
                lines.append(f"• <code>{oid}</code> — {esc(k_lbl)} — {fmt_bdt(o.get('final_bdt'))}৳ ({st_map.get(o.get('status'), o.get('status'))})")
                if o.get("kind") == "buy":
                    rows.append([InlineKeyboardButton(f"⚠️ রিপোর্ট: {oid}", callback_data=f"rep_ord|{oid}")])
        else:
            lines.append("এখনো কোনো অর্ডার নেই।")
        rows.append([InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("rep_ord|"):
        oid = data.split("|", 1)[1]
        user_states[uid] = {"step": "support_msg", "data": {"order_id": oid}}
        await cb.answer()
        await safe_edit(
            cb,
            f"⚠️ অর্ডার <code>{oid}</code> সম্পর্কে আপনার সমস্যাটি বিস্তারিত লিখে পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="m_orders")]]),
        )
        return

    if data == "m_top":
        await cb.answer()
        users = []
        if db is not None:
            for doc in db.collection("market_users").stream():
                users.append(doc.to_dict() or {})
        top_s = sorted(users, key=lambda x: int(x.get("total_sold", 0)), reverse=True)[:5]
        top_b = sorted(users, key=lambda x: int(x.get("total_bought", 0)), reverse=True)[:5]
        s_lines = [f"{i}. {esc(u.get('name', 'User')[:12])} — <b>{u.get('total_sold', 0)}</b> টি" for i, u in enumerate(top_s, 1) if u.get("total_sold", 0) > 0]
        b_lines = [f"{i}. {esc(u.get('name', 'User')[:12])} — <b>{u.get('total_bought', 0)}</b> টি" for i, u in enumerate(top_b, 1) if u.get("total_bought", 0) > 0]
        txt = (
            "🏆 <b>টপ সেলার ও টপ বায়ার লিডারবোর্ড</b>\n━━━━━━━━━━━━━━━━━━\n"
            "<b>📤 সেরা সেলার:</b>\n" + ("\n".join(s_lines) or "এখনো ডাটা নেই") + "\n\n"
            "<b>🛒 সেরা বায়ার:</b>\n" + ("\n".join(b_lines) or "এখনো ডাটা নেই")
        )
        await safe_edit(cb, txt, InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]))
        return

    if data == "m_ref":
        await cb.answer()
        uname = GLOBAL_BOT_USERNAME or "YourBotUsername"
        txt = (
            f"🤝 <b>রেফারেল ও লাইফটাইম কমিশন</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"বন্ধুদের শেয়ার করুন আপনার লিংক:\n"
            f"<code>https://t.me/{uname}?start=ref_{uid}</code>\n\n"
            f"• বন্ধু ভিডিও কিনলেই: <b>{s.get('ref_buy_pct', 5)}% কমিশন</b>\n"
            f"• বন্ধু ভিডিও বিক্রি করলেই: <b>{s.get('ref_sell_pct', 3)}% বোনাস</b>\n\n"
            f"📊 মোট রেফার: <b>{udoc.get('referral_count', 0)} জন</b>\n"
            f"💰 রেফারেল আয়: <b>{fmt_bdt(udoc.get('referral_earnings', 0))}৳</b>"
        )
        await safe_edit(cb, txt, InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]))
        return

    if data == "m_rules":
        await cb.answer()
        cats = get_categories(only_active=True)
        rate_lines = []
        for c in cats:
            rate_lines.append(
                f"• <b>{esc(c.get('name'))}</b> — বিক্রি: {fmt_bdt(c.get('buy_price'))}৳ | কেনা: {fmt_bdt(c.get('sell_price'))}৳"
            )
        rate_block = ("\n\n💹 <b>বর্তমান ভিডিও রেট লিস্ট:</b>\n" + "\n".join(rate_lines)) if rate_lines else ""
        await safe_edit(
            cb,
            (s.get("rules_text") or DEFAULT_RULES) + rate_block,
            InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
        )
        return

    if data == "m_coupon":
        await cb.answer()
        user_states[uid] = {"step": "check_coupon", "data": {}}
        await safe_edit(
            cb,
            "🎟 আপনার কুপন কোডটি লিখে পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
        )
        return

    if data == "m_support":
        await cb.answer()
        user_states[uid] = {"step": "support_msg", "data": {}}
        await safe_edit(
            cb,
            "🆘 আপনার সমস্যা বা প্রশ্ন লিখে পাঠান (টেক্সট বা স্ক্রিনশট):",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="back_home")]]),
        )
        return

    # --- নতুন প্রো ইউজার ফিচার: ডেইলি বোনাস, লাইভ রেট বোর্ড, অ্যালার্ট টগল ---
    if data == "m_daily":
        if not s.get("daily_bonus_enabled", True):
            await cb.answer("এই মুহূর্তে ডেইলি বোনাস বন্ধ আছে।", show_alert=True)
            return
        now = time.time()
        last_ts = float(udoc.get("last_daily_ts", 0.0))
        if now - last_ts < 86400:
            rem_h = int((86400 - (now - last_ts)) // 3600)
            rem_m = int(((86400 - (now - last_ts)) % 3600) // 60)
            await cb.answer(f"⏳ পরের বোনাস {rem_h}ঘ {rem_m}মি পরে নিতে পারবেন!", show_alert=True)
            return
        streak = int(udoc.get("daily_streak", 0))
        streak = (streak + 1) if (now - last_ts <= 172800 and last_ts > 0) else 1
        base_b = float(s.get("daily_bonus_amount", 1.0))
        bonus_amt = base_b
        streak_msg = ""
        if streak % 7 == 0:
            extra = float(s.get("daily_streak_bonus", 5.0))
            bonus_amt += extra
            streak_msg = f"\n🔥 <b>৭ দিনের স্ট্রিক বোনাস:</b> +{fmt_bdt(extra)}৳!"
        if db is not None:
            db.collection("market_users").document(str(uid)).set(
                {
                    "last_daily_ts": now,
                    "daily_streak": streak,
                    "balance": firestore.Increment(round(bonus_amt, 2)),
                    "total_earned": firestore.Increment(round(bonus_amt, 2)),
                },
                merge=True,
            )
        await cb.answer(f"🎁 +{fmt_bdt(bonus_amt)}৳ ডেইলি বোনাস যোগ হয়েছে!", show_alert=True)
        await safe_edit(
            cb,
            f"🎁 <b>ডেইলি চেক-ইন বোনাস সফল!</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>প্রাপ্ত বোনাস:</b> <b>+{fmt_bdt(bonus_amt)} টাকা</b>\n"
            f"🔥 <b>টানা লগইন স্ট্রিক:</b> <b>{streak} দিন</b>{streak_msg}\n\n"
            f"প্রতিদিন লগইন করে বোনাস নিন — ৭ম দিনে পাবেন এক্সট্রা রিওয়ার্ড!",
            InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
        )
        return

    if data == "m_rates":
        await cb.answer()
        cats = get_categories(only_active=True)
        rate = float(s.get("usdt_rate", 124.0))
        lines = [
            "📊 <b>লাইভ মার্কেট রেট ও স্টক বোর্ড</b>",
            f"💱 <i>১ USDT = {fmt_bdt(rate)}৳</i>",
            "━━━━━━━━━━━━━━━━━━",
        ]
        if cats:
            for c in cats:
                st_cnt = int(c.get("stock_count", 0))
                buy_p = float(c.get("buy_price", 0))
                sell_p = float(c.get("sell_price", 0))
                b_open = "🟢" if c.get("buying_open", True) else "🔴"
                lines.append(
                    f"{b_open} <b>{esc(c.get('name'))}</b> — স্টক: <b>{st_cnt:,}</b> টি\n"
                    f"   └ বিক্রি: <b>{fmt_bdt(buy_p)}৳</b> | কেনা: <b>{fmt_bdt(sell_p)}৳</b>"
                )
        else:
            lines.append("এখনো কোনো ক্যাটাগরি যুক্ত করা হয়নি।")
        await safe_edit(
            cb,
            "\n".join(lines),
            InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("🛒 কিনুন", callback_data="m_buy"),
                        InlineKeyboardButton("📤 বিক্রি করুন", callback_data="m_sell"),
                    ],
                    [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
                ]
            ),
        )
        return

    if data == "m_toggle_alert":
        new_val = not bool(udoc.get("live_alerts_on", True))
        if db is not None:
            db.collection("market_users").document(str(uid)).set({"live_alerts_on": new_val}, merge=True)
        await cb.answer(f"🔔 লাইভ অ্যালার্ট {'চালু (ON)' if new_val else 'বন্ধ (OFF)'} করা হয়েছে!")
        await safe_edit(cb, build_home_text(user, s), build_home_kb(uid, s))
        return

    if data == "mute_live":
        if db is not None:
            db.collection("market_users").document(str(uid)).set({"live_alerts_on": False}, merge=True)
        await cb.answer("🔕 লাইভ বাই-সেল অ্যালার্ট বন্ধ করা হয়েছে! মেনু থেকে আবার অন করতে পারবেন।", show_alert=True)
        return

    # ================= রিভিউয়ার / মডারেটর ও এডমিন কলব্যাক =================
    if not is_reviewer(uid):
        await cb.answer("⛔ শুধুমাত্র এডমিনের জন্য।", show_alert=True)
        return

    # --- ভিডিও সাবমিশন রিভিউ (মডারেটরও পারবে) ---
    if data == "adm_subs":
        await cb.answer()
        subs = []
        if db is not None:
            for doc in db.collection("market_submissions").where("status", "==", "pending").stream():
                subs.append(doc.to_dict() or {})
            subs.sort(key=lambda x: x.get("created_at", 0), reverse=True)
        if not subs:
            await safe_edit(
                cb,
                "✅ <b>কোনো পেন্ডিং ভিডিও রিভিউ নেই!</b>",
                InlineKeyboardMarkup([[InlineKeyboardButton("🔙 প্যানেল", callback_data="adm_home" if is_admin(uid) else "back_home")]]),
            )
            return
        rows = []
        lines = [f"⏳ <b>পেন্ডিং ভিডিও ব্যাচ ({len(subs)} টি)</b>\n━━━━━━━━━━━━━━━━━━"]
        for sb in subs[:12]:
            sid = sb["sub_id"]
            lines.append(f"• <code>{sid}</code> | {esc(sb.get('cat_name'))} | {sb.get('qty')} টি ({fmt_bdt(sb.get('est_amount'))}৳)")
            rows.append([InlineKeyboardButton(f"🔍 রিভিউ: {sid} ({sb.get('qty')}টি)", callback_data=f"sb_view|{sid}")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home" if is_admin(uid) else "back_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("sb_view|"):
        sid = data.split("|", 1)[1]
        await cb.answer()
        if db is None:
            return
        doc = db.collection("market_submissions").document(sid).get()
        if doc.exists:
            await _send_submission_review_card(client, uid, doc.to_dict() or {})
        return

    if data.startswith("sb_prev|"):
        sid = data.split("|", 1)[1]
        await cb.answer("প্রিভিউ ভিডিও পাঠানো হচ্ছে...")
        await _send_submission_preview(client, uid, sid)
        return

    if data.startswith("sb_clean|"):
        sid = data.split("|", 1)[1]
        mids = preview_cleanup_map.pop(sid, [])
        if mids:
            try:
                await client.delete_messages(uid, mids)
            except Exception:
                pass
        await cb.answer(f"🗑 {len(mids)}টি প্রিভিউ মেসেজ ডিলিট হয়েছে!")
        return

    if data.startswith("sb_ok|"):
        sid = data.split("|", 1)[1]
        await _approve_submission(client, cb, sid, approved_qty=None, settings=s)
        return

    if data.startswith("sb_part|"):
        sid = data.split("|", 1)[1]
        admin_states[uid] = {"step": "sub_partial", "data": {"sub_id": sid}}
        await cb.answer()
        await client.send_message(uid, f"✂️ <code>{sid}</code> এর কতটি ভালো ভিডিও অ্যাপ্রুভ করবেন সংখ্যায় লিখুন:")
        return

    if data.startswith("sb_no|"):
        sid = data.split("|", 1)[1]
        admin_states[uid] = {"step": "sub_reject", "data": {"sub_id": sid}}
        await cb.answer()
        await client.send_message(uid, f"❌ <code>{sid}</code> রিজেক্ট করার কারণ লিখুন:")
        return

    if data.startswith("msg_u|"):
        tuid = int(data.split("|", 1)[1])
        admin_states[uid] = {"step": "msg_user", "data": {"target_uid": tuid}}
        await cb.answer()
        await client.send_message(uid, f"💬 ইউজার <code>{tuid}</code>-কে পাঠানোর মেসেজ লিখুন:")
        return

    # --- নিচেরগুলো শুধুমাত্র পূর্ণ এডমিনের জন্য ---
    if not is_admin(uid):
        await cb.answer("⛔ এই অপশনটি শুধুমাত্র মূল এডমিনের জন্য।", show_alert=True)
        return

    if data == "adm_home":
        admin_states.pop(uid, None)
        await cb.answer()
        await show_admin_panel(client, uid, cb)
        return

    # --- পেমেন্ট ও ডিপোজিট কিউ ---
    if data == "adm_orders":
        await cb.answer()
        ords = []
        if db is not None:
            for doc in db.collection("market_orders").where("status", "==", "pending").stream():
                ords.append(doc.to_dict() or {})
            ords.sort(key=lambda x: x.get("created_at", 0), reverse=True)
        if not ords:
            await safe_edit(cb, "✅ কোনো পেন্ডিং পেমেন্ট অর্ডার নেই।", InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]))
            return
        rows = []
        lines = [f"💳 <b>পেন্ডিং অর্ডার/ডিপোজিট ({len(ords)} টি)</b>\n━━━━━━━━━━━━━━━━━━"]
        for o in ords[:12]:
            oid = o["order_id"]
            lbl = f"{o.get('qty')}টি {o.get('cat_name')}" if o.get("kind") == "buy" else "ডিপোজিট"
            lines.append(f"• <code>{oid}</code> — {esc(lbl)} — {fmt_bdt(o.get('final_bdt'))}৳")
            rows.append([InlineKeyboardButton(f"🔍 রিভিউ {oid}", callback_data=f"ord_view|{oid}")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("ord_view|"):
        oid = data.split("|", 1)[1]
        await cb.answer()
        if db is not None:
            doc = db.collection("market_orders").document(oid).get()
            if doc.exists:
                await _send_order_review_card(client, uid, doc.to_dict() or {}, s)
        return

    if data.startswith("ord_ok|"):
        oid = data.split("|", 1)[1]
        await _approve_order(client, cb, oid, s)
        return

    if data.startswith("ord_no|"):
        oid = data.split("|", 1)[1]
        admin_states[uid] = {"step": "ord_reject", "data": {"order_id": oid}}
        await cb.answer()
        await client.send_message(uid, f"❌ অর্ডার <code>{oid}</code> রিজেক্ট করার কারণ লিখুন:")
        return

    # --- উইথড্র কিউ ---
    if data == "adm_wds":
        await cb.answer()
        wds = []
        if db is not None:
            for doc in db.collection("market_withdrawals").where("status", "==", "pending").stream():
                wds.append(doc.to_dict() or {})
            wds.sort(key=lambda x: x.get("created_at", 0), reverse=True)
        if not wds:
            await safe_edit(cb, "✅ কোনো পেন্ডিং উইথড্র রিকোয়েস্ট নেই।", InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]))
            return
        rows = []
        lines = [f"💸 <b>পেন্ডিং উইথড্র ({len(wds)} টি)</b>\n━━━━━━━━━━━━━━━━━━"]
        for w in wds[:12]:
            wid = w["wd_id"]
            lines.append(f"• <code>{wid}</code> — {fmt_bdt(w.get('net_amount'))}৳ ({w.get('gateway')})")
            rows.append([InlineKeyboardButton(f"🔍 পেআউট {wid}", callback_data=f"wd_view|{wid}")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data.startswith("wd_view|"):
        wid = data.split("|", 1)[1]
        await cb.answer()
        if db is not None:
            doc = db.collection("market_withdrawals").document(wid).get()
            if doc.exists:
                await _send_wd_review_card(client, uid, doc.to_dict() or {}, s)
        return

    if data.startswith("wd_ok|"):
        wid = data.split("|", 1)[1]
        admin_states[uid] = {"step": "wd_paid_trx", "data": {"wd_id": wid}}
        await cb.answer()
        await client.send_message(uid, f"✅ উইথড্র <code>{wid}</code> পেমেন্টের <b>TrxID / TxHash</b> লিখে পাঠান (প্রুফ চ্যানেলে পোস্ট হবে):")
        return

    if data.startswith("wd_no|"):
        wid = data.split("|", 1)[1]
        admin_states[uid] = {"step": "wd_reject", "data": {"wd_id": wid}}
        await cb.answer()
        await client.send_message(uid, f"❌ উইথড্র <code>{wid}</code> রিজেক্ট করার কারণ লিখুন (টাকা ইউজারের ওয়ালেটে অটো রিফান্ড হবে):")
        return

    # --- ক্যাটাগরি ম্যানেজার ---
    if data == "adm_cats":
        await cb.answer()
        cats = get_categories(only_active=False)
        lines = ["📂 <b>ক্যাটাগরি ও ডুয়াল প্রাইসিং</b>\n━━━━━━━━━━━━━━━━━━"]
        rows = []
        for c in cats:
            cid = c["cat_id"]
            st_lbl = "✅" if c.get("active", True) else "⛔"
            lines.append(
                f"{st_lbl} <b>{esc(c.get('name'))}</b> — স্টক: {c.get('stock_count', 0)}\n"
                f"   কেনা (সেলার): {fmt_bdt(c.get('buy_price'))}৳ | বিক্রি (বায়ার): {fmt_bdt(c.get('sell_price'))}৳"
            )
            rows.append([InlineKeyboardButton(f"⚙️ ম্যানেজ: {c.get('name')}", callback_data=f"cat_m|{cid}")])
        rows.append([InlineKeyboardButton("➕ নতুন ক্যাটাগরি তৈরি করুন", callback_data="cat_add")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data == "cat_add":
        await cb.answer()
        admin_states[uid] = {"step": "cat_add_name", "data": {}}
        await safe_edit(cb, "➕ নতুন ক্যাটাগরির <b>নাম</b> লিখুন (যেমন: <code>মুভি</code> বা <code>নাটক</code>):", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cats")]]))
        return

    if data.startswith("cat_m|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if not c:
            return
        await cb.answer()
        txt = (
            f"⚙️ <b>ক্যাটাগরি: {esc(c.get('name'))}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"• স্টক: <b>{c.get('stock_count', 0)} টি</b> | স্ট্যাটাস: {'✅ চালু' if c.get('active', True) else '⛔ বন্ধ'}\n"
            f"• ইউজারের বিক্রি (Buy Rate): <b>{fmt_bdt(c.get('buy_price'))}৳</b>\n"
            f"• কাস্টমারের কেনা (Sell Rate): <b>{fmt_bdt(c.get('sell_price'))}৳</b>\n"
            f"• ভিডিও কেনা (Seller Submit): {'✅ চালু' if c.get('buying_open', True) else '⛔ বন্ধ'}\n"
            f"• মিনিমাম সময়: {c.get('min_duration', 0)} সে. | সাইজ: {c.get('min_size_mb', 0)} MB\n"
            f"• স্টক ক্যাপ: {c.get('stock_cap', 0) or 'আনলিমিটেড'}"
        )
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("✏️ Buy Rate", callback_data=f"cat_e|{cid}|buy_price"),
                    InlineKeyboardButton("✏️ Sell Rate", callback_data=f"cat_e|{cid}|sell_price"),
                ],
                [
                    InlineKeyboardButton("⚡ অটো ২× প্রাইস সেট", callback_data=f"cat_2x|{cid}"),
                    InlineKeyboardButton("🔁 কেনা ON/OFF", callback_data=f"cat_tb|{cid}"),
                ],
                [
                    InlineKeyboardButton("⏱ মিন সময়", callback_data=f"cat_e|{cid}|min_duration"),
                    InlineKeyboardButton("📦 মিন MB", callback_data=f"cat_e|{cid}|min_size_mb"),
                ],
                [
                    InlineKeyboardButton("🎯 স্টক ক্যাপ", callback_data=f"cat_e|{cid}|stock_cap"),
                    InlineKeyboardButton("🔁 চালু/বন্ধ", callback_data=f"cat_ta|{cid}"),
                ],
                [InlineKeyboardButton("🗑 ক্যাটাগরি ডিলিট", callback_data=f"cat_del|{cid}")],
                [InlineKeyboardButton("🔙 ক্যাটাগরি লিস্ট", callback_data="adm_cats")],
            ]
        )
        await safe_edit(cb, txt, kb)
        return

    if data.startswith("cat_e|"):
        _, cid, field = data.split("|", 2)
        admin_states[uid] = {"step": "cat_edit_field", "data": {"cat_id": cid, "field": field}}
        await cb.answer()
        await safe_edit(cb, f"✏️ <code>{field}</code> এর নতুন মান (সংখ্যা) লিখে পাঠান:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data=f"cat_m|{cid}")]]))
        return

    if data.startswith("cat_2x|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if c and db is not None:
            new_sell = round(float(c.get("buy_price", 0)) * 2.0, 2)
            db.collection("market_categories").document(cid).set({"sell_price": new_sell}, merge=True)
            invalidate_categories_cache()
            await cb.answer(f"⚡ Sell Price অটো ২× ({fmt_bdt(new_sell)}৳) সেট হয়েছে!")
            cb.data = f"cat_m|{cid}"
            await on_callback(client, cb)
        return

    if data.startswith("cat_tb|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if c and db is not None:
            db.collection("market_categories").document(cid).set({"buying_open": not c.get("buying_open", True)}, merge=True)
            invalidate_categories_cache()
            await cb.answer("✅ আপডেট হয়েছে!")
            cb.data = f"cat_m|{cid}"
            await on_callback(client, cb)
        return

    if data.startswith("cat_ta|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if c and db is not None:
            db.collection("market_categories").document(cid).set({"active": not c.get("active", True)}, merge=True)
            invalidate_categories_cache()
            await cb.answer("✅ আপডেট হয়েছে!")
            cb.data = f"cat_m|{cid}"
            await on_callback(client, cb)
        return

    if data.startswith("cat_del|"):
        cid = data.split("|", 1)[1]
        if db is not None:
            db.collection("market_categories").document(cid).delete()
            invalidate_categories_cache()
        await cb.answer("🗑 ক্যাটাগরি ডিলিট হয়েছে!", show_alert=True)
        cb.data = "adm_cats"
        await on_callback(client, cb)
        return

    # --- এডমিন ডাইরেক্ট স্টক আপলোড ---
    if data == "adm_bulk":
        await cb.answer()
        cats = get_categories(only_active=False)
        if not cats:
            await safe_edit(cb, "আগে একটি ক্যাটাগরি তৈরি করুন!", InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]))
            return
        rows = [[InlineKeyboardButton(f"📤 {c.get('name')}", callback_data=f"blk_cat|{c['cat_id']}")] for c in cats]
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "কোন ক্যাটাগরিতে সরাসরি স্টক আপলোড করবেন?", InlineKeyboardMarkup(rows))
        return

    if data.startswith("blk_cat|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        await cb.answer("ডাইরেক্ট আপলোড চালু!")
        admin_bulk_batches[uid] = {
            "cat_id": cid,
            "cat_name": c.get("name"),
            "videos": [],
            "seen_uniques": set(),
            "seen_fps": set(),
            "dups": 0,
            "status_msg_id": cb.message.id,
            "last_note": "",
        }
        admin_states[uid] = {"step": "adm_bulk_upload", "data": {"cat_id": cid}}
        await safe_edit(
            cb,
            _render_batch_status_text(admin_bulk_batches[uid], is_bulk=True),
            _bulk_batch_kb(),
        )
        return

    if data == "blk_cancel":
        t = batch_update_tasks.pop(f"blk:{uid}", None)
        if t:
            t.cancel()
        admin_bulk_batches.pop(uid, None)
        admin_states.pop(uid, None)
        await cb.answer("বাতিল হয়েছে।")
        await show_admin_panel(client, uid, cb)
        return

    if data == "blk_save":
        t = batch_update_tasks.pop(f"blk:{uid}", None)
        if t:
            t.cancel()
        b = admin_bulk_batches.pop(uid, None)
        admin_states.pop(uid, None)
        if not b or not b.get("videos"):
            await cb.answer("কোনো ভিডিও পাওয়া যায়নি!", show_alert=True)
            return
        await cb.answer("স্টকে সেভ হচ্ছে...")
        saved_n = await _commit_videos_to_stock(client, b["cat_id"], b["videos"], seller_id=uid, settings=s)
        log_audit(uid, "bulk_upload", b["cat_id"], f"{saved_n} videos added to {b['cat_name']}")
        await safe_edit(
            cb,
            f"✅ <b>{saved_n} টি নতুন ভিডিও সরাসরি <u>{esc(b['cat_name'])}</u> স্টকে যুক্ত হয়েছে!</b>",
            InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]),
        )
        return

    # --- চ্যানেল থেকে অটো ইম্পোর্ট (bot.py ব্রিজ) ---
    if data == "adm_imp":
        await cb.answer()
        cats = get_categories(only_active=False)
        if not cats:
            await safe_edit(cb, "আগে একটি ক্যাটাগরি তৈরি করুন!", InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]))
            return
        rows = [[InlineKeyboardButton(f"📥 {c.get('name')} (স্টক: {int(c.get('stock_count', 0)):,})", callback_data=f"imp_cat|{c['cat_id']}")] for c in cats]
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(
            cb,
            "📥 <b>চ্যানেল / bot.py থেকে অটো ইম্পোর্ট</b>\n"
            "━━━━━━━━━━━━━━━━━━\n"
            "যে ক্যাটাগরিতে সব ভিডিও যুক্ত করতে চান সেটি সিলেক্ট করুন:\n"
            "<i>(আগে নিশ্চিত করুন প্রাইভেট চ্যানেলটিতে এই বট Admin হিসেবে যুক্ত আছে।)</i>",
            InlineKeyboardMarkup(rows),
        )
        return

    if data.startswith("imp_cat|"):
        cid = data.split("|", 1)[1]
        c = get_category(cid)
        if not c:
            await cb.answer("ক্যাটাগরি পাওয়া যায়নি!", show_alert=True)
            return
        await cb.answer()
        admin_states[uid] = {
            "step": "imp_wait_source",
            "data": {"cat_id": cid, "cat_name": c.get("name", cid), "first_msg": 0, "chat_id": 0},
        }
        await safe_edit(
            cb,
            f"📥 <b>ইম্পোর্ট টার্গেট: {esc(c.get('name'))}</b>\n"
            "━━━━━━━━━━━━━━━━━━\n"
            "<b>২টি যেকোনো সহজ উপায়ে সোর্স দিন:</b>\n\n"
            "1️⃣ <b>সবচেয়ে সহজ:</b> <code>bot.py</code> থেকে পাওয়া ১ লাইনের কোডটি পেস্ট করুন:\n"
            "   যেমন: <code>-1001234567890 12 3118</code>\n\n"
            "2️⃣ অথবা চ্যানেল থেকে <b>প্রথম ভিডিওটি</b> এখানে ফরোয়ার্ড করুন (তারপর শেষ ভিডিওটি চাইবে)।",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_home")]]),
        )
        return

    if data.startswith("imp_min|"):
        min_m = float(data.split("|", 1)[1])
        st = admin_states.get(uid)
        if not st or st.get("step") != "imp_wait_min":
            await cb.answer("সেশন শেষ! আবার শুরু করুন।", show_alert=True)
            return
        sd = st["data"]
        admin_states.pop(uid, None)
        await cb.answer("ইম্পোর্ট শুরু হচ্ছে...")
        asyncio.create_task(
            _run_channel_import_task(
                client,
                cb.message,
                uid,
                sd["cat_id"],
                sd["cat_name"],
                int(sd["chat_id"]),
                int(sd["start_id"]),
                int(sd["end_id"]),
                min_m,
            )
        )
        return

    if data == "imp_stop":
        if uid in channel_import_controls:
            channel_import_controls[uid]["stop"] = True
            await cb.answer("⏹️ ইম্পোর্ট থামানো হচ্ছে...")
        else:
            await cb.answer("কোনো রানিং ইম্পোর্ট নেই।")
        return

    # --- গেটওয়ে ও Binance সেটিংস ---
    if data == "adm_gws":
        await cb.answer()
        gws = s.get("gateways", DEFAULT_GATEWAYS)
        lines = [
            f"💰 <b>পেমেন্ট গেটওয়ে ও Binance USDT সেটিংস</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💵 <b>ডলার রেট:</b> <b>১ USDT = {fmt_bdt(s.get('usdt_rate', 124))}৳</b>\n"
        ]
        rows = [[InlineKeyboardButton(f"💵 USDT রেট পরিবর্তন ({fmt_bdt(s.get('usdt_rate', 124))}৳)", callback_data="gw_rate")]]
        for gk in ("bkash", "nagad", "rocket", "upay", "binance_pay", "usdt_bep20", "usdt_trc20", "usdt_erc20"):
            g = gws.get(gk, DEFAULT_GATEWAYS[gk])
            st = "✅ ON" if g.get("enabled", True) else "⛔ OFF"
            lines.append(f"• <b>{g['name']}:</b> <code>{esc(g.get('address'))}</code> ({st})")
            rows.append(
                [
                    InlineKeyboardButton(f"✏️ {g['name']}", callback_data=f"gw_ed|{gk}"),
                    InlineKeyboardButton(st, callback_data=f"gw_tg|{gk}"),
                ]
            )
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data == "gw_rate":
        admin_states[uid] = {"step": "set_setting_float", "data": {"key": "usdt_rate", "back": "adm_gws"}}
        await cb.answer()
        await safe_edit(cb, "💵 ১ USDT = কত টাকা হবে লিখুন (যেমন: <code>124</code>):", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_gws")]]))
        return

    if data.startswith("gw_ed|"):
        gk = data.split("|", 1)[1]
        admin_states[uid] = {"step": "set_gw_addr", "data": {"gw_key": gk}}
        await cb.answer()
        await safe_edit(
            cb,
            f"✏️ <b>{DEFAULT_GATEWAYS[gk]['name']}</b> এর নতুন নাম্বার / Pay ID / Wallet Address পাঠান:",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_gws")]]),
        )
        return

    if data.startswith("gw_tg|"):
        gk = data.split("|", 1)[1]
        gws = s.get("gateways", DEFAULT_GATEWAYS)
        gws[gk]["enabled"] = not gws[gk].get("enabled", True)
        save_settings({"gateways": gws})
        await cb.answer("✅ আপডেট হয়েছে!")
        cb.data = "adm_gws"
        await on_callback(client, cb)
        return

    # --- জেনারেল সেটিংস ও প্রটেক্ট লক ---
    if data == "adm_cfg":
        await cb.answer()
        prot = bool(s.get("protect_content", True))
        live_on = bool(s.get("live_feed_enabled", True))
        daily_on = bool(s.get("daily_bonus_enabled", True))
        maint_on = bool(s.get("maintenance_mode", False))
        txt = (
            f"⚙️ <b>জেনারেল, উইথড্র ও প্রটেকশন সেটিংস</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"• ভিডিও ফরোয়ার্ড/ডাউনলোড লক: <b>{'ON 🔒 (Protected)' if prot else 'OFF 🔓 (Open)'}</b>\n"
            f"• লাইভ বাই-সেল অ্যালার্ট ফিড: <b>{'ON 🔔' if live_on else 'OFF 🔕'}</b>\n"
            f"• ডেইলি বোনাস: <b>{'ON' if daily_on else 'OFF'}</b> ({fmt_bdt(s.get('daily_bonus_amount', 1))}৳ | ৭ দিন: +{fmt_bdt(s.get('daily_streak_bonus', 5))}৳)\n"
            f"• মেইনটেন্যান্স মোড: <b>{'ON 🛠️' if maint_on else 'OFF ✅'}</b>\n"
            f"• মিনিমাম উইথড্র: <b>{fmt_bdt(s.get('min_withdraw', 100))}৳</b> | ফি: <b>{s.get('withdraw_fee_pct', 0)}%</b>\n"
            f"• রেফারেল: বায়ার <b>{s.get('ref_buy_pct', 5)}%</b> | সেলার <b>{s.get('ref_sell_pct', 3)}%</b>\n"
            f"• বাল্ক ছাড়: ৫০+ এ <b>{s.get('bulk_discount_50_pct', 5)}%</b> | ১০০+ এ <b>{s.get('bulk_discount_100_pct', 10)}%</b>\n"
            f"• স্টোরেজ চ্যানেল ID: <code>{s.get('storage_channel_id', 0)}</code>\n"
            f"• প্রুফ চ্যানেল ID: <code>{s.get('proof_channel_id', 0)}</code>"
        )
        kb = InlineKeyboardMarkup(
            [
                [InlineKeyboardButton(f"🔒 ফরোয়ার্ড/ডাউনলোড লক: {'ON ✅' if prot else 'OFF ⛔'}", callback_data="cfg_prot")],
                [
                    InlineKeyboardButton(f"🔔 লাইভ ফিড: {'ON' if live_on else 'OFF'}", callback_data="cfg_live"),
                    InlineKeyboardButton(f"🎁 ডেইলি বোনাস: {'ON' if daily_on else 'OFF'}", callback_data="cfg_daily"),
                ],
                [
                    InlineKeyboardButton(f"🛠️ মেইনটেন্যান্স: {'ON' if maint_on else 'OFF'}", callback_data="cfg_maint"),
                    InlineKeyboardButton("🎁 ডেইলি বোনাস রেট", callback_data="cfg_f|daily_bonus_amount"),
                    InlineKeyboardButton("🔥 ৭ দিন স্ট্রিক রেট", callback_data="cfg_f|daily_streak_bonus"),
                ],
                [
                    InlineKeyboardButton("💸 মিন উইথড্র", callback_data="cfg_f|min_withdraw"),
                    InlineKeyboardButton("💸 উইথড্র ফি %", callback_data="cfg_f|withdraw_fee_pct"),
                ],
                [
                    InlineKeyboardButton("🤝 রেফ বায়ার %", callback_data="cfg_f|ref_buy_pct"),
                    InlineKeyboardButton("🤝 রেফ সেলার %", callback_data="cfg_f|ref_sell_pct"),
                ],
                [
                    InlineKeyboardButton("🎁 ৫০+ ছাড় %", callback_data="cfg_f|bulk_discount_50_pct"),
                    InlineKeyboardButton("🎁 ১০০+ ছাড় %", callback_data="cfg_f|bulk_discount_100_pct"),
                ],
                [
                    InlineKeyboardButton("🗄 স্টোরেজ চ্যানেল", callback_data="cfg_st_ch"),
                    InlineKeyboardButton("📢 প্রুফ চ্যানেল", callback_data="cfg_pr_ch"),
                ],
                [
                    InlineKeyboardButton("👋 ওয়েলকাম এডিট", callback_data="cfg_txt|welcome_text"),
                    InlineKeyboardButton("📜 নিয়মাবলী এডিট", callback_data="cfg_txt|rules_text"),
                ],
                [InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")],
            ]
        )
        await safe_edit(cb, txt, kb)
        return

    if data == "cfg_prot":
        save_settings({"protect_content": not bool(s.get("protect_content", True))})
        await cb.answer("✅ প্রটেক্ট লক টগল হয়েছে!")
        cb.data = "adm_cfg"
        await on_callback(client, cb)
        return

    if data == "cfg_live":
        save_settings({"live_feed_enabled": not bool(s.get("live_feed_enabled", True))})
        await cb.answer("✅ লাইভ ফিড টগল হয়েছে!")
        cb.data = "adm_cfg"
        await on_callback(client, cb)
        return

    if data == "cfg_daily":
        save_settings({"daily_bonus_enabled": not bool(s.get("daily_bonus_enabled", True))})
        await cb.answer("✅ ডেইলি বোনাস টগল হয়েছে!")
        cb.data = "adm_cfg"
        await on_callback(client, cb)
        return

    if data == "cfg_maint":
        save_settings({"maintenance_mode": not bool(s.get("maintenance_mode", False))})
        await cb.answer("✅ মেইনটেন্যান্স মোড টগল হয়েছে!")
        cb.data = "adm_cfg"
        await on_callback(client, cb)
        return

    if data == "adm_audit":
        await cb.answer()
        logs = []
        if db is not None:
            try:
                logs = [d.to_dict() or {} for d in db.collection("market_audit_logs").stream()]
                logs.sort(key=lambda x: x.get("ts", 0), reverse=True)
            except Exception:
                pass
        lines = ["🕵️ <b>এডমিন অডিট লগ (সর্বশেষ ১৫টি)</b>\n━━━━━━━━━━━━━━━━━━"]
        if logs:
            for lg in logs[:15]:
                lines.append(
                    f"• <code>{esc(lg.get('target_id'))}</code> — <b>{esc(lg.get('action'))}</b>\n"
                    f"  └ {esc(lg.get('details'))} (by <code>{lg.get('actor_id')}</code> | {format_bd_time(lg.get('ts'))})"
                )
        else:
            lines.append("এখনো কোনো অডিট লগ নেই।")
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]))
        return

    if data.startswith("cfg_f|"):
        key = data.split("|", 1)[1]
        admin_states[uid] = {"step": "set_setting_float", "data": {"key": key, "back": "adm_cfg"}}
        await cb.answer()
        await safe_edit(cb, f"✏️ <code>{key}</code> এর নতুন সংখ্যা মান লিখুন:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cfg")]]))
        return

    if data.startswith("cfg_txt|"):
        key = data.split("|", 1)[1]
        admin_states[uid] = {"step": "set_setting_text", "data": {"key": key}}
        await cb.answer()
        await safe_edit(cb, f"✏️ নতুন <code>{key}</code> টেক্সট লিখে পাঠান:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cfg")]]))
        return

    if data == "cfg_st_ch":
        admin_states[uid] = {"step": "set_storage_ch", "data": {}}
        await cb.answer()
        await safe_edit(cb, "🗄 প্রাইভেট স্টোরেজ চ্যানেলের ID পাঠান অথবা চ্যানেল থেকে একটি মেসেজ ফরোয়ার্ড করুন:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cfg")]]))
        return

    if data == "cfg_pr_ch":
        admin_states[uid] = {"step": "set_proof_ch_id", "data": {}}
        await cb.answer()
        await safe_edit(cb, "📢 পেমেন্ট প্রুফ চ্যানেলের ID পাঠান অথবা ফরোয়ার্ড করুন:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cfg")]]))
        return

    # --- কুপন ম্যানেজার ---
    if data == "adm_cpns":
        await cb.answer()
        cpns = [doc.to_dict() or {} for doc in db.collection("market_coupons").stream()] if db is not None else []
        lines = ["🎟 <b>কুপন ম্যানেজার</b>\n━━━━━━━━━━━━━━━━━━"]
        rows = []
        for c in cpns[:15]:
            code = c["code"]
            v = f"{c['value']}%" if c["discount_type"] == "percent" else f"{c['value']}৳"
            lines.append(f"• <code>{code}</code> — {v} ({c.get('used_count', 0)}/{c.get('max_uses', '∞')})")
            rows.append([InlineKeyboardButton(f"🗑 ডিলিট {code}", callback_data=f"cpn_d|{code}")])
        rows.append([InlineKeyboardButton("➕ নতুন কুপন", callback_data="cpn_add")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data == "cpn_add":
        admin_states[uid] = {"step": "add_cpn", "data": {}}
        await cb.answer()
        await safe_edit(cb, "ফরম্যাট: <code>CODE percent/flat VALUE MAX_USES</code>\nউদাহরণ: <code>VIP10 percent 10 100</code>", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_cpns")]]))
        return

    if data.startswith("cpn_d|"):
        code = data.split("|", 1)[1]
        if db is not None:
            db.collection("market_coupons").document(code).delete()
        await cb.answer("ডিলিট হয়েছে!")
        cb.data = "adm_cpns"
        await on_callback(client, cb)
        return

    # --- ইউজার ও ওয়ালেট ম্যানেজার ---
    if data == "adm_user":
        admin_states[uid] = {"step": "search_user", "data": {}}
        await cb.answer()
        await safe_edit(cb, "👤 ইউজারের <b>Telegram User ID</b> লিখে পাঠান:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_home")]]))
        return

    if data.startswith("u_bal|"):
        _, tuid_s, sign = data.split("|", 2)
        admin_states[uid] = {"step": "u_bal_adj", "data": {"target_uid": int(tuid_s), "sign": int(sign)}}
        await cb.answer()
        await client.send_message(uid, f"💰 {'যোগ' if sign == '1' else 'বিয়োগ'} করার টাকার পরিমাণ লিখুন:")
        return

    if data.startswith("u_ban|"):
        _, tuid_s, field = data.split("|", 2)
        tuid = int(tuid_s)
        u = get_user_doc(tuid)
        if db is not None:
            db.collection("market_users").document(str(tuid)).set({field: not u.get(field, False)}, merge=True)
        await cb.answer("✅ আপডেট হয়েছে!", show_alert=True)
        await _send_user_card(client, uid, tuid)
        return

    # --- মডারেটর রোল ---
    if data == "adm_mods":
        await cb.answer()
        mods = s.get("moderators", [])
        lines = ["👮 <b>রিভিউয়ার মডারেটর লিস্ট</b>\n━━━━━━━━━━━━━━━━━━"]
        rows = []
        for m in mods:
            lines.append(f"• <code>{m}</code>")
            rows.append([InlineKeyboardButton(f"🗑 রিমুভ {m}", callback_data=f"mod_d|{m}")])
        rows.append([InlineKeyboardButton("➕ মডারেটর যোগ করুন", callback_data="mod_add")])
        rows.append([InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")])
        await safe_edit(cb, "\n".join(lines), InlineKeyboardMarkup(rows))
        return

    if data == "mod_add":
        admin_states[uid] = {"step": "add_mod", "data": {}}
        await cb.answer()
        await safe_edit(cb, "👮 মডারেটরের <b>Telegram User ID</b> পাঠান (তিনি শুধু ভিডিও রিভিউ করতে পারবেন):", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_mods")]]))
        return

    if data.startswith("mod_d|"):
        mid = int(data.split("|", 1)[1])
        mods = [int(x) for x in s.get("moderators", []) if int(x) != mid]
        save_settings({"moderators": mods})
        await cb.answer("রিমুভ হয়েছে!")
        cb.data = "adm_mods"
        await on_callback(client, cb)
        return

    # --- প্রফিট অ্যানালিটিক্স ---
    if data == "adm_stats":
        await cb.answer("হিসাব হচ্ছে...")
        await _show_admin_analytics(cb, s)
        return

    # --- স্মার্ট ব্রডকাস্ট ---
    if data == "adm_bc":
        await cb.answer()
        await safe_edit(
            cb,
            "📣 <b>স্মার্ট ব্রডকাস্ট</b> — টার্গেট সিলেক্ট করুন:",
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("👥 সকল ইউজার", callback_data="bc_go|all")],
                    [InlineKeyboardButton("📤 শুধু সেলার", callback_data="bc_go|sellers")],
                    [InlineKeyboardButton("🛒 শুধু বায়ার", callback_data="bc_go|buyers")],
                    [InlineKeyboardButton("💰 ব্যালেন্স ১০০৳+", callback_data="bc_go|rich")],
                    [InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")],
                ]
            ),
        )
        return

    if data.startswith("bc_go|"):
        target = data.split("|", 1)[1]
        admin_states[uid] = {"step": "bc_msg", "data": {"target": target}}
        await cb.answer()
        await safe_edit(cb, f"📣 ব্রডকাস্ট ({target.upper()}) এর মেসেজ/ছবি/ভিডিও পাঠান:", InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="adm_bc")]]))
        return


# ================= ১৪. ভিউ ও অ্যাপ্রুভাল হেল্পার ফাংশন =================
def _sell_batch_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📨 এডমিন রিভিউতে পাঠান", callback_data="s_submit")],
            [
                InlineKeyboardButton("➕ আরও ভিডিও দিন", callback_data="s_more"),
                InlineKeyboardButton("❌ বাতিল", callback_data="s_cancel"),
            ],
        ]
    )


async def _show_order_summary(client, chat_id, uid, cid, qty, s, coupon_code="", edit_cb=None):
    c = get_category(cid)
    if not c:
        return
    unbought = count_unbought_for_buyer(uid, cid)
    if qty <= 0 or qty > unbought:
        txt = f"⚠️ আপনি সর্বোচ্চ <b>{unbought} টি</b> নতুন ভিডিও কিনতে পারবেন।"
        if edit_cb:
            await safe_edit(edit_cb, txt, InlineKeyboardMarkup([[InlineKeyboardButton("🔙 আবার চেষ্টা", callback_data=f"b_cat|{cid}")]]))
        else:
            await safe_send(client, chat_id, txt, InlineKeyboardMarkup([[InlineKeyboardButton("🔙 আবার চেষ্টা", callback_data=f"b_cat|{cid}")]]))
        return

    cpn = get_coupon(coupon_code) if coupon_code else None
    p = compute_order_pricing(c, qty, s, cpn)
    bal = float(get_user_doc(uid).get("balance", 0.0))
    disc_lines = ""
    if p["bulk_disc"] > 0:
        disc_lines += f"🎁 বাল্ক ছাড় ({p['bulk_pct']}%): <b>-{fmt_bdt(p['bulk_disc'])}৳</b>\n"
    if p["cpn_disc"] > 0:
        disc_lines += f"🎟 কুপন ({esc(coupon_code)}): <b>-{fmt_bdt(p['cpn_disc'])}৳</b>\n"

    txt = (
        f"🧾 <b>অর্ডার সামারি ও বিল</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📂 ক্যাটাগরি: <b>{esc(c.get('name'))}</b>\n"
        f"🎬 পরিমাণ: <b>{qty} টি × {fmt_bdt(p['sell_rate'])}৳</b> = {fmt_bdt(p['subtotal'])}৳\n"
        f"{disc_lines}"
        f"💵 <b>মোট (BDT): {fmt_bdt(p['final_bdt'])} টাকা</b>\n"
        f"🟡 <b>মোট (USDT): {p['final_usdt']} USDT</b> <i>(১$ = {fmt_bdt(p['usdt_rate'])}৳)</i>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"👇 পেমেন্ট মেথড সিলেক্ট করুন:"
    )
    kb = build_gateways_kb(
        f"b_pay|{cid}|{qty}|{coupon_code if cpn else ''}",
        s,
        allow_wallet=True,
        wallet_bal=bal,
        need_amt=p["final_bdt"],
        extra_btn=[InlineKeyboardButton("🎟 কুপন কোড দিন", callback_data=f"b_cpn|{cid}|{qty}")],
    )
    if edit_cb:
        await safe_edit(edit_cb, txt, kb)
    else:
        await safe_send(client, chat_id, txt, kb)


async def _show_gateway_instruction(cb: CallbackQuery, mode: str, gw_key: str, bdt_amt: float, usdt_amt: str, s: dict, paid_cb: str):
    gw = s.get("gateways", DEFAULT_GATEWAYS).get(gw_key, DEFAULT_GATEWAYS["bkash"])
    is_crypto = gw.get("type") == "crypto"
    if is_crypto:
        body = (
            f"🟡 <b>{esc(gw['name'])} পেমেন্ট নির্দেশনা</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🌐 <b>নেটওয়ার্ক:</b> {esc(gw.get('network', gw['name']))}\n"
            f"💵 <b>মোট BDT:</b> {fmt_bdt(bdt_amt)}৳\n"
            f"💲 <b>পাঠাবেন (USDT):</b> <b>{usdt_amt} USDT</b>\n"
            f"📋 <b>Address / Pay ID (ট্যাপ করে কপি করুন):</b>\n"
            f"👉 <code>{esc(gw.get('address'))}</code>\n\n"
            f"⚠️ <i>অবশ্যই সঠিক নেটওয়ার্কে ({esc(gw.get('network', gw['name']))}) পাঠাবেন!</i>\n"
            f"পেমেন্ট শেষে <b>স্ক্রিনশট</b> বা <b>Order ID / TxHash</b> দিতে নিচের বাটনে চাপুন:"
        )
    else:
        body = (
            f"💳 <b>{esc(gw['name'])} পেমেন্ট নির্দেশনা</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💵 <b>সর্বমোট পাঠাবেন:</b> <b>{fmt_bdt(bdt_amt)} টাকা</b>\n"
            f"📱 <b>{esc(gw['name'])} পার্সোনাল নাম্বার:</b>\n"
            f"👉 <code>{esc(gw.get('address'))}</code>\n\n"
            f"১. {esc(gw['name'])} অ্যাপ থেকে <b>Send Money</b> করুন।\n"
            f"২. স্ক্রিনশট অথবা <b>TrxID</b> কপি করুন।\n"
            f"৩. নিচের <b>✅ টাকা পাঠিয়েছি</b> বাটনে ক্লিক করুন।"
        )
    kb = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("✅ টাকা পাঠিয়েছি", callback_data=paid_cb)],
            [InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")],
        ]
    )
    await safe_edit(cb, body, kb)


async def _commit_videos_to_stock(client: Client, cat_id: str, videos: list, seller_id: int, settings: dict) -> int:
    """অ্যাপ্রুভড ভিডিও প্রাইভেট স্টোরেজ চ্যানেলে সেভ করে ও Firestore স্টকে ইনডেক্স করে"""
    if db is None or not videos:
        return 0
    storage_ch = int(settings.get("storage_channel_id") or 0)
    saved = 0
    for v in videos:
        fuid = v.get("file_unique_id", "")
        dur = int(v.get("duration", 0))
        sz = int(v.get("file_size", 0))
        if is_video_duplicate(fuid, dur, sz):
            continue

        st_chat = 0
        st_msg = 0
        if storage_ch:
            try:
                copied = await client.copy_message(storage_ch, int(v["src_chat_id"]), int(v["src_msg_id"]))
                st_chat = storage_ch
                st_msg = copied.id
            except FloodWait as fw:
                await asyncio.sleep(int(getattr(fw, "value", 4)) + 1)
                try:
                    copied = await client.copy_message(storage_ch, int(v["src_chat_id"]), int(v["src_msg_id"]))
                    st_chat = storage_ch
                    st_msg = copied.id
                except Exception:
                    pass
            except Exception as e:
                print(f"⚠️ storage backup copy error: {e}")

        vid_id = f"V{uuid.uuid4().hex[:10].upper()}"
        db.collection("market_videos").document(vid_id).set(
            {
                "cat_id": cat_id,
                "file_id": v["file_id"],
                "file_unique_id": fuid,
                "media_type": v.get("media_type", "video"),
                "duration": dur,
                "file_size": sz,
                "storage_chat_id": st_chat,
                "storage_msg_id": st_msg,
                "seller_id": seller_id,
                "active": True,
                "added_at": time.time(),
            }
        )
        if fuid:
            db.collection("video_uniques").document(fuid).set({"vid_id": vid_id, "cat_id": cat_id})
        if dur > 0 and sz > 0:
            db.collection("video_fps").document(make_fingerprint(dur, sz)).set({"vid_id": vid_id, "cat_id": cat_id})
        saved += 1
        await asyncio.sleep(0.08)

    if saved > 0:
        db.collection("market_categories").document(cat_id).set(
            {"stock_count": firestore.Increment(saved)}, merge=True
        )
        invalidate_categories_cache()
    return saved


channel_import_controls = {}


async def _run_channel_import_task(
    client: Client,
    status_msg,
    admin_uid: int,
    cat_id: str,
    cat_name: str,
    chat_id: int,
    start_id: int,
    end_id: int,
    min_minutes: float = 0.0,
):
    """প্রাইভেট ব্রিজ চ্যানেল থেকে ১০০টি করে মেসেজ স্ক্যান করে ডুপ্লিকেট বাদে সরাসরি স্টকে ইম্পোর্ট করে"""
    if db is None:
        return
    if admin_uid in channel_import_controls and not channel_import_controls[admin_uid].get("done"):
        await status_msg.edit_text("⚠️ একটি চ্যানেল ইম্পোর্ট ইতিমধ্যেই চলছে!")
        return

    if start_id > end_id:
        start_id, end_id = end_id, start_id
    ctrl = {"stop": False, "done": False}
    channel_import_controls[admin_uid] = ctrl
    min_sec = int(float(min_minutes or 0) * 60)

    total_ids = end_id - start_id + 1
    scanned = 0
    found_media = 0
    added = 0
    dups = 0
    short_skip = 0
    pending_stock_inc = 0
    last_ui = 0.0

    seen_uniques = set()
    seen_fps = set()
    seen_storage = set()

    # বিদ্যমান storage_chat_id:msg_id ম্যাপ একবার লোড (পুনঃইম্পোর্টেও ০ ডুপ্লিকেট!)
    try:
        for d in db.collection("market_videos").where("storage_chat_id", "==", chat_id).stream():
            vd = d.to_dict() or {}
            sm = int(vd.get("storage_msg_id") or 0)
            if sm:
                seen_storage.add(sm)
    except Exception:
        pass

    stop_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⏹️ ইম্পোর্ট থামান", callback_data="imp_stop")]])

    async def _flush_ui(force=False):
        nonlocal last_ui
        now = time.time()
        if not force and (now - last_ui) < 1.8:
            return
        last_ui = now
        try:
            await status_msg.edit_text(
                f"📥 <b>চ্যানেল অটো ইম্পোর্ট চলছে...</b>\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"📂 ক্যাটাগরি: <b>{esc(cat_name)}</b>\n"
                f"📊 স্ক্যান: <b>{scanned:,} / {total_ids:,}</b> (মিডিয়া: {found_media:,})\n"
                f"✅ নতুন যুক্ত: <b>{added:,} টি</b>\n"
                f"⚠️ ডুপ্লিকেট বাদ: <b>{dups:,} টি</b>\n"
                f"✂️ ছোট বাদ: <b>{short_skip:,} টি</b>",
                reply_markup=stop_kb,
            )
        except Exception:
            pass

    await _flush_ui(force=True)

    for chunk_start in range(start_id, end_id + 1, 100):
        if ctrl["stop"]:
            break
        chunk_end = min(chunk_start + 99, end_id)
        ids = list(range(chunk_start, chunk_end + 1))

        msgs = []
        for attempt in range(2):
            try:
                res = await client.get_messages(chat_id, ids)
                msgs = res if isinstance(res, list) else ([res] if res else [])
                break
            except FloodWait as fw:
                await asyncio.sleep(int(getattr(fw, "value", 4)) + 2)
            except Exception as e:
                print(f"⚠️ channel import get_messages err ({chat_id} {chunk_start}-{chunk_end}): {e}")
                break

        for m in msgs:
            if ctrl["stop"]:
                break
            if not m or getattr(m, "empty", False):
                continue
            meta = extract_video_meta(m)
            if not meta:
                continue
            found_media += 1
            dur = int(meta.get("duration") or 0)
            sz = int(meta.get("file_size") or 0)
            fuid = meta.get("file_unique_id") or ""
            fp = make_fingerprint(dur, sz)
            msg_id = int(m.id)

            if min_sec > 0 and dur > 0 and dur < min_sec:
                short_skip += 1
                continue

            if (
                msg_id in seen_storage
                or (fuid and fuid in seen_uniques)
                or (dur > 0 and sz > 0 and fp in seen_fps)
                or is_video_duplicate(fuid, dur, sz)
            ):
                dups += 1
                continue

            vid_id = f"V{uuid.uuid4().hex[:10].upper()}"
            db.collection("market_videos").document(vid_id).set(
                {
                    "cat_id": cat_id,
                    "file_id": meta["file_id"],
                    "file_unique_id": fuid,
                    "media_type": meta.get("media_type", "video"),
                    "duration": dur,
                    "file_size": sz,
                    "storage_chat_id": chat_id,
                    "storage_msg_id": msg_id,
                    "seller_id": admin_uid,
                    "active": True,
                    "added_at": time.time(),
                }
            )
            if fuid:
                db.collection("video_uniques").document(fuid).set({"vid_id": vid_id, "cat_id": cat_id})
                seen_uniques.add(fuid)
            if dur > 0 and sz > 0:
                db.collection("video_fps").document(fp).set({"vid_id": vid_id, "cat_id": cat_id})
                seen_fps.add(fp)
            seen_storage.add(msg_id)
            added += 1
            pending_stock_inc += 1

        if pending_stock_inc > 0:
            db.collection("market_categories").document(cat_id).set(
                {"stock_count": firestore.Increment(pending_stock_inc)}, merge=True
            )
            invalidate_categories_cache()
            pending_stock_inc = 0

        scanned = chunk_end - start_id + 1
        await _flush_ui()
        await asyncio.sleep(0.35)

    ctrl["done"] = True
    log_audit(admin_uid, "channel_import", cat_id, f"added={added}, dup={dups}, short={short_skip}, ch={chat_id}")
    hdr = "⏹️ <b>চ্যানেল ইম্পোর্ট থামানো হয়েছে!</b>" if ctrl["stop"] else "✅ <b>চ্যানেল ইম্পোর্ট সম্পন্ন!</b>"
    try:
        await status_msg.edit_text(
            f"{hdr}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📂 ক্যাটাগরি: <b>{esc(cat_name)}</b>\n"
            f"📊 স্ক্যান: <b>{scanned:,} / {total_ids:,}</b> (ভিডিও পাওয়া গেছে: {found_media:,})\n"
            f"✅ নতুন স্টকে যুক্ত: <b>{added:,} টি</b>\n"
            f"⚠️ ডুপ্লিকেট বাদ: <b>{dups:,} টি</b>\n"
            f"✂️ ছোট বাদ: <b>{short_skip:,} টি</b>\n\n"
            f"<i>এখনই ইউজাররা 🛒 ভিডিও কিনুন মেনু থেকে এগুলো কিনতে পারবে!</i>",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")]]),
        )
    except Exception:
        pass


async def _send_submission_review_card(client: Client, admin_uid: int, sub: dict):
    sid = sub["sub_id"]
    txt = (
        f"📥 <b>নতুন ভিডিও বিক্রির সাবমিশন!</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 <b>ID:</b> <code>{sid}</code>\n"
        f"👤 <b>সেলার:</b> {esc(sub.get('user_name'))} (<code>{sub.get('user_id')}</code>)\n"
        f"📂 <b>ক্যাটাগরি:</b> {esc(sub.get('cat_name'))}\n"
        f"🎬 <b>মোট ভিডিও:</b> <b>{sub.get('qty')} টি</b> (ডুপ বাদ: {sub.get('dups_skipped', 0)})\n"
        f"💰 <b>প্রাইজ:</b> {fmt_bdt(sub.get('buy_price'))}৳ × {sub.get('qty')} = <b>{fmt_bdt(sub.get('est_amount'))}৳</b>\n"
        f"🕒 {format_bd_time(sub.get('created_at'))}"
    )
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("👁 প্রিভিউ ভিডিও দেখুন", callback_data=f"sb_prev|{sid}"),
                InlineKeyboardButton("🗑 প্রিভিউ ক্লিন", callback_data=f"sb_clean|{sid}"),
            ],
            [
                InlineKeyboardButton("✅ পুরো ব্যাচ অ্যাপ্রুভ", callback_data=f"sb_ok|{sid}"),
                InlineKeyboardButton("✂️ আংশিক অ্যাপ্রুভ", callback_data=f"sb_part|{sid}"),
            ],
            [
                InlineKeyboardButton("❌ রিজেক্ট", callback_data=f"sb_no|{sid}"),
                InlineKeyboardButton("💬 সেলারকে মেসেজ", callback_data=f"msg_u|{sub.get('user_id')}"),
            ],
        ]
    )
    await safe_send(client, admin_uid, txt, kb)


async def _send_submission_preview(client: Client, admin_uid: int, sid: str):
    if db is None:
        return
    doc = db.collection("market_submissions").document(sid).get()
    if not doc.exists:
        return
    sub = doc.to_dict() or {}
    vids = sub.get("videos", [])
    sent_ids = preview_cleanup_map.setdefault(sid, [])
    for idx, v in enumerate(vids[:15], 1):
        try:
            m = await client.copy_message(
                admin_uid,
                int(v["src_chat_id"]),
                int(v["src_msg_id"]),
                caption=f"👁 প্রিভিউ {idx}/{len(vids)} | {sid} | {fmt_duration(v.get('duration'))}",
            )
            sent_ids.append(m.id)
            await asyncio.sleep(0.3)
        except Exception:
            pass
    if len(vids) > 15:
        m = await safe_send(client, admin_uid, f"ℹ️ মোট {len(vids)}টি ভিডিওর মধ্যে প্রথম ১৫টি প্রিভিউ দেখানো হয়েছে।")
        if m:
            sent_ids.append(m.id)


async def _approve_submission(client: Client, cb: CallbackQuery, sid: str, approved_qty, settings: dict):
    if db is None:
        return
    lock_key = f"sub:{sid}"
    if lock_key in processing_locks:
        await cb.answer("⚠️ এটি ইতিমধ্যেই প্রসেস হচ্ছে — দ্বিতীয়বার চাপবেন না!", show_alert=True)
        return
    processing_locks.add(lock_key)
    try:
        sub = claim_doc_status_atomic(
            "market_submissions",
            sid,
            expected_status="pending",
            new_status="processing",
            extra_fields={"processing_by": cb.from_user.id, "processing_at": time.time()},
        )
        if not sub:
            await cb.answer("⚠️ এটি ইতিমধ্যেই অ্যাপ্রুভ বা রিজেক্ট করা হয়েছে!", show_alert=True)
            return

        vids = sub.get("videos", [])
        take_n = len(vids) if approved_qty is None else max(0, min(len(vids), int(approved_qty)))
        if take_n <= 0:
            db.collection("market_submissions").document(sid).set({"status": "pending"}, merge=True)
            await cb.answer("সংখ্যা ১ বা তার বেশি হতে হবে!", show_alert=True)
            return

        await cb.answer("⏳ অ্যাপ্রুভ ও স্টকে সেভ হচ্ছে...")
        try:
            await cb.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass

        saved_n = await _commit_videos_to_stock(client, sub["cat_id"], vids[:take_n], int(sub["user_id"]), settings)
        pay_amt = round(take_n * float(sub["buy_price"]), 2)
        est_amt = float(sub["est_amount"])
        seller_id = int(sub["user_id"])

        adjust_user_wallet(seller_id, "pending_balance", -est_amt)
        adjust_user_wallet(seller_id, "balance", pay_amt)
        adjust_user_wallet(seller_id, "total_earned", pay_amt)
        adjust_user_wallet(seller_id, "total_sold", saved_n)

        db.collection("market_submissions").document(sid).set(
            {
                "status": "approved" if take_n == len(vids) else "partial",
                "approved_qty": take_n,
                "saved_qty": saved_n,
                "paid_amount": pay_amt,
                "reviewed_at": time.time(),
                "reviewed_by": cb.from_user.id,
            },
            merge=True,
        )
        log_audit(cb.from_user.id, "approve_sub", sid, f"{take_n} vids, +{fmt_bdt(pay_amt)} BDT")

        # রেফারেল সেলার বোনাস
        sdoc = get_user_doc(seller_id)
        ref_id = sdoc.get("referred_by")
        if ref_id and settings.get("referral_enabled", True):
            pct = float(settings.get("ref_sell_pct", 3.0))
            bonus = round(pay_amt * pct / 100.0, 2)
            if bonus > 0:
                adjust_user_wallet(int(ref_id), "balance", bonus)
                adjust_user_wallet(int(ref_id), "total_earned", bonus)
                adjust_user_wallet(int(ref_id), "referral_earnings", bonus)
                await safe_send(client, int(ref_id), f"🎉 আপনার রেফার করা সেলারের ভিডিও অ্যাপ্রুভ হয়েছে! <b>+{fmt_bdt(bonus)}৳</b> বোনাস যোগ হয়েছে।")

        await safe_send(
            client,
            seller_id,
            f"🎉 <b>অভিনন্দন! আপনার ভিডিও ব্যাচ অ্যাপ্রুভ হয়েছে!</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🆔 Submission: <code>{sid}</code>\n"
            f"📂 ক্যাটাগরি: {esc(sub.get('cat_name'))}\n"
            f"✅ অ্যাপ্রুভড: <b>{take_n}/{len(vids)} টি</b>\n"
            f"💰 ওয়ালেটে যোগ হয়েছে: <b>+{fmt_bdt(pay_amt)} টাকা</b>\n\n"
            f"এখনই <b>💸 টাকা তুলুন</b> বা <b>🛒 ভিডিও কিনুন</b> অপশন ব্যবহার করতে পারেন!",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💰 আমার ওয়ালেট", callback_data="m_wallet")]]),
        )
        # লাইভ অ্যাক্টিভিটি ব্রডকাস্ট (পরিচয় গোপন রেখে)
        asyncio.create_task(
            _broadcast_live_activity(
                client,
                "sell",
                {
                    "user_id": seller_id,
                    "user_name": sub.get("user_name", "VIP"),
                    "cat_name": sub.get("cat_name", "ভিডিও"),
                    "qty": take_n,
                    "amount": pay_amt,
                },
                settings,
            )
        )
        await safe_edit(cb, f"✅ <code>{sid}</code> অ্যাপ্রুভ সম্পন্ন! ({take_n} টি → {fmt_bdt(pay_amt)}৳ যোগ হয়েছে)")
    finally:
        processing_locks.discard(lock_key)


async def _send_order_review_card(client: Client, admin_uid: int, o: dict, s: dict):
    oid = o["order_id"]
    gw_name = s.get("gateways", DEFAULT_GATEWAYS).get(o.get("gateway", "bkash"), {}).get("name", o.get("gateway"))
    dup = "\n🚨 <b>সতর্কতা: ডুপ্লিকেট TrxID!</b>\n" if o.get("dup_trx") else ""
    kind_lbl = f"ভিডিও ক্রয় ({o.get('qty')} টি {esc(o.get('cat_name'))})" if o.get("kind") == "buy" else "ওয়ালেট ডিপোজিট"
    cap = (
        f"💳 <b>নতুন পেমেন্ট অর্ডার!</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 <code>{oid}</code> | <b>{kind_lbl}</b>\n"
        f"👤 {esc(o.get('user_name'))} (<code>{o.get('user_id')}</code>)\n"
        f"💳 গেটওয়ে: <b>{esc(gw_name)}</b>\n"
        f"💵 BDT: <b>{fmt_bdt(o.get('final_bdt'))}৳</b> | USDT: <b>{o.get('final_usdt')}</b>\n"
        f"🧾 TrxID/Hash: <code>{esc(o.get('trx_id') or o.get('proof_text') or 'Screenshot')}</code>"
        f"{dup}"
    )
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ Accept", callback_data=f"ord_ok|{oid}"),
                InlineKeyboardButton("❌ Reject", callback_data=f"ord_no|{oid}"),
            ],
            [InlineKeyboardButton("💬 ইউজারকে মেসেজ", callback_data=f"msg_u|{o.get('user_id')}")],
        ]
    )
    if o.get("screenshot_fid"):
        await client.send_photo(admin_uid, o["screenshot_fid"], caption=cap, reply_markup=kb)
    else:
        await safe_send(client, admin_uid, cap, kb)


async def _approve_order(client: Client, cb: CallbackQuery, oid: str, s: dict):
    if db is None:
        return
    lock_key = f"ord:{oid}"
    if lock_key in processing_locks:
        await cb.answer("⚠️ এই অর্ডারটি ইতিমধ্যেই প্রসেস হচ্ছে!", show_alert=True)
        return
    processing_locks.add(lock_key)
    try:
        o = claim_doc_status_atomic(
            "market_orders",
            oid,
            expected_status="pending",
            new_status="approved",
            extra_fields={"reviewed_at": time.time(), "reviewed_by": cb.from_user.id},
        )
        if not o:
            await cb.answer("⚠️ এই অর্ডারটি ইতিমধ্যেই অ্যাপ্রুভ বা রিজেক্ট হয়েছে!", show_alert=True)
            return

        if o.get("trx_id"):
            mark_trx_used(o["trx_id"], oid, int(o["user_id"]))
        if o.get("coupon_code"):
            db.collection("market_coupons").document(o["coupon_code"]).set(
                {"used_count": firestore.Increment(1)}, merge=True
            )
        log_audit(cb.from_user.id, "approve_order", oid, f"{o.get('kind')} {fmt_bdt(o.get('final_bdt'))} BDT")
        await cb.answer("✅ অর্ডার অ্যাপ্রুভ হয়েছে!", show_alert=True)
        try:
            await cb.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass

        if o.get("kind") == "deposit":
            amt = float(o["final_bdt"])
            adjust_user_wallet(int(o["user_id"]), "balance", amt)
            await post_proof_channel(client, "deposit", o, s)
            await safe_send(
                client,
                int(o["user_id"]),
                f"✅ <b>আপনার ডিপোজিট অ্যাপ্রুভ হয়েছে!</b>\n💰 ওয়ালেটে <b>+{fmt_bdt(amt)}৳</b> যোগ হয়েছে।",
            )
        else:
            await _finalize_buy_order(client, o, s)

        try:
            if cb.message.photo:
                await cb.message.edit_caption((cb.message.caption or "") + "\n\n✅ <b>APPROVED</b>", reply_markup=None)
            else:
                await cb.message.edit_text((cb.message.text or "") + "\n\n✅ <b>APPROVED</b>", reply_markup=None)
        except Exception:
            pass
    finally:
        processing_locks.discard(lock_key)


async def _send_wd_review_card(client: Client, admin_uid: int, w: dict, s: dict):
    wid = w["wd_id"]
    gw_name = s.get("gateways", DEFAULT_GATEWAYS).get(w.get("gateway", "bkash"), {}).get("name", w.get("gateway"))
    txt = (
        f"💸 <b>নতুন উইথড্র রিকোয়েস্ট!</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 <code>{wid}</code>\n"
        f"👤 {esc(w.get('user_name'))} (<code>{w.get('user_id')}</code>)\n"
        f"💳 মেথড: <b>{esc(gw_name)}</b>\n"
        f"📋 নাম্বার/Address: <code>{esc(w.get('address'))}</code>\n"
        f"💵 রিকোয়েস্ট: {fmt_bdt(w.get('amount'))}৳ | ফি: {fmt_bdt(w.get('fee'))}৳\n"
        f"✅ <b>পাঠাবেন (Net): {fmt_bdt(w.get('net_amount'))}৳</b> ({fmt_usdt(w.get('net_amount'), s.get('usdt_rate', 124))} USDT)"
    )
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ Paid (TrxID সহ)", callback_data=f"wd_ok|{wid}"),
                InlineKeyboardButton("❌ Reject (রিফান্ড)", callback_data=f"wd_no|{wid}"),
            ],
            [InlineKeyboardButton("💬 ইউজারকে মেসেজ", callback_data=f"msg_u|{w.get('user_id')}")],
        ]
    )
    await safe_send(client, admin_uid, txt, kb)


async def _send_user_card(client: Client, admin_uid: int, tuid: int):
    u = get_user_doc(tuid)
    txt = (
        f"👤 <b>ইউজার প্রোফাইল (Admin)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 <code>{tuid}</code> | {esc(u.get('name', 'N/A'))}\n"
        f"💰 ব্যালেন্স: <b>{fmt_bdt(u.get('balance', 0))}৳</b> | পেন্ডিং: {fmt_bdt(u.get('pending_balance', 0))}৳\n"
        f"🎬 বিক্রি: {u.get('total_sold', 0)} | কেনা: {u.get('total_bought', 0)}\n"
        f"🛡 ব্যান: {'Full ' if u.get('is_banned') else ''}{'Buy ' if u.get('ban_buy') else ''}{'Sell ' if u.get('ban_sell') else ''} {'নেই ✅' if not (u.get('is_banned') or u.get('ban_buy') or u.get('ban_sell')) else ''}"
    )
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➕ ব্যালেন্স যোগ", callback_data=f"u_bal|{tuid}|1"),
                InlineKeyboardButton("➖ ব্যালেন্স কমান", callback_data=f"u_bal|{tuid}|-1"),
            ],
            [
                InlineKeyboardButton("🚫 Buy ব্যান টগল", callback_data=f"u_ban|{tuid}|ban_buy"),
                InlineKeyboardButton("🚫 Sell ব্যান টগল", callback_data=f"u_ban|{tuid}|ban_sell"),
            ],
            [
                InlineKeyboardButton("🛑 Full ব্যান টগল", callback_data=f"u_ban|{tuid}|is_banned"),
                InlineKeyboardButton("💬 মেসেজ", callback_data=f"msg_u|{tuid}"),
            ],
            [InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")],
        ]
    )
    await safe_send(client, admin_uid, txt, kb)


async def _show_admin_analytics(cb: CallbackQuery, s: dict):
    if db is None:
        return
    total_users = 0
    liability = 0.0
    for d in db.collection("market_users").stream():
        u = d.to_dict() or {}
        total_users += 1
        liability += float(u.get("balance", 0.0))

    rev = cost = today_rev = 0.0
    today_start = get_bd_now().replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    for d in db.collection("market_orders").where("status", "==", "approved").stream():
        o = d.to_dict() or {}
        if o.get("kind") == "buy":
            amt = float(o.get("final_bdt", 0))
            rev += amt
            if float(o.get("reviewed_at") or o.get("created_at") or 0) >= today_start:
                today_rev += amt
    for d in db.collection("market_submissions").stream():
        sb = d.to_dict() or {}
        if sb.get("status") in ("approved", "partial"):
            cost += float(sb.get("paid_amount", 0))

    total_stock = sum(int(c.get("stock_count", 0)) for c in get_categories(only_active=False))
    profit = rev - cost
    txt = (
        f"📊 <b>লাইভ বিজনেস ও প্রফিট অ্যানালিটিক্স</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"👥 মোট ইউজার: <b>{total_users:,} জন</b>\n"
        f"🎬 মোট স্টক ভিডিও: <b>{total_stock:,} টি</b>\n\n"
        f"💵 আজকের বিক্রি: <b>{fmt_bdt(today_rev)}৳</b>\n"
        f"📈 মোট বিক্রি (Revenue): <b>{fmt_bdt(rev)}৳</b>\n"
        f"📉 ভিডিও কেনায় খরচ (Cost): <b>{fmt_bdt(cost)}৳</b>\n"
        f"💎 <b>নিট প্রফিট (Profit): {fmt_bdt(profit)}৳</b>\n"
        f"💼 ইউজার ওয়ালেট পাওনা (Liability): <b>{fmt_bdt(liability)}৳</b>"
    )
    await safe_edit(
        cb,
        txt,
        InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("🔄 রিফ্রেশ", callback_data="adm_stats")],
                [InlineKeyboardButton("🔙 এডমিন প্যানেল", callback_data="adm_home")],
            ]
        ),
    )


# ================= ১৫. প্রাইভেট মেসেজ হ্যান্ডলার (ভিডিও রিসিভ + ফর্ম ইনপুট) =================
@app.on_message(filters.private & ~filters.command(["start", "admin", "id"]))
async def handle_private(client: Client, message: Message):
    user = message.from_user
    if not user:
        return
    uid = user.id
    s = get_settings()

    # ---------- এডমিন/মডারেটর স্টেট ----------
    if is_reviewer(uid) and uid in admin_states:
        st = admin_states[uid]
        step = st["step"]
        sd = st["data"]

        # ১) ডাইরেক্ট স্টক আপলোড (একই মেসেজে লাইভ আপডেট)
        if step == "adm_bulk_upload" and is_admin(uid):
            meta = extract_video_meta(message)
            b = admin_bulk_batches.get(uid)
            if not b:
                return
            if not meta:
                b["last_note"] = "শুধুমাত্র ভিডিও ফাইল পাঠান"
                await _notify_batch_status(client, uid, is_bulk=True)
                return
            fuid = meta["file_unique_id"]
            fp = make_fingerprint(meta["duration"], meta["file_size"])
            if fuid in b["seen_uniques"] or (meta["duration"] > 0 and fp in b["seen_fps"]) or is_video_duplicate(fuid, meta["duration"], meta["file_size"]):
                b["dups"] += 1
                b["last_note"] = "সর্বশেষ ডুপ্লিকেট বাদ পড়েছে"
                await _notify_batch_status(client, uid, is_bulk=True)
                return
            b["seen_uniques"].add(fuid)
            b["seen_fps"].add(fp)
            b["videos"].append(meta)
            b["last_note"] = ""
            await _notify_batch_status(client, uid, is_bulk=True)
            return

        if step == "sub_partial":
            txt = (message.text or "").strip()
            if not txt.isdigit():
                await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                return
            admin_states.pop(uid, None)
            sid = sd["sub_id"]
            lock_key = f"sub:{sid}"
            if lock_key in processing_locks:
                await message.reply_text("⚠️ এটি ইতিমধ্যেই প্রসেস হচ্ছে!")
                return
            processing_locks.add(lock_key)
            try:
                sub = claim_doc_status_atomic(
                    "market_submissions",
                    sid,
                    expected_status="pending",
                    new_status="processing",
                    extra_fields={"processing_by": uid, "processing_at": time.time()},
                )
                if not sub:
                    await message.reply_text("⚠️ এটি ইতিমধ্যেই রিভিউ করা হয়েছে।")
                    return
                vids = sub.get("videos", [])
                take_n = max(1, min(len(vids), int(txt)))
                saved_n = await _commit_videos_to_stock(client, sub["cat_id"], vids[:take_n], int(sub["user_id"]), s)
                pay_amt = round(take_n * float(sub["buy_price"]), 2)
                adjust_user_wallet(int(sub["user_id"]), "pending_balance", -float(sub["est_amount"]))
                adjust_user_wallet(int(sub["user_id"]), "balance", pay_amt)
                adjust_user_wallet(int(sub["user_id"]), "total_earned", pay_amt)
                adjust_user_wallet(int(sub["user_id"]), "total_sold", saved_n)
                db.collection("market_submissions").document(sid).set(
                    {"status": "partial", "approved_qty": take_n, "saved_qty": saved_n, "paid_amount": pay_amt, "reviewed_at": time.time(), "reviewed_by": uid},
                    merge=True,
                )
                log_audit(uid, "partial_sub", sid, f"{take_n}/{len(vids)} vids, +{fmt_bdt(pay_amt)} BDT")
                await safe_send(client, int(sub["user_id"]), f"✂️ আপনার ব্যাচ <code>{sid}</code> আংশিক অ্যাপ্রুভ হয়েছে: <b>{take_n}/{len(vids)} টি</b> (+{fmt_bdt(pay_amt)}৳ ওয়ালেটে যোগ হয়েছে)।")
                asyncio.create_task(
                    _broadcast_live_activity(
                        client,
                        "sell",
                        {"user_id": int(sub["user_id"]), "user_name": sub.get("user_name", "VIP"), "cat_name": sub.get("cat_name", "ভিডিও"), "qty": take_n, "amount": pay_amt},
                        s,
                    )
                )
                await message.reply_text(f"✅ আংশিক অ্যাপ্রুভ সম্পন্ন: {take_n} টি → {fmt_bdt(pay_amt)}৳")
            finally:
                processing_locks.discard(lock_key)
            return

        if step == "sub_reject":
            reason = (message.text or "মানসম্মত নয়").strip()
            sid = sd["sub_id"]
            admin_states.pop(uid, None)
            lock_key = f"sub:{sid}"
            if lock_key in processing_locks:
                await message.reply_text("⚠️ এটি ইতিমধ্যেই প্রসেস হচ্ছে!")
                return
            processing_locks.add(lock_key)
            try:
                sub = claim_doc_status_atomic(
                    "market_submissions",
                    sid,
                    expected_status="pending",
                    new_status="rejected",
                    extra_fields={"reject_reason": reason, "reviewed_at": time.time(), "reviewed_by": uid},
                )
                if sub:
                    adjust_user_wallet(int(sub["user_id"]), "pending_balance", -float(sub["est_amount"]))
                    log_audit(uid, "reject_sub", sid, reason)
                    await safe_send(client, int(sub["user_id"]), f"❌ আপনার ভিডিও ব্যাচ <code>{sid}</code> রিজেক্ট হয়েছে।\nকারণ: {esc(reason)}")
                    await message.reply_text(f"✅ ব্যাচ <code>{sid}</code> রিজেক্ট করা হয়েছে।")
                else:
                    await message.reply_text("⚠️ এটি ইতিমধ্যেই রিভিউ করা হয়েছে।")
            finally:
                processing_locks.discard(lock_key)
            return

        if step == "msg_user":
            tuid = int(sd["target_uid"])
            admin_states.pop(uid, None)
            hdr = "📩 <b>এডমিন সাপোর্ট রিপ্লাই:</b>\n━━━━━━━━━━━━━━━━━━\n"
            if message.photo:
                await client.send_photo(tuid, message.photo.file_id, caption=hdr + esc(message.caption or ""))
            else:
                await safe_send(client, tuid, hdr + esc(message.text or ""))
            await message.reply_text("✅ মেসেজ পাঠানো হয়েছে।")
            return

        if is_admin(uid):
            if step == "ord_reject":
                oid = sd["order_id"]
                reason = (message.text or "পেমেন্ট পাওয়া যায়নি").strip()
                admin_states.pop(uid, None)
                o = claim_doc_status_atomic(
                    "market_orders",
                    oid,
                    expected_status="pending",
                    new_status="rejected",
                    extra_fields={"reject_reason": reason, "reviewed_at": time.time(), "reviewed_by": uid},
                )
                if o:
                    log_audit(uid, "reject_order", oid, reason)
                    await safe_send(client, int(o["user_id"]), f"❌ অর্ডার <code>{oid}</code> রিজেক্ট হয়েছে।\nকারণ: {esc(reason)}")
                    await message.reply_text("✅ অর্ডার রিজেক্ট হয়েছে।")
                else:
                    await message.reply_text("⚠️ অর্ডারটি ইতিমধ্যেই রিভিউ করা হয়েছে।")
                return

            if step == "wd_paid_trx":
                wid = sd["wd_id"]
                trx = (message.text or "Paid").strip()
                admin_states.pop(uid, None)
                w = claim_doc_status_atomic(
                    "market_withdrawals",
                    wid,
                    expected_status="pending",
                    new_status="paid",
                    extra_fields={"payout_trx": trx, "reviewed_at": time.time(), "reviewed_by": uid},
                )
                if w:
                    w["payout_trx"] = trx
                    log_audit(uid, "pay_withdraw", wid, f"{fmt_bdt(w.get('net_amount'))} BDT ({trx})")
                    await post_proof_channel(client, "withdraw", w, s)
                    await safe_send(
                        client,
                        int(w["user_id"]),
                        f"✅ <b>আপনার উইথড্র পেমেন্ট সম্পন্ন হয়েছে!</b>\n🆔 <code>{wid}</code>\n💵 পরিমাণ: <b>{fmt_bdt(w['net_amount'])}৳</b>\n🧾 TrxID: <code>{esc(trx)}</code>",
                    )
                    await message.reply_text("✅ পেআউট সম্পন্ন ও প্রুফ চ্যানেলে পোস্ট হয়েছে!")
                else:
                    await message.reply_text("⚠️ এই উইথড্র ইতিমধ্যেই প্রসেস করা হয়েছে।")
                return

            if step == "wd_reject":
                wid = sd["wd_id"]
                reason = (message.text or "তথ্য সঠিক নয়").strip()
                admin_states.pop(uid, None)
                w = claim_doc_status_atomic(
                    "market_withdrawals",
                    wid,
                    expected_status="pending",
                    new_status="rejected",
                    extra_fields={"reject_reason": reason, "reviewed_at": time.time(), "reviewed_by": uid},
                )
                if w:
                    adjust_user_wallet(int(w["user_id"]), "balance", float(w["amount"]))
                    log_audit(uid, "reject_withdraw", wid, f"Refund {fmt_bdt(w['amount'])} BDT | {reason}")
                    await safe_send(client, int(w["user_id"]), f"❌ উইথড্র <code>{wid}</code> রিজেক্ট হয়েছে। <b>{fmt_bdt(w['amount'])}৳</b> ওয়ালেটে রিফান্ড করা হয়েছে।\nকারণ: {esc(reason)}")
                    await message.reply_text("✅ উইথড্র রিজেক্ট ও ব্যালেন্স রিফান্ড হয়েছে।")
                else:
                    await message.reply_text("⚠️ এই উইথড্র ইতিমধ্যেই প্রসেস করা হয়েছে।")
                return

            # ক্যাটাগরি তৈরি ধাপসমূহ
            if step == "cat_add_name":
                sd["name"] = (message.text or "").strip()
                st["step"] = "cat_add_desc"
                await message.reply_text("📝 এই ক্যাটাগরির ছোট বিবরণ লিখুন:")
                return

            if step == "cat_add_desc":
                sd["desc"] = (message.text or "প্রিমিয়াম ভিডিও").strip()
                st["step"] = "cat_add_buy"
                await message.reply_text("💰 <b>ইউজারদের কাছ থেকে কেনার দাম (Buy Rate)</b> কত টাকা প্রতি ভিডিও সংখ্যায় লিখুন (যেমন: <code>2</code>):")
                return

            if step == "cat_add_buy":
                try:
                    br = float((message.text or "").strip())
                except Exception:
                    await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                    return
                sd["buy_price"] = br
                st["step"] = "cat_add_sell"
                await message.reply_text(f"💵 <b>কাস্টমারের কাছে বিক্রির দাম (Sell Rate)</b> লিখুন (ডিফল্ট ২× = <code>{fmt_bdt(br * 2)}</code>):")
                return

            if step == "cat_add_sell":
                try:
                    sr = float((message.text or "").strip())
                except Exception:
                    await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                    return
                cid = f"cat_{uuid.uuid4().hex[:6]}"
                if db is not None:
                    db.collection("market_categories").document(cid).set(
                        {
                            "name": sd["name"],
                            "description": sd["desc"],
                            "buy_price": sd["buy_price"],
                            "sell_price": sr,
                            "min_duration": 0,
                            "min_size_mb": 0.0,
                            "max_batch": 200,
                            "stock_cap": 0,
                            "stock_count": 0,
                            "total_sold_count": 0,
                            "active": True,
                            "buying_open": True,
                            "created_at": time.time(),
                        }
                    )
                invalidate_categories_cache()
                admin_states.pop(uid, None)
                await message.reply_text(
                    f"✅ ক্যাটাগরি <b>{esc(sd['name'])}</b> তৈরি হয়েছে!\nBuy: {fmt_bdt(sd['buy_price'])}৳ | Sell: {fmt_bdt(sr)}৳",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📂 ক্যাটাগরি লিস্ট", callback_data="adm_cats")]]),
                )
                return

            if step == "cat_edit_field":
                try:
                    val = float((message.text or "").strip())
                except Exception:
                    await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                    return
                cid = sd["cat_id"]
                field = sd["field"]
                if field in ("min_duration", "stock_cap", "max_batch"):
                    val = int(val)
                if db is not None:
                    db.collection("market_categories").document(cid).set({field: val}, merge=True)
                    invalidate_categories_cache()
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ আপডেট হয়েছে: <code>{field} = {val}</code>", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 ক্যাটাগরি", callback_data=f"cat_m|{cid}")]]))
                return

            if step == "set_setting_float":
                try:
                    val = float((message.text or "").strip())
                except Exception:
                    await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                    return
                save_settings({sd["key"]: val})
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ <code>{sd['key']}</code> = <b>{val}</b> সেট হয়েছে!", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 ফিরে যান", callback_data=sd.get("back", "adm_cfg"))]]))
                return

            if step == "set_setting_text":
                save_settings({sd["key"]: message.text or ""})
                admin_states.pop(uid, None)
                await message.reply_text("✅ টেক্সট আপডেট হয়েছে!", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 সেটিংস", callback_data="adm_cfg")]]))
                return

            if step == "set_gw_addr":
                addr = (message.text or "").strip()
                gws = s.get("gateways", DEFAULT_GATEWAYS)
                gk = sd["gw_key"]
                gws[gk]["address"] = addr
                save_settings({"gateways": gws})
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ <b>{gws[gk]['name']}</b> আপডেট হয়েছে: <code>{esc(addr)}</code>", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 গেটওয়ে", callback_data="adm_gws")]]))
                return

            if step == "set_storage_ch":
                cid = message.forward_from_chat.id if message.forward_from_chat else (int(message.text.strip()) if message.text and message.text.strip().lstrip("-").isdigit() else 0)
                if not cid:
                    await message.reply_text("❌ সঠিক Channel ID দিন অথবা মেসেজ ফরোয়ার্ড করুন।")
                    return
                save_settings({"storage_channel_id": cid})
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ স্টোরেজ চ্যানেল <code>{cid}</code> সেট হয়েছে!")
                return

            if step == "imp_wait_source":
                raw = (message.text or "").strip()
                # উপায় ১: এক লাইনের কোড "-1001234567890 12 3118"
                clean_parts = [p for p in raw.replace("|", " ").split() if p]
                if len(clean_parts) == 3 and clean_parts[0].lstrip("-").isdigit() and clean_parts[1].isdigit() and clean_parts[2].isdigit():
                    ch_id = int(clean_parts[0])
                    s_id = int(clean_parts[1])
                    e_id = int(clean_parts[2])
                    try:
                        await client.get_chat(ch_id)
                    except Exception as ex:
                        await message.reply_text(f"❌ চ্যানেল <code>{ch_id}</code> অ্যাক্সেস করা যায়নি! আগে চ্যানেলটিতে এই বটকে Admin বানান।\n<code>{esc(ex)}</code>")
                        return
                    sd.update({"chat_id": ch_id, "start_id": min(s_id, e_id), "end_id": max(s_id, e_id)})
                    st["step"] = "imp_wait_min"
                    await message.reply_text(
                        f"✅ <b>ইম্পোর্ট রেডি!</b>\n"
                        f"📂 ক্যাটাগরি: <b>{esc(sd['cat_name'])}</b>\n"
                        f"📢 চ্যানেল: <code>{ch_id}</code>\n"
                        f"🆔 মেসেজ রেঞ্জ: <b>{sd['start_id']} → {sd['end_id']}</b> ({sd['end_id'] - sd['start_id'] + 1:,} টি মেসেজ)\n\n"
                        f"👇 মিনিমাম ভিডিও দৈর্ঘ্য সিলেক্ট করুন:",
                        reply_markup=InlineKeyboardMarkup(
                            [
                                [InlineKeyboardButton("⏭️ ০ মিনিট (সব ভিডিও)", callback_data="imp_min|0")],
                                [
                                    InlineKeyboardButton("⏱️ ১+ মিনিট", callback_data="imp_min|1"),
                                    InlineKeyboardButton("⏱️ ৩+ মিনিট", callback_data="imp_min|3"),
                                ],
                                [
                                    InlineKeyboardButton("⏱️ ৫+ মিনিট", callback_data="imp_min|5"),
                                    InlineKeyboardButton("⏱️ ১০+ মিনিট", callback_data="imp_min|10"),
                                ],
                                [InlineKeyboardButton("❌ বাতিল", callback_data="adm_home")],
                            ]
                        ),
                    )
                    return

                # উপায় ২: চ্যানেল থেকে প্রথম ও শেষ ভিডিও ফরোয়ার্ড
                if message.forward_from_chat and message.forward_from_message_id:
                    ch_id = int(message.forward_from_chat.id)
                    f_mid = int(message.forward_from_message_id)
                    if not sd.get("first_msg"):
                        sd["chat_id"] = ch_id
                        sd["first_msg"] = f_mid
                        await message.reply_text(f"✅ প্রথম ভিডিও ধরা হয়েছে (ID: <code>{f_mid}</code>)।\nএবার ওই একই চ্যানেল থেকে <b>শেষ ভিডিওটি</b> ফরোয়ার্ড করুন:")
                        return
                    if ch_id != int(sd["chat_id"]):
                        await message.reply_text("❌ দুটি ভিডিওই একই চ্যানেল থেকে ফরোয়ার্ড করুন!")
                        return
                    s_id = min(int(sd["first_msg"]), f_mid)
                    e_id = max(int(sd["first_msg"]), f_mid)
                    sd.update({"start_id": s_id, "end_id": e_id})
                    st["step"] = "imp_wait_min"
                    await message.reply_text(
                        f"✅ <b>ইম্পোর্ট রেডি!</b>\n"
                        f"📂 ক্যাটাগরি: <b>{esc(sd['cat_name'])}</b>\n"
                        f"📢 চ্যানেল: <code>{ch_id}</code>\n"
                        f"🆔 মেসেজ রেঞ্জ: <b>{s_id} → {e_id}</b> ({e_id - s_id + 1:,} টি মেসেজ)\n\n"
                        f"👇 মিনিমাম ভিডিও দৈর্ঘ্য সিলেক্ট করুন:",
                        reply_markup=InlineKeyboardMarkup(
                            [
                                [InlineKeyboardButton("⏭️ ০ মিনিট (সব ভিডিও)", callback_data="imp_min|0")],
                                [
                                    InlineKeyboardButton("⏱️ ১+ মিনিট", callback_data="imp_min|1"),
                                    InlineKeyboardButton("⏱️ ৩+ মিনিট", callback_data="imp_min|3"),
                                ],
                                [
                                    InlineKeyboardButton("⏱️ ৫+ মিনিট", callback_data="imp_min|5"),
                                    InlineKeyboardButton("⏱️ ১০+ মিনিট", callback_data="imp_min|10"),
                                ],
                                [InlineKeyboardButton("❌ বাতিল", callback_data="adm_home")],
                            ]
                        ),
                    )
                    return

                await message.reply_text(
                    "❌ সঠিক ফরম্যাটে দিন:\n"
                    "• ১ লাইনের কোড: <code>-1001234567890 12 3118</code>\n"
                    "• অথবা চ্যানেল থেকে প্রথম ভিডিওটি ফরোয়ার্ড করুন।"
                )
                return

            if step == "set_proof_ch_id":
                cid = message.forward_from_chat.id if message.forward_from_chat else (int(message.text.strip()) if message.text and message.text.strip().lstrip("-").isdigit() else 0)
                if not cid:
                    await message.reply_text("❌ সঠিক Channel ID দিন।")
                    return
                sd["proof_channel_id"] = cid
                st["step"] = "set_proof_ch_link"
                await message.reply_text("🔗 এখন প্রুফ চ্যানেলের পাবলিক/ইনভাইট লিংক পাঠান:")
                return

            if step == "set_proof_ch_link":
                save_settings({"proof_channel_id": sd["proof_channel_id"], "proof_channel_link": (message.text or "").strip()})
                admin_states.pop(uid, None)
                await message.reply_text("✅ প্রুফ চ্যানেল সেট হয়েছে!")
                return

            if step == "add_cpn":
                parts = (message.text or "").strip().split()
                if len(parts) < 3 or parts[1].lower() not in ("percent", "flat"):
                    await message.reply_text("❌ উদাহরণ: <code>VIP10 percent 10 100</code>")
                    return
                code = parts[0].upper()
                db.collection("market_coupons").document(code).set(
                    {
                        "code": code,
                        "discount_type": parts[1].lower(),
                        "value": float(parts[2]),
                        "max_uses": int(parts[3]) if len(parts) >= 4 and parts[3].isdigit() else 0,
                        "used_count": 0,
                        "active": True,
                    }
                )
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ কুপন <code>{code}</code> তৈরি হয়েছে!")
                return

            if step == "search_user":
                if not (message.text or "").strip().isdigit():
                    await message.reply_text("❌ সঠিক User ID লিখুন।")
                    return
                admin_states.pop(uid, None)
                await _send_user_card(client, uid, int(message.text.strip()))
                return

            if step == "u_bal_adj":
                try:
                    amt = abs(float((message.text or "").strip()))
                except Exception:
                    await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                    return
                tuid = int(sd["target_uid"])
                delta = amt * int(sd["sign"])
                adjust_user_wallet(tuid, "balance", delta)
                admin_states.pop(uid, None)
                await safe_send(client, tuid, f"💰 এডমিন আপনার ওয়ালেটে <b>{'+' if delta > 0 else ''}{fmt_bdt(delta)}৳</b> অ্যাডজাস্ট করেছেন।")
                await message.reply_text("✅ ব্যালেন্স আপডেট হয়েছে!")
                return

            if step == "add_mod":
                if not (message.text or "").strip().isdigit():
                    await message.reply_text("❌ সঠিক User ID লিখুন।")
                    return
                mid = int(message.text.strip())
                mods = list(set([int(x) for x in s.get("moderators", [])] + [mid]))
                save_settings({"moderators": mods})
                admin_states.pop(uid, None)
                await message.reply_text(f"✅ মডারেটর <code>{mid}</code> যুক্ত হয়েছে!")
                return

            if step == "bc_msg":
                target = sd["target"]
                admin_states.pop(uid, None)
                asyncio.create_task(_run_broadcast(client, uid, message, target))
                return

    # ---------- ইউজার স্টেট ----------
    if uid in user_states:
        st = user_states[uid]
        step = st["step"]
        sd = st["data"]

        # ১) সেলার ভিডিও আপলোড (একই মেসেজে লাইভ আপডেট — কোনো স্প্যাম মেসেজ হবে না!)
        if step == "sell_upload":
            batch = seller_batches.get(uid)
            if not batch:
                return
            meta = extract_video_meta(message)
            if not meta:
                batch["last_note"] = "শুধুমাত্র ভিডিও ফাইল পাঠান"
                await _notify_batch_status(client, uid, is_bulk=False)
                return
            c = get_category(batch["cat_id"])
            if not c:
                return
            max_b = int(c.get("max_batch", 200))
            if len(batch["videos"]) >= max_b:
                batch["last_note"] = f"সর্বোচ্চ {max_b}টি লিমিট পূর্ণ — এখন রিভিউতে পাঠান"
                await _notify_batch_status(client, uid, is_bulk=False)
                return

            min_dur = int(c.get("min_duration", 0))
            min_sz = float(c.get("min_size_mb", 0)) * 1024 * 1024
            if (min_dur > 0 and meta["duration"] < min_dur) or (min_sz > 0 and meta["file_size"] < min_sz):
                batch["rejected"] += 1
                batch["last_note"] = "ছোট/কোয়ালিটি কম হওয়ায় কিছু ভিডিও বাদ পড়েছে"
                await _notify_batch_status(client, uid, is_bulk=False)
                return

            fuid = meta["file_unique_id"]
            fp = make_fingerprint(meta["duration"], meta["file_size"])
            if fuid in batch["seen_uniques"] or (meta["duration"] > 0 and fp in batch["seen_fps"]) or is_video_duplicate(fuid, meta["duration"], meta["file_size"]):
                batch["dups"] += 1
                batch["last_note"] = "ডুপ্লিকেট ভিডিও বাদ দেওয়া হয়েছে"
                await _notify_batch_status(client, uid, is_bulk=False)
                return

            batch["seen_uniques"].add(fuid)
            batch["seen_fps"].add(fp)
            batch["videos"].append(meta)
            batch["last_note"] = ""
            await _notify_batch_status(client, uid, is_bulk=False)
            return

        if step == "buy_qty":
            txt = (message.text or "").strip()
            if not txt.isdigit() or int(txt) <= 0:
                await message.reply_text("❌ সঠিক সংখ্যায় লিখুন আপনি কয়টি ভিডিও কিনতে চান (যেমন: <code>125</code>)।")
                return
            user_states.pop(uid, None)
            await _show_order_summary(client, message.chat.id, uid, sd["cat_id"], int(txt), s)
            return

        if step == "buy_coupon":
            code = (message.text or "").strip().upper()
            cpn = get_coupon(code)
            user_states.pop(uid, None)
            if not cpn:
                await message.reply_text("❌ কুপন কোডটি সঠিক নয় বা মেয়াদ শেষ।")
                await _show_order_summary(client, message.chat.id, uid, sd["cat_id"], sd["qty"], s)
                return
            await _show_order_summary(client, message.chat.id, uid, sd["cat_id"], sd["qty"], s, coupon_code=code)
            return

        if step == "check_coupon":
            code = (message.text or "").strip().upper()
            cpn = get_coupon(code)
            user_states.pop(uid, None)
            if not cpn:
                await message.reply_text("❌ এই কুপন কোডটি সচল নয়।")
            else:
                v = f"{cpn['value']}%" if cpn["discount_type"] == "percent" else f"{cpn['value']}৳"
                await message.reply_text(f"✅ কুপন <code>{code}</code> সচল! ছাড়: <b>{v}</b>")
            return

        if step == "dep_amount":
            try:
                amt = float((message.text or "").strip())
            except Exception:
                await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                return
            if amt < 20:
                await message.reply_text("❌ সর্বনিম্ন ডিপোজিট ২০ টাকা।")
                return
            user_states.pop(uid, None)
            await message.reply_text(
                f"➕ ডিপোজিট পরিমাণ: <b>{fmt_bdt(amt)}৳</b> ({fmt_usdt(amt, s.get('usdt_rate', 124))} USDT)\n👇 পেমেন্ট মেথড বেছে নিন:",
                reply_markup=build_gateways_kb(f"d_pay|{amt}", s),
            )
            return

        if step == "order_proof":
            sfid = message.photo.file_id if message.photo else ""
            raw = ((message.caption if message.photo else message.text) or "").strip()
            if not sfid and len(raw) < 4:
                await message.reply_text("❌ পেমেন্টের স্ক্রিনশট অথবা TrxID / Order ID পাঠান।")
                return
            trx = normalize_trx_id(raw) if len(raw) <= 64 else ""
            dup = is_trx_used(trx) if trx else False
            if dup and not sfid:
                await message.reply_text("🚨 এই TrxID/TxHash আগে ব্যবহৃত হয়েছে! সঠিক প্রুফ দিন।")
                return
            user_states.pop(uid, None)
            oid = f"ORD{uuid.uuid4().hex[:7].upper()}"
            order_doc = dict(sd)
            order_doc.update(
                {
                    "order_id": oid,
                    "user_id": uid,
                    "user_name": f"{user.first_name or ''} {user.last_name or ''}".strip(),
                    "username": user.username or "",
                    "trx_id": trx,
                    "proof_text": raw,
                    "screenshot_fid": sfid,
                    "dup_trx": dup,
                    "status": "pending",
                    "created_at": time.time(),
                }
            )
            if db is not None:
                db.collection("market_orders").document(oid).set(order_doc)
            for aid in get_all_admin_ids():
                await _send_order_review_card(client, aid, order_doc, s)
            await message.reply_text(
                f"✅ আপনার পেমেন্ট প্রুফ জমা হয়েছে!\n🆔 Order ID: <code>{oid}</code>\n⏳ এডমিন যাচাই করে Accept করলেই সাথে সাথে প্রসেস হবে!",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
            )
            return

        if step == "wd_amount":
            try:
                amt = round(float((message.text or "").strip()), 2)
            except Exception:
                await message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
                return
            min_w = float(s.get("min_withdraw", 100.0))
            max_w = float(s.get("max_withdraw", 50000.0))
            bal = float(get_user_doc(uid).get("balance", 0.0))
            if amt < min_w or amt > min(max_w, bal):
                await message.reply_text(f"❌ {fmt_bdt(min_w)}৳ থেকে {fmt_bdt(min(max_w, bal))}৳ এর মধ্যে লিখুন।")
                return
            sd["amount"] = amt
            st["step"] = "wd_address"
            await message.reply_text("📋 আপনার পেমেন্ট নাম্বার / Binance Pay ID / USDT Wallet Address লিখে পাঠান:")
            return

        if step == "wd_address":
            addr = (message.text or "").strip()
            if len(addr) < 5:
                await message.reply_text("❌ সঠিক নাম্বার বা এড্রেস লিখুন।")
                return
            amt = float(sd["amount"])
            fee_pct = float(s.get("withdraw_fee_pct", 0.0))
            fee = round(amt * fee_pct / 100.0, 2)
            net_amt = round(amt - fee, 2)
            if not deduct_balance_atomic(uid, amt):
                await message.reply_text("⚠️ অপর্যাপ্ত ব্যালেন্স! আবার চেষ্টা করুন।")
                user_states.pop(uid, None)
                return
            user_states.pop(uid, None)
            wid = f"WD{uuid.uuid4().hex[:7].upper()}"
            w_doc = {
                "wd_id": wid,
                "user_id": uid,
                "user_name": f"{user.first_name or ''} {user.last_name or ''}".strip(),
                "gateway": sd["gateway"],
                "address": addr,
                "amount": amt,
                "fee": fee,
                "net_amount": net_amt,
                "status": "pending",
                "created_at": time.time(),
            }
            if db is not None:
                db.collection("market_withdrawals").document(wid).set(w_doc)
                db.collection("market_users").document(str(uid)).set({"saved_payout": addr}, merge=True)
            for aid in get_all_admin_ids():
                await _send_wd_review_card(client, aid, w_doc, s)
            await message.reply_text(
                f"✅ উইথড্র রিকোয়েস্ট জমা হয়েছে!\n🆔 <code>{wid}</code>\n💵 আপনি পাবেন: <b>{fmt_bdt(net_amt)}৳</b> (ফি: {fmt_bdt(fee)}৳)\n⏳ এডমিন পেমেন্ট করলেই কনফার্মেশন পাবেন।",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 মেইন মেনু", callback_data="back_home")]]),
            )
            return

        if step == "support_msg":
            user_states.pop(uid, None)
            ref_line = f"\n🆔 অর্ডার রেফারেন্স: <code>{sd['order_id']}</code>" if sd.get("order_id") else ""
            hdr = f"🆘 <b>সাপোর্ট মেসেজ!</b>\n👤 {esc(user.first_name)} (<code>{uid}</code>){ref_line}\n━━━━━━━━━━━━━━━━━━\n"
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("↩️ রিপ্লাই দিন", callback_data=f"msg_u|{uid}")]])
            for aid in get_all_admin_ids():
                try:
                    if message.photo:
                        await client.send_photo(aid, message.photo.file_id, caption=hdr + esc(message.caption or ""), reply_markup=kb)
                    else:
                        await safe_send(client, aid, hdr + esc(message.text or ""), kb)
                except Exception:
                    pass
            await message.reply_text("✅ আপনার মেসেজ এডমিনের কাছে পাঠানো হয়েছে।")
            return


# ================= ১৬. ব্রডকাস্ট এক্সিকিউটর =================
async def _run_broadcast(client: Client, admin_uid: int, src: Message, target: str):
    if db is None:
        return
    uids = []
    for d in db.collection("market_users").stream():
        u = d.to_dict() or {}
        if u.get("is_banned"):
            continue
        if target == "sellers" and int(u.get("total_sold", 0)) <= 0:
            continue
        if target == "buyers" and int(u.get("total_bought", 0)) <= 0:
            continue
        if target == "rich" and float(u.get("balance", 0)) < 100:
            continue
        uids.append(int(u.get("user_id") or d.id))

    msg = await safe_send(client, admin_uid, f"📣 ব্রডকাস্ট চলছে... মোট টার্গেট: {len(uids)} জন")
    ok = fail = 0
    for i, tuid in enumerate(uids, 1):
        try:
            await src.copy(tuid)
            ok += 1
        except FloodWait as fw:
            await asyncio.sleep(int(getattr(fw, "value", 3)) + 1)
            try:
                await src.copy(tuid)
                ok += 1
            except Exception:
                fail += 1
        except Exception:
            fail += 1
        await asyncio.sleep(0.05)
    if msg:
        await msg.edit_text(f"✅ ব্রডকাস্ট সম্পন্ন!\nসফল: {ok} | ব্যর্থ: {fail}")


# ================= ১৭. Render Keep-Alive সার্ভার =================
async def health_handler(request):
    return web.json_response(
        {
            "status": "ok",
            "bot": GLOBAL_BOT_USERNAME or "starting",
            "uptime_minutes": int((time.time() - BOT_START_TIME) // 60),
            "active_deliveries": len(active_deliveries),
        }
    )


async def start_web_server():
    web_app = web.Application()
    web_app.router.add_get("/", health_handler)
    web_app.router.add_get("/health", health_handler)
    runner = web.AppRunner(web_app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    print(f"🌐 Keep-alive server listening on port {PORT}")


async def main():
    global GLOBAL_BOT_USERNAME
    try:
        init_firebase()
        await start_web_server()
        await app.start()
        me = await app.get_me()
        GLOBAL_BOT_USERNAME = me.username or ""
        print(f"🛍 Video Buy & Sell Marketplace Bot running as @{GLOBAL_BOT_USERNAME}")
        await idle()
        await app.stop()
    except Exception:
        traceback.print_exc()


if __name__ == "__main__":
    try:
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        pass
    except Exception:
        traceback.print_exc()
