import asyncio, os, json, secrets, shutil, time, socket, ipaddress, logging, base64
from pathlib import Path
from urllib.parse import urlsplit, urljoin, unquote, quote, parse_qs
import aiohttp
from aiohttp import web
from pyrogram import Client, filters
from pyrogram.handlers import MessageHandler, CallbackQueryHandler
from pyrogram.types import (ReplyKeyboardMarkup, InlineKeyboardMarkup,
                            InlineKeyboardButton, BotCommand)

logging.basicConfig(level=logging.INFO)

ADMIN = 671292689
ROOT = Path('/data'); ROOT.mkdir(exist_ok=True)
FILES = ROOT / 'files'; FILES.mkdir(exist_ok=True)
TMP = ROOT / 'tmp'                  # فایل‌های موقت (thumbnail) - در هر شروع پاک می‌شود
LIMIT = 2000 * 1024 * 1024          # سقف هر فایل / هر تورنت
RESERVE = 256 * 1024 * 1024         # فضای آزاد که همیشه باید باقی بماند
MAX_QUEUE = 20                      # حداکثر کارهای منتظر در صف
MAX_PARALLEL = 5                    # حداکثر مقدار قابل انتخاب برای عملیات همزمان
SAFE_PARALLEL = 3                   # بیشتر از این برای 1GB رم توصیه نمی‌شود
RAM_LIMIT = int(os.getenv('RAM_LIMIT_MB', '1024')) * 2**20   # سقف رم (پیش‌فرض 1GB)
CPU_LIMIT = float(os.getenv('CPU_LIMIT', '0.25'))            # سقف CPU (پیش‌فرض 0.25 vCPU)
DISK_WARN = 512 * 1024 * 1024       # هشدار وقتی فضای آزاد کمتر از این شد
WARN_EVERY = 180                    # حداقل فاصلهٔ ثانیه‌ای بین دو هشدار

ENGINES = {'aria2': 'aria2', 'qbittorrent': 'qBittorrent'}
MODES = {'both': '🔗+📤 هر دو', 'link': '🔗 فقط لینک', 'telegram': '📤 فقط تلگرام'}
SENDAS = {'document': '📄 فایل', 'video': '🎬 ویدیو', 'audio': '🎵 موزیک', 'auto': '🤖 خودکار'}

VIDEO_EXT = {'.mp4', '.mkv', '.mov', '.avi', '.webm', '.m4v', '.mpg', '.mpeg', '.wmv', '.flv', '.3gp', '.ts'}
AUDIO_EXT = {'.mp3', '.m4a', '.flac', '.wav', '.ogg', '.opus', '.aac', '.wma'}

QUEUE = None        # در main ساخته می‌شود
slot_cv = None      # در main ساخته می‌شود
media_sem = None    # در main ساخته می‌شود (فقط یک ffmpeg/ffprobe همزمان)
active = 0          # تعداد کارهای در حال اجرا
bg = set()
client = None
ready = False
cpu_pct = None
jobs = {}           # job_id -> Job
pending = {}        # pid -> message (در انتظار انتخاب موتور)

# ---------------------------------------------------------------- تنظیمات
SET_DB = ROOT / 'settings.json'
S = {'engine': 'aria2', 'mode': 'both', 'sendas': 'document', 'ask': True,
     'parallel': 1, 'ramwarn': 80}
try:
    _l = json.loads(SET_DB.read_text())
    if _l.get('engine') in ENGINES: S['engine'] = _l['engine']
    if _l.get('mode') in MODES: S['mode'] = _l['mode']
    if _l.get('sendas') in SENDAS: S['sendas'] = _l['sendas']
    if isinstance(_l.get('ask'), bool): S['ask'] = _l['ask']
    if isinstance(_l.get('parallel'), int) and 1 <= _l['parallel'] <= MAX_PARALLEL: S['parallel'] = _l['parallel']
    if isinstance(_l.get('ramwarn'), int) and 50 <= _l['ramwarn'] <= 95: S['ramwarn'] = _l['ramwarn']
except Exception:
    pass

def save_settings():
    p = ROOT / 'settings.tmp'; p.write_text(json.dumps(S)); p.replace(SET_DB)

DB = ROOT / 'links.json'
try: links = json.loads(DB.read_text())
except Exception: links = {}

def save():
    p = ROOT / 'links.tmp'; p.write_text(json.dumps(links)); p.replace(DB)

# ---------------------------------------------------------------- منابع سیستم (رم / سی‌پی‌یو)
def _read(path):
    try: return Path(path).read_text().strip()
    except Exception: return None

def _rss_total():
    try:
        page = os.sysconf('SC_PAGE_SIZE'); t = 0
        for d in Path('/proc').iterdir():
            if d.name.isdigit():
                try: t += int((d / 'statm').read_text().split()[1]) * page
                except Exception: pass
        return t
    except Exception:
        return None

def mem_info():
    """(مصرف، سقف) رم به بایت؛ کش فایل‌ها از مصرف کم می‌شود."""
    limit = RAM_LIMIT
    used = None
    v2 = _read('/sys/fs/cgroup/memory.current')
    if v2 and v2.isdigit():
        used = int(v2)
        lim = _read('/sys/fs/cgroup/memory.max')
        if lim and lim.isdigit(): limit = min(limit, int(lim))
        for line in (_read('/sys/fs/cgroup/memory.stat') or '').splitlines():
            k, _, v = line.partition(' ')
            if k == 'inactive_file' and v.isdigit():
                used = max(0, used - int(v)); break
    else:
        v1 = _read('/sys/fs/cgroup/memory/memory.usage_in_bytes')
        if v1 and v1.isdigit():
            used = int(v1)
            lim = _read('/sys/fs/cgroup/memory/memory.limit_in_bytes')
            if lim and lim.isdigit(): limit = min(limit, int(lim))
            for line in (_read('/sys/fs/cgroup/memory/memory.stat') or '').splitlines():
                k, _, v = line.partition(' ')
                if k == 'total_inactive_file' and v.isdigit():
                    used = max(0, used - int(v)); break
    if used is None:
        used = _rss_total()
        if used is None: return None
    return used, limit

def cpu_ns():
    v = _read('/sys/fs/cgroup/cpu.stat')
    if v:
        for line in v.splitlines():
            if line.startswith('usage_usec'):
                try: return int(line.split()[1]) * 1000
                except Exception: pass
    v = _read('/sys/fs/cgroup/cpuacct/cpuacct.usage')
    if v and v.isdigit(): return int(v)
    return None

def res_line():
    mi = mem_info()
    ram = f'{mi[0]/2**20:.0f}/{mi[1]/2**20:.0f} MiB ({mi[0]/mi[1]:.0%})' if mi else 'نامشخص'
    cpu = f'{cpu_pct:.0f}%' if cpu_pct is not None else 'نامشخص'
    free = shutil.disk_usage(ROOT).free / 2**30
    return f'🧠 رم: {ram}\n🖥 CPU (از سهمیه): {cpu}\n🟢 دیسک آزاد: {free:.2f} GiB'

# ---------------------------------------------------------------- ابزارها
class Job:
    def __init__(self, message, engine, out, sendas, label):
        self.id = secrets.token_hex(4)
        self.message = message
        self.engine = engine
        self.out = out
        self.sendas = sendas
        self.label = label
        self.msg = None
        self.task = None
        self.dir = None
        self.cancelled = False
        self.need = 0             # بایت‌های باقی‌مانده برای دانلود (برای رزرو دیسک)
        self.brief = 'در صف'
        self.state = 'queued'     # queued / running / done

def queued_count():
    return sum(1 for j in jobs.values() if j.state == 'queued')

def running_count():
    return sum(1 for j in jobs.values() if j.state == 'running')

def usage():
    u = shutil.disk_usage(ROOT)
    return f'💾 کل: {u.total/2**30:.2f} GiB\n📦 مصرف: {u.used/2**30:.2f} GiB\n🟢 آزاد: {u.free/2**30:.2f} GiB'

def check(n=0, job=None):
    """n = بایت‌های باقی‌مانده‌ای که این کار هنوز باید روی دیسک بنویسد."""
    if n > LIMIT: raise ValueError('حجم بیشتر از سقف ۲۰۰۰ MiB است')
    if job is not None: job.need = n
    reserved = sum(j.need for j in jobs.values() if j is not job and j.state == 'running')
    if shutil.disk_usage(ROOT).free < n + reserved + RESERVE:
        raise ValueError('فضای کافی وجود ندارد (با احتساب کارهای همزمان)؛ فایل‌های قدیمی را حذف کنید')

def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

async def safe_url(url):
    p = urlsplit(url)
    if p.scheme not in ('http', 'https') or not p.hostname or p.username or p.password:
        raise ValueError('فقط لینک عمومی HTTP/HTTPS مجاز است')
    infos = await asyncio.get_running_loop().getaddrinfo(
        p.hostname, p.port or (443 if p.scheme == 'https' else 80), type=socket.SOCK_STREAM)
    if not infos or any(not ipaddress.ip_address(x[4][0].split('%')[0]).is_global for x in infos):
        raise ValueError('آدرس خصوصی مجاز نیست')
    return url

def get_media(m):
    return m.document or m.video or m.audio or m.voice or m.animation or m.photo

def default_name(m):
    if m.photo: return 'photo.jpg'
    if m.voice: return 'voice.ogg'
    if m.video or m.animation: return 'video.mp4'
    if m.audio: return 'audio.mp3'
    return 'telegram-file'

def is_torrent(m, text):
    if m.document and (m.document.file_name or '').lower().endswith('.torrent'): return True
    if text.startswith('magnet:'): return True
    if text.startswith(('http://', 'https://')):
        return urlsplit(text.split()[0]).path.lower().endswith('.torrent')
    return False

def make_label(m, text):
    media = get_media(m)
    if media:
        return (getattr(media, 'file_name', None) or default_name(m))[:30]
    if text.startswith('magnet:'):
        try:
            dn = parse_qs(urlsplit(text.split()[0]).query).get('dn')
            if dn: return dn[0][:30]
        except Exception: pass
        return 'magnet'
    first = text.split()[0] if text.split() else text
    return (Path(unquote(urlsplit(first).path)).name or first)[:30]

def indexed():
    return {str((FILES / v).resolve()) for v in links.values()}

def cleanup(job_dir):
    """فایل‌های ایندکس‌نشده (ناقص) و پوشه‌های خالی را پاک می‌کند."""
    if not job_dir or not job_dir.exists(): return
    known = indexed()
    for p in list(job_dir.rglob('*')):
        try:
            if (p.is_file() or p.is_symlink()) and (p.is_symlink() or str(p.resolve()) not in known):
                p.unlink(missing_ok=True)
        except Exception: pass
    for d in sorted([x for x in job_dir.rglob('*') if x.is_dir()], reverse=True):
        try: d.rmdir()
        except OSError: pass
    try: job_dir.rmdir()
    except OSError: pass

def purge_orphans():
    shutil.rmtree(TMP, ignore_errors=True)
    known = indexed()
    for p in list(FILES.iterdir()):
        if p.is_dir(): cleanup(p)
        elif str(p.resolve()) not in known: p.unlink(missing_ok=True)

def remove_token(token):
    rel = links.pop(token, None)
    if not rel: return False
    p = FILES / rel
    p.unlink(missing_ok=True); save()
    d = p.parent
    try:
        while d != FILES and d.is_relative_to(FILES):
            d.rmdir(); d = d.parent
    except OSError: pass
    return True

async def wake():
    """بیدار کردن توزیع‌کننده بعد از تغییر تنظیمات یا لغو کار."""
    if slot_cv is None: return
    async with slot_cv:
        slot_cv.notify_all()

# ---------------------------------------------------------------- کیبوردها
KB = ReplyKeyboardMarkup([
    ['📥 دانلود و آپلود', '📊 وضعیت'],
    ['💾 فضا', '📂 فایل‌ها'],
    ['⚙️ تنظیمات', '❌ لغو'],
    ['🗑 حذف فایل', '❓ راهنما']], resize_keyboard=True)

HELP = ('🤖 ربات خصوصی انتقال فایل\n'
        '/start شروع\n/help راهنما\n/status وضعیت کارها، صف و منابع سرور\n'
        '/cancel لغو کار (یا /cancel all برای لغو همه)\n'
        '/storage فضای دیسک\n/files فایل‌ها و لینک‌ها\n/delete شناسه — حذف فایل\n'
        '/settings پنل تنظیمات\n'
        '/engine aria2 یا qbittorrent\n/mode both یا link یا telegram\n'
        '/sendas document یا video یا audio یا auto\n/ask on یا off (پرسیدن موتور برای تورنت)\n'
        f'/parallel عدد ۱ تا {MAX_PARALLEL} (تعداد عملیات همزمان)\n'
        '/ramwarn عدد ۵۰ تا ۹۵ (درصد مصرف رم برای هشدار)\n\n'
        'لینک HTTP، مگنت، فایل یا تورنت را بفرستید. روی پیام پیشرفت هر کار، دکمهٔ ❌ لغو وجود دارد.\n'
        'عملیات همزمان: تعداد کارهایی که هم‌زمان اجرا می‌شوند از تنظیمات قابل تغییر است؛ بقیه در صف می‌مانند. '
        'اگر مصرف رم از آستانه بیشتر شود یا فضای دیسک کم شود، هشدار همراه دکمهٔ لغو برای هر کار ارسال می‌شود.\n'
        'حالت خروجی link: ذخیره و لینک مستقیم؛ telegram: ارسال تلگرام؛ both: هر دو.\n'
        'نوع ارسال به تلگرام: فایل / ویدیو / موزیک / خودکار (بر اساس پسوند). ویدیوها با پیش‌نمایش و مدت زمان ارسال می‌شوند.\n'
        'اگر «پرسیدن موتور» روشن باشد، برای هر تورنت/مگنت انتخاب aria2 یا qBittorrent پرسیده می‌شود؛ '
        'در غیر این صورت موتور پیش‌فرض خودکار استفاده می‌شود.\n'
        'سقف هر فایل و مجموع هر تورنت ۲۰۰۰ MiB، مشروط به فضای آزاد (فضای کارهای همزمان هم حساب می‌شود). '
        'برای تورنت چندفایلی هر فایل جدا ارسال می‌شود. فایل‌ها خودکار پاک نمی‌شوند. '
        'لینک بدون انقضای زمانی است اما دارندهٔ آن دسترسی دارد؛ آن را محرمانه نگه دارید. '
        'پس از راه‌اندازی مجدد کار ناقص حذف می‌شود و باید دوباره ارسال کنید. '
        'فقط محتوای مجاز و متعلق به خودتان را منتقل کنید.')

def cancel_markup(job):
    return InlineKeyboardMarkup([[InlineKeyboardButton('❌ لغو', callback_data='cancel:' + job.id)]])

def cancel_menu():
    rows = [[InlineKeyboardButton(f"❌ {'▶️' if j.state == 'running' else '⏳'} {j.label}",
                                  callback_data='cancel:' + j.id)]
            for j in jobs.values() if j.state in ('queued', 'running')]
    if not rows: return None
    rows.append([InlineKeyboardButton('🛑 لغو همه', callback_data='cancel:all')])
    return InlineKeyboardMarkup(rows)

def settings_text():
    ask = 'روشن ✅' if S['ask'] else 'خاموش ⛔️'
    t = ('⚙️ تنظیمات\n\n'
         f"🧲 موتور پیش‌فرض: {ENGINES[S['engine']]}\n"
         f'❓ پرسیدن موتور برای تورنت/مگنت: {ask}\n'
         f"🎯 خروجی: {MODES[S['mode']]}\n"
         f"📤 نوع ارسال به تلگرام: {SENDAS[S['sendas']]}\n"
         f"⚡ عملیات همزمان: {S['parallel']} (در حال اجرا: {running_count()})\n"
         f"🧠 آستانهٔ هشدار رم: {S['ramwarn']}%\n\n" + res_line())
    if S['parallel'] > SAFE_PARALLEL:
        t += (f'\n\n⚠️ با 1GB رم و 0.25 vCPU بیشتر از {SAFE_PARALLEL} عملیات همزمان توصیه نمی‌شود؛ '
              'qBittorrent رم بیشتری از aria2 مصرف می‌کند.')
    return t

def settings_markup():
    def b(label, key, val):
        return InlineKeyboardButton(('✅ ' if S[key] == val else '') + label, callback_data=f'set:{key}:{val}')
    ask_label = '❓ پرسیدن موتور: روشن' if S['ask'] else '❓ پرسیدن موتور: خاموش'
    return InlineKeyboardMarkup([
        [b('aria2', 'engine', 'aria2'), b('qBittorrent', 'engine', 'qbittorrent')],
        [InlineKeyboardButton(ask_label, callback_data='set:ask:toggle')],
        [b('🔗+📤 هر دو', 'mode', 'both')],
        [b('🔗 لینک', 'mode', 'link'), b('📤 تلگرام', 'mode', 'telegram')],
        [b('📄 فایل', 'sendas', 'document'), b('🎬 ویدیو', 'sendas', 'video')],
        [b('🎵 موزیک', 'sendas', 'audio'), b('🤖 خودکار', 'sendas', 'auto')],
        [InlineKeyboardButton('⚡ عملیات همزمان:', callback_data='set:noop:0')],
        [b(str(i), 'parallel', i) for i in range(1, MAX_PARALLEL + 1)],
        [InlineKeyboardButton('🧠 آستانهٔ هشدار رم:', callback_data='set:noop:0')],
        [b('70%', 'ramwarn', 70), b('80%', 'ramwarn', 80), b('90%', 'ramwarn', 90)],
    ])

# ---------------------------------------------------------------- ویرایش پیام و پیشرفت
async def jedit(job, text, final=False, brief=None):
    job.brief = brief or text.splitlines()[0][:100]
    try:
        await job.msg.edit_text(text, reply_markup=None if final else cancel_markup(job))
    except Exception:
        pass

async def progress(job, done, total, phase, stamp, extra=''):
    now = time.monotonic()
    gap = 4 if running_count() <= 1 else 6
    if stamp[0] and now - stamp[0] < gap: return
    stamp[0] = now
    ratio = min(1, done / total) if total and total > 0 else 0
    n = int(ratio * 12)
    await jedit(job, f'{phase}\n' + '🟩' * n + '⬜' * (12 - n) +
                f' {ratio:.0%}\n{done/2**20:.1f} / {max(total, 0)/2**20:.1f} MiB' + extra,
                brief=f'{phase} {ratio:.0%}')

def tg_cb(job, phase, stamp):
    async def cb(a, b):
        await progress(job, a, b, phase, stamp)
    return cb

# ---------------------------------------------------------------- دانلود HTTP
async def download_http(url, path, job):
    stamp = [0.0]; count = 0
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=120)
    async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as s:
        for _ in range(8):
            await safe_url(url)
            async with s.get(url, allow_redirects=False) as r:
                if r.status in (301, 302, 303, 307, 308):
                    loc = r.headers.get('Location')
                    if not loc: raise ValueError('تغییر مسیر نامعتبر')
                    url = urljoin(url, loc)
                    continue
                r.raise_for_status()
                total = int(r.headers.get('Content-Length') or 0)
                check(total, job)
                with path.open('wb') as f:
                    async for chunk in r.content.iter_chunked(262144):
                        count += len(chunk)
                        if count > LIMIT: raise ValueError('سقف حجم رد شد')
                        check(max(0, total - count) if total else 0, job)
                        f.write(chunk)
                        await progress(job, count, total, '📥 دانلود', stamp)
                job.need = 0
                return
        raise ValueError('تعداد تغییر مسیر بیش از حد')

# ---------------------------------------------------------------- تورنت
async def torrent(source, folder, job, chosen):
    proc = None
    try:
        if chosen == 'aria2':
            secret = secrets.token_hex(24)
            port = free_port()
            try:
                proc = await asyncio.create_subprocess_exec(
                    'aria2c', '--enable-rpc', '--rpc-listen-all=false', f'--rpc-listen-port={port}',
                    '--rpc-secret=' + secret, '--dir=' + str(folder), '--seed-time=0',
                    '--file-allocation=none', '--bt-max-peers=30', '--max-connection-per-server=2',
                    '--disk-cache=8M', '--console-log-level=error',
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            except FileNotFoundError:
                raise ValueError('aria2c روی سرور نصب نیست')
            async with aiohttp.ClientSession() as s:
                async def rpc(method, args=None):
                    payload = {'jsonrpc': '2.0', 'id': '1', 'method': 'aria2.' + method,
                               'params': ['token:' + secret] + (args or [])}
                    async with s.post(f'http://127.0.0.1:{port}/jsonrpc', json=payload) as r:
                        data = await r.json(content_type=None)
                    if 'error' in data: raise ValueError(data['error'].get('message', 'خطای aria2'))
                    return data['result']
                for _ in range(60):
                    if proc.returncode is not None:
                        raise ValueError('aria2 اجرا نشد')
                    try:
                        await rpc('getVersion'); break
                    except aiohttp.ClientError:
                        await asyncio.sleep(0.5)
                else:
                    raise ValueError('aria2 پاسخ نداد')
                if source.startswith('magnet:'):
                    gid = await rpc('addUri', [[source]])
                else:
                    gid = await rpc('addTorrent', [base64.b64encode(Path(source).read_bytes()).decode()])
                keys = ['status', 'totalLength', 'completedLength', 'downloadSpeed',
                        'followedBy', 'errorMessage', 'connections']
                stamp = [0.0]
                while True:
                    d = await rpc('tellStatus', [gid, keys])
                    total = int(d.get('totalLength', 0)); done = int(d.get('completedLength', 0))
                    if total > LIMIT: raise ValueError('مجموع تورنت بیش از سقف است')
                    check(max(0, total - done), job)
                    extra = f"\n⚡ {int(d.get('downloadSpeed', 0))/2**20:.2f} MiB/s | 🔗 {d.get('connections', 0)}"
                    await progress(job, done, total, '🧲 aria2', stamp, extra)
                    if d.get('followedBy'):
                        gid = d['followedBy'][0]; continue
                    st = d.get('status')
                    if st == 'complete': break
                    if st in ('error', 'removed'):
                        raise ValueError(d.get('errorMessage') or 'خطای تورنت')
                    await asyncio.sleep(3)
        else:
            port = free_port()
            cfg = folder / 'qprofile/qBittorrent/config'; cfg.mkdir(parents=True, exist_ok=True)
            (cfg / 'qBittorrent.conf').write_text(
                '[LegalNotice]\nAccepted=true\n[Preferences]\nWebUI\\Address=127.0.0.1\n'
                f'WebUI\\Port={port}\n'
                'WebUI\\LocalHostAuth=false\nWebUI\\HostHeaderValidation=false\nWebUI\\CSRFProtection=false\n'
                'Connection\\GlobalDLLimit=0\nConnection\\GlobalUPLimit=64\n')
            try:
                proc = await asyncio.create_subprocess_exec(
                    'qbittorrent-nox', '--profile=' + str(folder / 'qprofile'), f'--webui-port={port}',
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            except FileNotFoundError:
                raise ValueError('qbittorrent-nox روی سرور نصب نیست')
            base = f'http://127.0.0.1:{port}/api/v2/'
            async with aiohttp.ClientSession() as s:
                for _ in range(80):
                    if proc.returncode is not None:
                        raise ValueError('qBittorrent اجرا نشد')
                    try:
                        async with s.get(base + 'app/version') as r:
                            if r.status == 200: break
                    except aiohttp.ClientError:
                        pass
                    await asyncio.sleep(0.5)
                else:
                    raise ValueError('qBittorrent پاسخ نداد')
                form = aiohttp.FormData(); form.add_field('savepath', str(folder / 'payload'))
                if source.startswith('magnet:'):
                    form.add_field('urls', source)
                else:
                    form.add_field('torrents', Path(source).read_bytes(), filename='input.torrent',
                                   content_type='application/x-bittorrent')
                async with s.post(base + 'torrents/add', data=form) as r:
                    if r.status != 200 or (await r.text()).strip() != 'Ok.':
                        raise ValueError('افزودن تورنت ناموفق بود')
                stamp = [0.0]
                while True:
                    async with s.get(base + 'torrents/info') as r:
                        rows = await r.json(content_type=None)
                    if rows:
                        d = rows[0]
                        total = d.get('total_size', d.get('size', 0)) or 0
                        done = d.get('completed', 0) or 0
                        if total > LIMIT: raise ValueError('مجموع تورنت بیش از سقف است')
                        check(max(0, total - done), job)
                        extra = f"\n⚡ {d.get('dlspeed', 0)/2**20:.2f} MiB/s | 🌱 {d.get('num_seeds', 0)}"
                        await progress(job, done, total, '🧲 qBittorrent', stamp, extra)
                        if d.get('state') in ('error', 'missingFiles'): raise ValueError('خطای qBittorrent')
                        if d.get('progress', 0) >= 1: break
                    await asyncio.sleep(3)
    finally:
        if proc and proc.returncode is None:
            proc.terminate()
            try: await asyncio.wait_for(proc.wait(), 10)
            except asyncio.TimeoutError:
                proc.kill(); await proc.wait()

# ---------------------------------------------------------------- ffprobe / ffmpeg (سبک و یک‌به‌یک)
def _low_priority():
    try: os.nice(10)
    except Exception: pass

async def _run_media(args, timeout, capture=False):
    """اجرای ffprobe/ffmpeg با اولویت پایین؛ هنگام لغو یا تایم‌اوت حتماً بسته می‌شود."""
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *args, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE if capture else asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL, preexec_fn=_low_priority)
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
        return out if proc.returncode == 0 else None
    finally:
        if proc and proc.returncode is None:
            try: proc.kill()
            except Exception: pass
            try: await proc.wait()
            except Exception: pass

async def probe(p):
    try:
        out = await _run_media(
            ['ffprobe', '-v', 'error', '-select_streams', 'v:0',
             '-show_entries', 'stream=width,height:format=duration', '-of', 'json', str(p)],
            30, capture=True)
        if not out: return {}
        d = json.loads(out)
        return {'duration': int(float(d['format']['duration'])),
                'width': int(d['streams'][0]['width']), 'height': int(d['streams'][0]['height'])}
    except asyncio.CancelledError:
        raise
    except Exception:
        return {}

async def make_thumb(p, duration):
    """یک فریم کوچک (حداکثر 320px) از ویدیو می‌گیرد؛ در صورت هر مشکلی None برمی‌گرداند."""
    TMP.mkdir(parents=True, exist_ok=True)
    out = TMP / (secrets.token_hex(6) + '.jpg')
    ss = max(0, min(int(duration or 0) // 10, 60))
    try:
        await _run_media(
            ['ffmpeg', '-nostdin', '-v', 'error', '-ss', str(ss), '-i', str(p),
             '-frames:v', '1', '-vf', 'scale=320:-2', '-q:v', '5', '-y', str(out)], 60)
        if out.exists() and 0 < out.stat().st_size < 200 * 1024:
            return out
    except asyncio.CancelledError:
        out.unlink(missing_ok=True)
        raise
    except Exception:
        pass
    out.unlink(missing_ok=True)
    return None

# ---------------------------------------------------------------- ارسال به تلگرام
def kind_for(p, sendas):
    ext = p.suffix.lower()
    if sendas == 'video': return 'video' if ext in VIDEO_EXT else 'document'
    if sendas == 'audio': return 'audio' if ext in AUDIO_EXT else 'document'
    if sendas == 'auto':
        if ext in VIDEO_EXT: return 'video'
        if ext in AUDIO_EXT: return 'audio'
    return 'document'

async def send_file(job, p, cb):
    chat = job.message.chat.id
    kind = kind_for(p, job.sendas)
    if kind == 'video':
        thumb = None
        try:
            async with media_sem:
                meta = await probe(p)
                thumb = await make_thumb(p, meta.get('duration', 0))
            if thumb: meta['thumb'] = str(thumb)
            return await client.send_video(chat, str(p), caption=p.name, supports_streaming=True,
                                           progress=cb, **meta)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error('send_video failed (%s); fallback to document', type(e).__name__)
        finally:
            if thumb: thumb.unlink(missing_ok=True)
    elif kind == 'audio':
        try:
            return await client.send_audio(chat, str(p), caption=p.name, progress=cb)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error('send_audio failed (%s); fallback to document', type(e).__name__)
    await client.send_document(chat, str(p), caption=p.name, progress=cb)

# ---------------------------------------------------------------- اجرای کار
async def run_job(job):
    message = job.message; chosen = job.engine; out = job.out; jdir = job.dir
    await jedit(job, '📥 آماده‌سازی')
    media = get_media(message)
    if media:
        size = getattr(media, 'file_size', 0) or 0; check(size, job)
        name = Path(getattr(media, 'file_name', None) or default_name(message)).name
        path = jdir / name; stamp = [0.0]
        await client.download_media(message, file_name=str(path),
                                    progress=tg_cb(job, '📥 دریافت از تلگرام', stamp))
        job.need = 0
        if name.lower().endswith('.torrent'):
            await asyncio.wait_for(torrent(str(path), jdir, job, chosen), 24 * 3600)
            path.unlink(missing_ok=True)
    else:
        source = (message.text or '').strip().split()[0]
        if source.startswith('magnet:'):
            await asyncio.wait_for(torrent(source, jdir, job, chosen), 24 * 3600)
        else:
            name = Path(unquote(urlsplit(source).path)).name or 'download.bin'; name = name[:150]
            if name in ('.', '..'): name = 'download.bin'
            path = jdir / name
            await download_http(source, path, job)
            if name.lower().endswith('.torrent'):
                await asyncio.wait_for(torrent(str(path), jdir, job, chosen), 24 * 3600)
                path.unlink(missing_ok=True)
    job.need = 0
    shutil.rmtree(jdir / 'qprofile', ignore_errors=True)
    for extra in jdir.rglob('*.aria2'): extra.unlink(missing_ok=True)
    paths = sorted(p for p in jdir.rglob('*') if p.is_file() and not p.is_symlink())
    if not paths: raise ValueError('فایلی پیدا نشد')
    base = os.getenv('PUBLIC_URL', '').rstrip('/')
    for i, p in enumerate(paths, 1):
        size = p.stat().st_size
        if size > LIMIT: raise ValueError('فایل بزرگ‌تر از سقف ارسال است')
        token = secrets.token_urlsafe(24); links[token] = str(p.relative_to(FILES)); save()
        link = base + '/f/' + token if base else 'برای لینک، PUBLIC_URL را در تنظیمات وارد کنید'
        if out in ('both', 'link'):
            await message.reply_text(f'🔗 {p.name}\nشناسه حذف: {token}\n{link}', disable_web_page_preview=True)
        if out in ('both', 'telegram'):
            if size == 0:
                await message.reply_text(f'⚠️ {p.name} خالی است و ارسال نشد')
                continue
            stamp = [0.0]
            await send_file(job, p, tg_cb(job, f'📤 ارسال تلگرام ({i}/{len(paths)})', stamp))

async def cancel_job(job):
    if job.state == 'done': return False
    job.cancelled = True
    if job.state == 'running':
        if job.task: job.task.cancel()
    else:
        job.state = 'done'; jobs.pop(job.id, None)
        await jedit(job, '🚫 لغو شد', True)
        await wake()
    return True

async def cancel_all():
    n = 0
    for j in list(jobs.values()):
        if await cancel_job(j): n += 1
    n += len(pending); pending.clear()
    return n

async def runner(job):
    """اجرای یک کار؛ هر کار در تسک جداگانه اجرا می‌شود (اجرای همزمان)."""
    global active
    try:
        if job.cancelled:
            await jedit(job, '🚫 لغو شد', True)
            return
        job.dir = FILES / secrets.token_hex(12); job.dir.mkdir(parents=True, exist_ok=True)
        job.task = asyncio.create_task(run_job(job))
        try:
            await job.task
            await jedit(job, '✅ انجام شد؛ فایل‌ها تا حذف دستی نگهداری می‌شوند', True)
        except asyncio.CancelledError:
            cleanup(job.dir)
            await jedit(job, '🚫 لغو شد؛ فایل‌های ناقص حذف شدند', True)
        except Exception as e:
            cleanup(job.dir)
            await jedit(job, '❌ ' + (str(e) or type(e).__name__)[:700], True)
            logging.error('Job failed: %s', type(e).__name__)
    finally:
        job.state = 'done'; job.need = 0; jobs.pop(job.id, None)
        async with slot_cv:
            active -= 1
            slot_cv.notify_all()

async def dispatcher():
    """کارها را به ترتیب از صف برمی‌دارد و تا سقف «عملیات همزمان» اجرا می‌کند."""
    global active
    while True:
        job = await QUEUE.get()
        try:
            async with slot_cv:
                await slot_cv.wait_for(lambda: active < S['parallel'] or job.cancelled)
                if job.cancelled or job.state != 'queued':
                    continue
                active += 1
                job.state = 'running'
                job.brief = 'در حال شروع'
            t = asyncio.create_task(runner(job)); bg.add(t); t.add_done_callback(bg.discard)
        finally:
            QUEUE.task_done()

async def enqueue(m, eng, msg=None):
    text = (m.text or '').strip()
    job = Job(m, eng, S['mode'], S['sendas'], make_label(m, text))
    jobs[job.id] = job
    free_slot = running_count() < S['parallel']
    info = (f'📋 در صف: {queued_count()}\n' if not free_slot else '🚀 در حال شروع\n') + \
           f'📄 {job.label}\n⚙️ {ENGINES[eng]}'
    if msg:
        job.msg = msg; await jedit(job, info)
    else:
        job.msg = await m.reply_text(info, reply_markup=cancel_markup(job))
    QUEUE.put_nowait(job)

# ---------------------------------------------------------------- مانیتور منابع
async def monitor():
    global cpu_pct
    last_warn = 0.0
    prev = (cpu_ns(), time.monotonic())
    while True:
        await asyncio.sleep(10)
        try:
            cur = (cpu_ns(), time.monotonic())
            if prev[0] is not None and cur[0] is not None and cur[1] > prev[1]:
                cpu_pct = max(0.0, (cur[0] - prev[0]) / ((cur[1] - prev[1]) * 1e9 * CPU_LIMIT) * 100)
            prev = cur
            if not ready or client is None: continue
            if running_count() == 0: continue
            problems = []
            mi = mem_info()
            if mi:
                pct = mi[0] / mi[1] * 100
                if pct >= S['ramwarn']:
                    level = '🔴 بحرانی' if pct >= 95 else '🟠 بالا'
                    problems.append(f'🧠 مصرف رم {level}: {mi[0]/2**20:.0f}/{mi[1]/2**20:.0f} MiB ({pct:.0f}%)')
            free = shutil.disk_usage(ROOT).free
            if free < DISK_WARN:
                problems.append(f'💾 فضای آزاد دیسک کم است: {free/2**20:.0f} MiB')
            if problems and time.monotonic() - last_warn >= WARN_EVERY:
                last_warn = time.monotonic()
                text = ('⚠️ هشدار منابع سرور\n' + '\n'.join(problems) +
                        f'\n\n▶️ در حال اجرا: {running_count()} | ⚡ سقف همزمان: {S["parallel"]}\n'
                        'برای آزاد شدن منابع یکی از کارها را لغو کنید یا عدد «عملیات همزمان» را کم کنید (/settings).')
                await client.send_message(ADMIN, text, reply_markup=cancel_menu())
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error('Monitor error (%s)', type(e).__name__)

# ---------------------------------------------------------------- هندلر پیام‌ها
async def handle(c, m):
    text = (m.text or '').strip()
    arg = text.split(maxsplit=1)
    cmd = arg[0].split('@')[0].lower() if arg else ''

    if cmd in ('/start', '/help') or text == '❓ راهنما':
        return await m.reply_text(HELP, reply_markup=KB)

    if text == '📥 دانلود و آپلود':
        return await m.reply_text('📥 لینک HTTP، مگنت، فایل یا تورنت را بفرستید.')

    if cmd == '/status' or text == '📊 وضعیت':
        lines = [f'▶️ {j.label}\n    {j.brief}' for j in jobs.values() if j.state == 'running']
        body = '\n'.join(lines) if lines else 'آماده'
        return await m.reply_text(
            f"{body}\n\n▶️ در حال اجرا: {running_count()}/{S['parallel']}\n📋 در صف: {queued_count()}\n"
            f"⚙️ {ENGINES[S['engine']]} | 🎯 {MODES[S['mode']]} | 📤 {SENDAS[S['sendas']]}\n\n" + res_line(),
            reply_markup=cancel_menu())

    if cmd == '/cancel' or text == '❌ لغو':
        if len(arg) > 1 and arg[1].strip().lower() == 'all':
            n = await cancel_all()
            return await m.reply_text(f'🛑 {n} مورد لغو شد')
        menu = cancel_menu()
        if not menu: return await m.reply_text('کار فعالی برای لغو وجود ندارد')
        return await m.reply_text('کدام مورد لغو شود؟', reply_markup=menu)

    if cmd == '/storage' or text == '💾 فضا':
        return await m.reply_text(usage())

    if cmd in ('/settings', '/engine', '/mode', '/sendas', '/ask', '/parallel', '/ramwarn') \
            or text in ('⚙️ تنظیمات', '⚙️ موتور', '🎯 خروجی'):
        if len(arg) > 1:
            v = arg[1].strip().lower()
            if cmd == '/engine' and v in ENGINES: S['engine'] = v
            elif cmd == '/mode' and v in MODES: S['mode'] = v
            elif cmd == '/sendas' and v in SENDAS: S['sendas'] = v
            elif cmd == '/ask' and v in ('on', 'off'): S['ask'] = (v == 'on')
            elif cmd == '/parallel' and v.isdigit() and 1 <= int(v) <= MAX_PARALLEL: S['parallel'] = int(v)
            elif cmd == '/ramwarn' and v.isdigit() and 50 <= int(v) <= 95: S['ramwarn'] = int(v)
            save_settings()
            await wake()
        return await m.reply_text(settings_text(), reply_markup=settings_markup())

    if cmd == '/files' or text == '📂 فایل‌ها':
        if not links: return await m.reply_text('📂 فایلی موجود نیست')
        base = os.getenv('PUBLIC_URL', '').rstrip('/')
        shown = 0
        for token, rel in list(links.items()):
            p = FILES / rel
            if p.exists():
                shown += 1
                await m.reply_text(
                    f'📄 {p.name}\n{p.stat().st_size/2**20:.1f} MiB\n' +
                    (base + '/f/' + token if base else 'PUBLIC_URL تنظیم نشده'),
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton('🗑 حذف', callback_data='del:' + token)]]))
        if not shown: await m.reply_text('📂 فایلی موجود نیست')
        return

    if cmd == '/delete' or text == '🗑 حذف فایل':
        if len(arg) > 1 and remove_token(arg[1].strip()):
            return await m.reply_text('🗑 حذف شد')
        return await m.reply_text('از /files و دکمه حذف استفاده کنید یا /delete شناسه')

    # ---- کار جدید
    valid = bool(get_media(m)) or text.startswith(('http://', 'https://', 'magnet:'))
    if not valid:
        return await m.reply_text('لینک، مگنت یا فایل بفرستید؛ /help')
    if queued_count() >= MAX_QUEUE:
        return await m.reply_text('صف پر است؛ بعداً تلاش کنید')

    if is_torrent(m, text) and S['ask']:
        pid = secrets.token_hex(4)
        if len(pending) >= 20: pending.pop(next(iter(pending)))
        pending[pid] = m
        return await m.reply_text(
            '🧲 تورنت/مگنت دریافت شد.\nبا کدام موتور دانلود شود؟',
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton('aria2', callback_data=f'eng:{pid}:aria2'),
                 InlineKeyboardButton('qBittorrent', callback_data=f'eng:{pid}:qbittorrent')],
                [InlineKeyboardButton('❌ لغو', callback_data=f'engx:{pid}')]]))

    await enqueue(m, S['engine'])

# ---------------------------------------------------------------- هندلر دکمه‌های شیشه‌ای
async def callback(c, q):
    if not q.from_user or q.from_user.id != ADMIN:
        return await q.answer('غیرمجاز', show_alert=True)
    d = q.data or ''

    if d.startswith('del:'):
        remove_token(d[4:])
        await q.answer('حذف شد')
        try: await q.message.edit_text('🗑 فایل حذف شد')
        except Exception: pass
        return

    if d.startswith('cancel:'):
        target = d[7:]
        if target == 'all':
            n = await cancel_all()
            await q.answer(f'{n} مورد لغو شد')
            try: await q.message.edit_text(f'🛑 {n} مورد لغو شد')
            except Exception: pass
            return
        job = jobs.get(target)
        if job and await cancel_job(job):
            await q.answer('در حال لغو...')
            if job.msg is None or job.msg.id != q.message.id:
                try: await q.message.edit_text('🚫 لغو شد')
                except Exception: pass
        else:
            await q.answer('این کار دیگر فعال نیست', show_alert=True)
        return

    if d.startswith('engx:'):
        pending.pop(d[5:], None)
        await q.answer('لغو شد')
        try: await q.message.edit_text('🚫 لغو شد')
        except Exception: pass
        return

    if d.startswith('eng:'):
        try: _, pid, eng = d.split(':', 2)
        except ValueError: return await q.answer('نامعتبر')
        m = pending.pop(pid, None)
        if not m or eng not in ENGINES:
            return await q.answer('منقضی شده؛ دوباره ارسال کنید', show_alert=True)
        if queued_count() >= MAX_QUEUE:
            await q.answer('صف پر است', show_alert=True)
            try: await q.message.edit_text('صف پر است؛ بعداً تلاش کنید')
            except Exception: pass
            return
        await q.answer(f'انتخاب شد: {ENGINES[eng]}')
        await enqueue(m, eng, msg=q.message)
        return

    if d.startswith('set:'):
        try: _, key, val = d.split(':', 2)
        except ValueError: return await q.answer('نامعتبر')
        if key == 'noop': return await q.answer()
        if key == 'ask': S['ask'] = not S['ask']
        elif key == 'engine' and val in ENGINES: S['engine'] = val
        elif key == 'mode' and val in MODES: S['mode'] = val
        elif key == 'sendas' and val in SENDAS: S['sendas'] = val
        elif key == 'parallel' and val.isdigit() and 1 <= int(val) <= MAX_PARALLEL: S['parallel'] = int(val)
        elif key == 'ramwarn' and val.isdigit() and 50 <= int(val) <= 95: S['ramwarn'] = int(val)
        else: return await q.answer('نامعتبر')
        save_settings()
        await wake()
        if key == 'parallel' and S['parallel'] > SAFE_PARALLEL:
            await q.answer(f'⚠️ بیشتر از {SAFE_PARALLEL} همزمان برای 1GB رم توصیه نمی‌شود', show_alert=True)
        else:
            await q.answer('ذخیره شد')
        try: await q.message.edit_text(settings_text(), reply_markup=settings_markup())
        except Exception: pass
        return

# ---------------------------------------------------------------- وب‌سرور
async def home(request):
    return web.json_response({'service': 'private-transfer-bot', 'telegram_ready': ready,
                              'configuration_required': not ready})

async def serve(request):
    rel = links.get(request.match_info['token'])
    if not rel: raise web.HTTPNotFound()
    p = (FILES / rel).resolve()
    if not p.is_relative_to(FILES.resolve()) or not p.is_file(): raise web.HTTPNotFound()
    response = web.FileResponse(p)
    response.headers['Content-Disposition'] = "attachment; filename*=UTF-8''" + quote(p.name)
    response.headers['X-Content-Type-Options'] = 'nosniff'
    response.headers['Cache-Control'] = 'private, no-store'
    return response

# ---------------------------------------------------------------- اتصال تلگرام
async def connect():
    global client, ready
    while True:
        if not all(os.getenv(k) for k in ('BOT_TOKEN', 'API_ID', 'API_HASH')):
            await asyncio.sleep(30); continue
        try:
            client = Client('private-bot', workdir=str(ROOT), api_id=int(os.environ['API_ID']),
                            api_hash=os.environ['API_HASH'], bot_token=os.environ['BOT_TOKEN'],
                            workers=4, max_concurrent_transmissions=3)
            client.add_handler(MessageHandler(handle, filters.private & filters.user(ADMIN)))
            client.add_handler(CallbackQueryHandler(callback, filters.regex(r'^(del|cancel|eng|engx|set):')))
            await client.start(); ready = True
            await client.set_bot_commands([BotCommand(x, y) for x, y in [
                ('start', 'شروع'), ('help', 'راهنما'), ('status', 'وضعیت'), ('cancel', 'لغو کار'),
                ('settings', 'تنظیمات'), ('storage', 'فضای دیسک'), ('files', 'فایل‌ها'),
                ('delete', 'حذف فایل'), ('engine', 'موتور دانلود'), ('mode', 'نوع خروجی'),
                ('sendas', 'نوع ارسال به تلگرام'), ('ask', 'پرسیدن موتور تورنت'),
                ('parallel', 'تعداد عملیات همزمان'), ('ramwarn', 'آستانهٔ هشدار رم')]])
            await client.send_message(ADMIN, '✅ ربات آماده است؛ /start')
            return
        except Exception as e:
            ready = False
            logging.error('Telegram connection failed (%s); check secure settings', type(e).__name__)
            if client:
                try: await client.stop()
                except Exception: pass
            await asyncio.sleep(60)

async def main():
    global QUEUE, slot_cv, media_sem
    QUEUE = asyncio.Queue()
    slot_cv = asyncio.Condition()
    media_sem = asyncio.Semaphore(1)
    # حذف فایل‌های ناقص کارهای قطع‌شده؛ فایل‌های ایندکس‌شده حفظ می‌شوند.
    purge_orphans()
    app = web.Application()
    app.router.add_get('/', home); app.router.add_get('/health', home); app.router.add_get('/f/{token}', serve)
    runner_ = web.AppRunner(app, access_log=None); await runner_.setup()
    await web.TCPSite(runner_, '0.0.0.0', 8080).start()
    await asyncio.gather(connect(), dispatcher(), monitor())

asyncio.run(main())
