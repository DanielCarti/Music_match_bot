# main.py — Музыкальный бот для сравнения плейлистов
import os, re, csv, io, time, json, html, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import parse_qs, urljoin, urlsplit
import requests, telebot, vkpymusic
from telebot import types
from dotenv import load_dotenv
from vkpymusic.vk_api import VkApiException, VkApiRequestBuilder, make_request

load_dotenv()
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
if not TOKEN: raise SystemExit("ERROR: set TELEGRAM_BOT_TOKEN")

bot = telebot.TeleBot(TOKEN, parse_mode="HTML")
UA = "KateMobileAndroid/112 (Android 14; SDK 34; arm64-v8a; samsung SM-G998B; ru)"
HEADERS = {"User-Agent": UA, "Accept-Language": "ru-RU,ru;q=0.9"}

YANDEX_API = "https://api.music.yandex.ru"
YANDEX_PAGE_SIZE = 500
RE_YANDEX_LINK = re.compile(
    r"""(?<![\w./:@+-])(?:(?:https?:)?//)?music\.yandex\.(?:ru|com|by|kz)(/[^\s?#<>"'«»]+)""",
    re.I,
)
RE_YANDEX_OWNER_PATH = re.compile(
    r"/(?:users/([a-z0-9_][a-z0-9_.-]*)/playlists|iframe/playlist/([a-z0-9_][a-z0-9_.-]*))/([^/]+)",
    re.I,
)
RE_YANDEX_UUID = re.compile(r"(?:[a-z]{2}\.)?[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
RE_SPOTIFY = re.compile(r'open\.spotify\.com/(playlist|album|track)/[a-zA-Z0-9]+')
VK_PLAYLIST_ID = r"(-?[0-9]+)_([0-9]+)(?:_([a-zA-Z0-9_-]+))?"
RE_VK_LINK = re.compile(
    r"""(?<![\w./:@+-])(?:(?:https?:)?//)?((?:(?:m|www|music)\.)?vk\.(?:com|ru)/[^\s<>"'«»]+)""",
    re.I,
)
RE_VK_PLAYLIST = re.compile(rf"/music/(?:playlist|album)/{VK_PLAYLIST_ID}")
RE_VK_AUDIO = re.compile(rf"audio_playlist{VK_PLAYLIST_ID}")
RE_VK_AUDIOS_PAGE = re.compile(r"/audios(-?[0-9]+)")
RE_VK_PROFILE = re.compile(r"/([a-zA-Z0-9._]+)")
RE_VK_SHORT = re.compile(
    r"(?<![\w./:@+-])(?:(?:https?:)?//)?(music\.vk\.com/link/[a-zA-Z0-9]+|share\.boom\.ru/playlist/[0-9]+)"
    r"(?=$|[/?#\s.,!)])",
    re.I,
)
VK_RESERVED_PAGES = {"audio", "audios", "away.php", "feed", "groups", "im", "link", "music", "settings", "video"}
RE_IFRAME_SRC = re.compile(r'src="([^"]+)"')
START_BUTTON = "▶️ Начать сравнение"
CANCEL_BUTTON = "✖️ Отменить"

state = {}

def ru_tracks(n: int) -> str:
    m10, m100 = n % 10, n % 100
    if m10 == 1 and m100 != 11: return "трек"
    if 2 <= m10 <= 4 and not (12 <= m100 <= 14): return "трека"
    return "треков"

def reset_state(uid):
    state[uid] = {"stage": "await_a", "a_url": None, "b_url": None, "a_service": None, "b_service": None, "a_tracks": None, "b_tracks": None, "matches": None}

def yandex_playlist_path(text):
    for link in RE_YANDEX_LINK.finditer(text):
        path = link.group(1).rstrip("/.,!)]}")
        owner_path = RE_YANDEX_OWNER_PATH.fullmatch(path)
        if owner_path:
            login, iframe_owner, playlist_id = owner_path.groups()
            if re.fullmatch(r"[0-9]+", playlist_id):
                return f"/users/{login or iframe_owner}/playlists/{playlist_id}"
        elif path.startswith("/playlists/"):
            playlist_id = path.removeprefix("/playlists/")
        else:
            continue

        if RE_YANDEX_UUID.fullmatch(playlist_id):
            return f"/playlists/{playlist_id.lower()}"
    return None

def vk_playlist_url(match, access_key=""):
    owner, playlist_id, key = match.groups()
    key = key or access_key
    suffix = f"_{key}" if re.fullmatch(r"[a-zA-Z0-9_-]+", key) else ""
    return f"https://vk.com/music/playlist/{owner}_{playlist_id}{suffix}"

def vk_url(text, playlists_only=False):
    for match in RE_VK_LINK.finditer(text):
        url = urlsplit("https://" + match.group(1).rstrip(".,!)]}"))
        path = url.path.rstrip("/")
        params = parse_qs(url.query)
        playlist = RE_VK_PLAYLIST.fullmatch(path) or RE_VK_AUDIO.fullmatch(path.lstrip("/"))
        if not playlist:
            for param in ("z", "act"):
                name = params.get(param, [""])[0].strip("/").split("/", 1)[0]
                playlist = RE_VK_AUDIO.fullmatch(name)
                if playlist:
                    break
        if playlist:
            return vk_playlist_url(playlist, params.get("access_key", [""])[0])
        if playlists_only:
            continue

        profile = RE_VK_PROFILE.fullmatch(path)
        if profile:
            name = profile.group(1)
            if name.lower() not in VK_RESERVED_PAGES and not name.startswith("audio_playlist"):
                return f"https://vk.com{path}"
    return None

def resolve_vk_share(url):
    try:
        response = requests.get(url, headers=HEADERS, timeout=10, allow_redirects=False)
        response.raise_for_status()
    except requests.RequestException as exc:
        raise ValueError("Не удалось открыть короткую ссылку VK. Пришлите прямую ссылку на плейлист.") from exc

    target = urljoin(url, response.headers.get("Location", ""))
    playlist = vk_url(target, playlists_only=True)
    if playlist:
        return playlist

    redirect = urlsplit(target)
    if redirect.hostname in {"vk.com", "vk.ru"} and redirect.path == "/away.php":
        tracker = urlsplit(parse_qs(redirect.query).get("to", [""])[0])
        if tracker.hostname == "trk.mail.ru":
            playlist_id = parse_qs(tracker.query).get("vk_playlist_id", [""])[0]
            match = RE_VK_AUDIO.fullmatch("audio_playlist" + playlist_id)
            if match:
                return vk_playlist_url(match)

    playlist = vk_url(html.unescape(response.text), playlists_only=True)
    if playlist:
        return playlist
    raise ValueError("Не удалось развернуть короткую ссылку VK. Пришлите прямую ссылку на плейлист.")

def canon_url(s):
    yandex_path = yandex_playlist_path(s)
    if yandex_path:
        return "yandex", f"https://music.yandex.ru{yandex_path}"
    if '<iframe' in s:
        m = RE_IFRAME_SRC.search(s)
        if m: s = m.group(1)
    s = s.strip()
    spotify = s.split("?", 1)[0]
    if RE_SPOTIFY.search(spotify):
        return "spotify", spotify
    vk = vk_url(s)
    if vk:
        return "vk", vk
    short_link = RE_VK_SHORT.search(s)
    if short_link:
        return "vk", resolve_vk_share("https://" + short_link.group(1))
    audio_playlist = RE_VK_AUDIO.fullmatch(s)
    if audio_playlist:
        return "vk", vk_playlist_url(audio_playlist)
    raise ValueError("Нужна ссылка на Яндекс, Spotify или VK")

def normalize(artist, title):
    a_list = re.split(r'[,&/]| and |\bfeat\.?\b|\bft\.?\b', artist.lower())
    clean_a = sorted([re.sub(r'[^a-zа-я0-9]+', '', a, flags=re.U) for a in a_list if re.sub(r'[^a-zа-я0-9]+', '', a, flags=re.U)])
    t = re.sub(r'[^a-zа-я0-9]+', '', re.sub(r'[\(\[\{].*?[\)\]\}]|\bfeat\.?\b|\bft\.?\b', '', title.lower()), flags=re.U)
    return "|".join(clean_a) + "||" + t

class PlaylistReadError(RuntimeError):
    pass

def fetch_yandex_tracks(url):
    path = yandex_playlist_path(url)
    if path is None:
        raise PlaylistReadError("Пришлите ссылку на плейлист Яндекс Музыки.")
    if path.startswith("/playlists/"):
        path = "/playlist/" + path.removeprefix("/playlists/")

    params = {"richTracks": "true", "resumeStream": "false", "page": 0, "pageSize": YANDEX_PAGE_SIZE}
    tracks, seen_ids = [], set()
    has_items = False
    page = 0
    while True:
        try:
            response = requests.get(f"{YANDEX_API}{path}", params=params, timeout=(5, 20))
        except requests.Timeout as exc:
            raise PlaylistReadError("Яндекс Музыка не успела ответить серверу бота. Попробуйте ещё раз.") from exc
        except requests.ConnectionError as exc:
            raise PlaylistReadError("Сервер бота не смог подключиться к API Яндекс Музыки.") from exc
        except requests.RequestException as exc:
            raise PlaylistReadError("Соединение с API Яндекс Музыки прервалось. Попробуйте ещё раз.") from exc

        if response.status_code in (401, 403, 404):
            raise PlaylistReadError(
                "Плейлист Яндекс Музыки недоступен. Проверьте ссылку и откройте доступ к плейлисту."
            )
        if not 200 <= response.status_code < 300:
            raise PlaylistReadError(f"API Яндекс Музыки вернуло HTTP {response.status_code}.")
        try:
            data = response.json()
        except ValueError as exc:
            raise PlaylistReadError("API Яндекс Музыки вернуло ответ без списка треков. Попробуйте ещё раз.") from exc

        playlist = data.get("result") if isinstance(data, dict) else None
        if not isinstance(playlist, dict):
            raise PlaylistReadError("Яндекс Музыка вернула неожиданный ответ. Попробуйте ещё раз.")
        track_count = playlist.get("trackCount")
        items = playlist.get("tracks", [] if track_count == 0 else None)
        if not isinstance(items, list) or (isinstance(track_count, int) and len(items) < track_count):
            raise PlaylistReadError("Яндекс Музыка вернула неполный список треков. Попробуйте ещё раз.")

        has_items |= bool(items)
        for item in items:
            track = item.get("track", item) if isinstance(item, dict) else None
            if not isinstance(track, dict):
                continue
            title = track.get("title")
            artists = track.get("artists") or []
            artist = ", ".join(a["name"] for a in artists if isinstance(a, dict) and a.get("name"))
            track_id = str(track.get("id") or item.get("id") or "")
            if title and artist and track_id not in seen_ids:
                if track_id:
                    seen_ids.add(track_id)
                tracks.append((artist, title, normalize(artist, title)))

        pager = playlist.get("pager") or {}
        if not pager or pager.get("total") == 0:
            break
        page_size, total = pager.get("perPage"), pager.get("total")
        if pager.get("page") != page or not isinstance(page_size, int) or page_size <= 0 or not isinstance(total, int):
            raise PlaylistReadError("Не удалось получить весь плейлист Яндекс Музыки. Попробуйте ещё раз.")
        if (page + 1) * page_size >= total:
            break
        page += 1
        params.update(page=page, pageSize=page_size)

    if has_items and not tracks:
        raise PlaylistReadError("В плейлисте Яндекс Музыки нет треков с названием и исполнителем.")
    return tracks

def vk_error(code):
    if code in (5, 27, 28):
        reason = "VK отклонил авторизацию. Проверьте пользовательский VK_ACCESS_TOKEN на сервере."
    elif code in (7, 15, 200, 201, 203):
        reason = "VK ограничил доступ к аудио. Проверьте права токена и доступность плейлиста по ссылке."
    elif code in (6, 9, 29):
        reason = "VK ограничил частоту запросов. Попробуйте позже."
    else:
        reason = "VK не смог прочитать аудио."
    return PlaylistReadError(f"{reason} Код VK: {code}.")

def vk_resolve_id(name, token):
    response = requests.post(
        "https://api.vk.com/method/utils.resolveScreenName",
        data={"screen_name": name, "access_token": token, "v": "5.131"},
        timeout=10,
    )
    response.raise_for_status()
    data = response.json()
    error = data.get("error")
    if isinstance(error, dict):
        code = error.get("error_code")
        raise vk_error(code if isinstance(code, int) else 0)
    result = data.get("response")
    if isinstance(result, dict) and isinstance(result.get("object_id"), int):
        uid = result["object_id"]
        if result.get("type") in {"group", "page", "event"}:
            return -uid
        return uid
    raise PlaylistReadError("VK не нашёл профиль. Пришлите ссылку на плейлист или страницу аудиозаписей.")

def fetch_vk_tracks(url):
    canonical = vk_url(url)
    if not canonical:
        raise PlaylistReadError("Пришлите ссылку на плейлист, профиль или страницу аудиозаписей VK.")
    token = os.getenv("VK_ACCESS_TOKEN", "").strip()
    if not token:
        raise PlaylistReadError("Для VK Музыки на сервере не задан VK_ACCESS_TOKEN.")

    vk = vkpymusic.Service(user_agent=UA, token=token)
    path = urlsplit(canonical).path
    playlist = RE_VK_PLAYLIST.fullmatch(path)
    try:
        if playlist:
            owner, playlist_id_text, key = playlist.groups()
            uid, playlist_id, access_key = int(owner), int(playlist_id_text), key or ""
        else:
            audios = RE_VK_AUDIOS_PAGE.fullmatch(path)
            name = audios.group(1) if audios else path.lstrip("/")
            if re.fullmatch(r"id[0-9]+", name):
                name = name.removeprefix("id")
            uid = int(name) if re.fullmatch(r"-?[0-9]+", name) else vk_resolve_id(name, token)
            playlist_id, access_key = None, None

        songs = []
        page_size = 100
        offset = 0
        total = None
        while total is None or offset < total:
            request = VkApiRequestBuilder.build_req_get(
                uid, count=page_size, offset=offset, playlist_id=playlist_id, access_key=access_key,
            )
            vk.fill_user_agent_and_token(request)
            try:
                page = make_request(request).data
            except VkApiException as exc:
                if exc.error_code != 6:
                    raise
                time.sleep(1)
                page = make_request(request).data

            if not isinstance(page, dict):
                raise PlaylistReadError("VK вернул неожиданный ответ при загрузке треков.")
            page_total = page.get("count")
            items = page.get("items", [] if page_total == 0 else None)
            if not isinstance(page_total, int) or page_total < 0 or not isinstance(items, list):
                raise PlaylistReadError("VK не вернул список треков и общее количество записей.")

            total = page_total if total is None else min(total, page_total)
            songs.extend(items)
            # Короткая страница может быть в середине списка. Перекрытия убираются при сравнении.
            offset += len(items) or page_size
    except VkApiException as exc:
        raise vk_error(exc.error_code if isinstance(exc.error_code, int) else 0) from None
    except (OSError, ValueError):
        raise PlaylistReadError("VK Музыка не ответила. Попробуйте ещё раз.") from None

    tracks = process_vk_tracks(songs)
    if not tracks:
        raise PlaylistReadError("VK не вернул треки. Проверьте ссылку и доступ к аудиозаписям.")
    print(f"Всего по данным VK — {total}. Уникальных треков в сравнении — {len(tracks)}.", flush=True)
    return tracks

def process_vk_tracks(tracks):
    out, seen = [], set()
    for t in tracks:
        if isinstance(t, dict):
            title, artist = t.get("title"), t.get("artist")
        else:
            title, artist = getattr(t, "title", None), getattr(t, "artist", None)
        title = str(title or "").strip()
        artist = str(artist or "").strip()
        if title and artist:
            n = normalize(artist, title); 
            if n not in seen: seen.add(n); out.append((artist, title, n))
    return out

def main_menu_markup():
    markup = types.InlineKeyboardMarkup(row_width=3)
    markup.add(types.InlineKeyboardButton("🟢 Spotify", callback_data="info_spotify"),
               types.InlineKeyboardButton("🟡 Яндекс", callback_data="info_yandex"),
               types.InlineKeyboardButton("🔵 VK", callback_data="info_vk"))
    return markup

def back_menu_markup():
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔙 Назад к выбору", callback_data="back_to_help"))
    return markup

def controls_markup():
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, is_persistent=True)
    markup.row(types.KeyboardButton(START_BUTTON), types.KeyboardButton(CANCEL_BUTTON))
    return markup

def show_main_menu(chat_id, message_id=None):
    help_text = "Как получить ссылку или файл"
    if message_id is not None:
        bot.edit_message_text(help_text, chat_id, message_id, reply_markup=main_menu_markup())
        return
    bot.send_message(
        chat_id,
        "👋 Я сравниваю плейлисты Яндекс Музыки, VK и Spotify. Пришлите первую ссылку или файл.",
        reply_markup=controls_markup(),
    )
    bot.send_message(chat_id, help_text, reply_markup=main_menu_markup())

@bot.message_handler(commands=['start', 'help'])
@bot.message_handler(func=lambda m: m.text == START_BUTTON)
def cmd_start(m):
    reset_state(m.from_user.id)
    show_main_menu(m.chat.id)

@bot.message_handler(commands=['cancel'])
@bot.message_handler(func=lambda m: m.text == CANCEL_BUTTON)
def cmd_cancel(m):
    reset_state(m.from_user.id)
    bot.send_message(m.chat.id, "Сравнение отменено. Пришлите первую ссылку или файл.", reply_markup=controls_markup())

@bot.callback_query_handler(func=lambda call: call.data.startswith("info_") or call.data == "back_to_help")
def info_handler(call):
    if call.data == "back_to_help": show_main_menu(call.message.chat.id, call.message.message_id); return
    if call.data == "info_spotify":
        text = (
            "🟢 <b>Как сравнить плейлист Spotify:</b>\n\n"
            "Spotify блокирует автоматическое чтение плейлистов ботами, поэтому используйте экспорт в файл:\n"
            "1. Зайдите на сайт <a href=\"https://www.tunemymusic.com/\">TuneMyMusic</a> или <a href=\"https://exportify.net/\">Exportify</a>.\n"
            "2. Выберите свой плейлист и экспортируйте его в формат <b>TXT</b> или <b>CSV</b>.\n"
            "3. Просто <b>отправьте этот файл мне</b> в чат!"
        )
    elif call.data == "info_yandex":
        text = (
            "🟡 <b>Как сравнить плейлист Яндекс Музыки:</b>\n\n"
            "Откройте плейлист, например «Мне нравится». В меню с тремя точками "
            "нажмите <b>«Поделиться» → «Скопировать ссылку»</b> и пришлите её в чат.\n\n"
            "Если плейлист закрыт, отключите параметр «Приватный плейлист» "
            "в его меню на сайте или в приложении для компьютера."
        )
    elif call.data == "info_vk":
        text = (
            "🔵 <b>Как сравнить плейлист VK Музыки:</b>\n\n"
            "Откройте плейлист, выберите <b>«Поделиться» → «Скопировать ссылку»</b> "
            "и пришлите её целиком.\n\n"
            "Чтобы сравнить все аудиозаписи профиля, пришлите ссылку на профиль или его аудиозаписи. "
            "Проверьте, что список аудиозаписей открыт."
        )
    try: bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=back_menu_markup(), disable_web_page_preview=True)
    except: pass

@bot.message_handler(content_types=['document'])
def handle_file(m):
    uid = m.from_user.id
    if uid not in state: reset_state(uid)
    
    if state[uid]["stage"] == "comparing":
        bot.reply_to(m, "⌛ Сравнение уже идёт.")
        return
    if state[uid].get("stage") == "await_format":
        bot.reply_to(m, "⚠️ <b>Сначала выберите формат для списка совпадений выше</b> или нажмите кнопку «🔄 Новый Мэтч».")
        return

    if not m.document.file_name.lower().endswith(('.txt', '.csv')): return
    try:
        file_info = bot.get_file(m.document.file_id)
        downloaded = bot.download_file(file_info.file_path).decode('utf-8', 'ignore')
        tracks = [l.strip() for l in downloaded.splitlines() if l.strip()]
        parsed, seen = [], set()
        for t in tracks:
            t = re.sub(r'^\d+\.?\s*', '', t); a, title = (t.split(" - ", 1)[0], t.split(" - ", 1)[1]) if " - " in t else ("", t)
            n = normalize(a, title); 
            if n not in seen: seen.add(n); parsed.append((a, title, n))
        if state[uid]["stage"] == "await_a":
            state[uid].update({"a_service": "file", "a_tracks": parsed, "stage": "await_b"})
            bot.reply_to(m, f"✅ <b>Файл с треками принят!</b> ({len(parsed)} {ru_tracks(len(parsed))})\n\nТеперь пришлите вторую ссылку или еще один файл.")
        else:
            state[uid].update({"b_service": "file", "b_tracks": parsed, "stage": "comparing"})
            start_comparison(m, uid)
    except Exception as e: bot.reply_to(m, f"❌ Ошибка файла: {e}")

@bot.message_handler(content_types=['text'])
def handle_text(m):
    uid, text = m.from_user.id, m.text.strip()
    if uid not in state: reset_state(uid)
    
    if state[uid]["stage"] == "comparing":
        bot.reply_to(m, "⌛ Сравнение уже идёт.")
        return
    if state[uid].get("stage") == "await_format":
        bot.reply_to(m, "⚠️ <b>Сначала выберите формат для списка совпадений выше</b> или нажмите кнопку «🔄 Новый Мэтч».")
        return

    try:
        service, url = canon_url(text)
        if service == "spotify": bot.reply_to(m, "⚠️ Для Spotify нужны файлы. См. инструкцию в меню."); return
        
        service_names = {"yandex": "Яндекс.Музыки", "vk": "VK Музыки"}
        s_name = service_names.get(service, service.capitalize())

        if state[uid]["stage"] == "await_a":
            state[uid].update({"a_service": service, "a_url": url, "stage": "await_b"})
            bot.reply_to(m, f"✅ <b>Плейлист из {s_name} принят!</b>\n\nТеперь пришлите вторую ссылку или файл.")
        else:
            state[uid].update({"b_service": service, "b_url": url, "stage": "comparing"})
            start_comparison(m, uid)
    except Exception as e: bot.reply_to(m, f"❌ {e}")

def comparison_tracks(comparison, side):
    tracks = comparison[f"{side}_tracks"]
    if tracks is not None:
        return tracks
    url = comparison[f"{side}_url"]
    if comparison[f"{side}_service"] == "yandex":
        return fetch_yandex_tracks(url)
    return fetch_vk_tracks(url)

def start_comparison(m, uid):
    comparison = state[uid]

    def work():
        side = "a"
        try:
            status = bot.send_message(m.chat.id, "⌛ Считаю…").message_id
            A_raw = comparison_tracks(comparison, side)
            if state.get(uid) is not comparison:
                return
            A, seen_a = [], set()
            for item in A_raw:
                if item[2] not in seen_a: seen_a.add(item[2]); A.append(item)
            same_yandex_playlist = (
                comparison["a_service"] == comparison["b_service"] == "yandex"
                and comparison["a_url"] == comparison["b_url"]
            )
            if same_yandex_playlist:
                B_raw = A_raw
            else:
                bot.edit_message_text(f"считаю… A: <b>{len(A)}</b> {ru_tracks(len(A))};\nтяну B…", m.chat.id, status)
                side = "b"
                B_raw = comparison_tracks(comparison, side)
            if state.get(uid) is not comparison:
                return
            B, seen_b = [], set()
            for item in B_raw:
                if item[2] not in seen_b: seen_b.add(item[2]); B.append(item)
            B_set = {x[2] for x in B}
            matches = [(a, t) for a, t, n in A if n in B_set]
            comparison["matches"] = matches; la, lb, n = len(A), len(B), len(matches)
            
            p_a = (n / la * 100) if la > 0 else 0
            p_b = (n / lb * 100) if lb > 0 else 0
            
            # Переводим в стадию ожидания формата
            comparison["stage"] = "await_format"
            
            markup = types.InlineKeyboardMarkup(row_width=2)
            markup.add(types.InlineKeyboardButton("📄 TXT", callback_data="get_txt"), types.InlineKeyboardButton("📊 CSV", callback_data="get_csv"),
                       types.InlineKeyboardButton("📦 Оба", callback_data="get_both"), types.InlineKeyboardButton("🔄 Новый Мэтч", callback_data="start_new"))
            
            bot.edit_message_text(
                f"📊 <b>Результат сравнения:</b>\n\n"
                f"▪️ Плейлист A: <b>{la}</b> {ru_tracks(la)}\n"
                f"▪️ Плейлист B: <b>{lb}</b> {ru_tracks(lb)}\n"
                f"✅ Общих треков: <b>{n}</b>\n\n"
                f"📈 <b>Сходство:</b>\n"
                f"Плейлист A похож на B на <b>{p_a:.1f}%</b>\n"
                f"Плейлист B похож на A на <b>{p_b:.1f}%</b>\n\n"
                f"<i>Выберите формат для списка совпадений:</i>",
                m.chat.id, status, reply_markup=markup
            )
        except PlaylistReadError as exc:
            if state.get(uid) is not comparison:
                return
            if side == "a":
                reset_state(uid)
                retry = "Пришлите первую ссылку или файл."
            else:
                comparison.update(stage="await_b", a_tracks=A_raw, b_service=None, b_url=None, b_tracks=None)
                retry = "Пришлите вторую ссылку или файл."
            bot.edit_message_text(f"❌ {html.escape(str(exc))}\n\n{retry}", m.chat.id, status)
        except Exception:
            if state.get(uid) is comparison:
                reset_state(uid)
                bot.send_message(m.chat.id, "❌ Произошла системная ошибка. Пришлите первую ссылку или файл.")
    threading.Thread(target=work).start()

@bot.callback_query_handler(func=lambda call: True)
def cb_handler(call):
    uid = call.from_user.id
    if call.data == "start_new": reset_state(uid); bot.send_message(call.message.chat.id, "🔄 Готов! Пришли первую ссылку или файл."); return
    if call.data == "to_main": reset_state(uid); show_main_menu(call.message.chat.id); return
    if uid not in state or not state[uid].get("matches"): bot.answer_callback_query(call.id, "Устарело."); return
    m = state[uid]["matches"]
    
    if call.data == "get_txt":
        content = f"Совпало: {len(m)}\n\n" + "\n".join([f"{x[0]} - {x[1]}" for x in m])
        buf = io.BytesIO(content.encode("utf-8")); buf.name = "matches.txt"; bot.send_document(call.message.chat.id, buf)
    elif call.data == "get_csv":
        out = io.StringIO(); csv.writer(out).writerows([["Artist", "Title"]] + m)
        buf = io.BytesIO(out.getvalue().encode("utf-8")); buf.name = "matches.csv"; bot.send_document(call.message.chat.id, buf)
    elif call.data == "get_both":
        content = f"Совпало: {len(m)}\n\n" + "\n".join([f"{x[0]} - {x[1]}" for x in m])
        txt = io.BytesIO(content.encode("utf-8")); txt.name = "matches.txt"; bot.send_document(call.message.chat.id, txt)
        out = io.StringIO(); csv.writer(out).writerows([["Artist", "Title"]] + m)
        csv_f = io.BytesIO(out.getvalue().encode("utf-8")); csv_f.name = "matches.csv"
        bot.send_document(call.message.chat.id, csv_f)
    
    bot.answer_callback_query(call.id)
    markup = types.InlineKeyboardMarkup(); markup.add(types.InlineKeyboardButton("🏠 В начало", callback_data="to_main"), types.InlineKeyboardButton("🔄 Новый Мэтч", callback_data="start_new"))
    bot.send_message(call.message.chat.id, "Сравним еще что-нибудь?", reply_markup=markup)

if __name__ == "__main__":
    print("Bot started..."); bot.infinity_polling()
