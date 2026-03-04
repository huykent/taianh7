import streamlit as st
import os, sys, sqlite3, requests, re, shutil, warnings
import pandas as pd
from bs4 import BeautifulSoup, MarkupResemblesLocatorWarning
from concurrent.futures import ThreadPoolExecutor, as_completed
from PIL import Image, ImageDraw, ImageFont, ImageEnhance
from io import BytesIO
from datetime import datetime
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# --- HÀM TÌM ĐƯỜNG DẪN KHI ĐÓNG GÓI EXE ---
def get_resource_path(relative_path):
    """Lấy đường dẫn chuẩn cho cả lúc chạy code thường và khi đã build exe"""
    if hasattr(sys, '_MEIPASS'):
        return os.path.join(sys._MEIPASS, relative_path)
    return os.path.join(os.path.abspath("."), relative_path)

# --- CẤU HÌNH HỆ THỐNG ---
warnings.filterwarnings("ignore", category=MarkupResemblesLocatorWarning)
DOWNLOAD_DIR = "Downloads"
DB_NAME = "kiwibebe_data.db"

# Khởi tạo Session State
if 'run' not in st.session_state: st.session_state.run = False
if 'logs' not in st.session_state: st.session_state.logs = []
if 'failed_tasks' not in st.session_state: st.session_state.failed_tasks = []
if 'preview_data' not in st.session_state: st.session_state.preview_data = None

def init_db():
    conn = sqlite3.connect(DB_NAME)
    conn.cursor().execute('''CREATE TABLE IF NOT EXISTS history 
                 (id INTEGER PRIMARY KEY AUTOINCREMENT, folder_name TEXT, ma_hang TEXT, time TEXT, path TEXT)''')
    conn.commit(); conn.close()

translation_cache = {}

def translate_to_eng(text):
    if not text: return ""
    if text in translation_cache:
        return translation_cache[text]
    try:
        url = f"https://translate.googleapis.com/translate_a/single?client=gtx&sl=auto&tl=en&dt=t&q={text}"
        res = requests.get(url, timeout=5).json()
        translated = str(res[0][0][0]).title()
        translation_cache[text] = translated
        return translated
    except:
        return text

def clean_folder_name(parts):
    name = "-".join(filter(None, [str(p) for p in parts]))
    name = re.sub(r'[\u4e00-\u9fff]+', '', name) 
    name = re.sub(r'[\\/:*?"<>|]+', '', name)
    return re.sub(r'-+', '-', name).strip('-')

def add_smart_watermark(image_content, text, preloaded_logo, preloaded_font_bytes, l_percent, t_percent):
    img = Image.open(BytesIO(image_content)).convert("RGB")
    w, h = img.size
    draw = ImageDraw.Draw(img, "RGBA")
    
    if preloaded_logo:
        try:
            # Create a clean copy of the preloaded logo for this specific image
            logo = preloaded_logo.copy()
            lw = int(w * 0.18); lh = int(lw * logo.height / logo.width)
            logo = logo.resize((lw, lh), Image.Resampling.LANCZOS)
            alpha = ImageEnhance.Brightness(logo.split()[3]).enhance(l_percent / 100)
            logo.putalpha(alpha)
            img.paste(logo, (w - lw - 20, 20), logo)
        except Exception:
            pass  # logo lỗi → bỏ qua logo

    f_size = max(int((w / 1080) * 55), 35)
    try:
        if preloaded_font_bytes:
            # Need to seek to 0 because multiple threads might read it
            preloaded_font_bytes.seek(0)
            font = ImageFont.truetype(preloaded_font_bytes, f_size)
        else:
            font = ImageFont.load_default()
    except Exception:
        font = ImageFont.load_default()

    bbox = draw.textbbox((0, 0), text, font=font)
    tw, th = bbox[2]-bbox[0], bbox[3]-bbox[1]
    pos = ((w - tw) // 2, int(h * 0.88))
    draw.text((pos[0]+2, pos[1]+2), text, font=font, fill=(0, 0, 0, 140))
    draw.text(pos, text, font=font, fill=(255, 255, 255, int(t_percent / 100 * 255)))
    return img.convert("RGB")

def parse_proxy_list(raw_text):
    """Parse proxy list, each line: IP:PORT:USER:PASS → socks5 dict for requests."""
    proxies = []
    for line in raw_text.strip().splitlines():
        parts = line.strip().split(':')
        if len(parts) == 4:
            ip, port, user, pwd = parts
            url = f"socks5://{user}:{pwd}@{ip}:{port}"
            proxies.append({'http': url, 'https': url})
        elif len(parts) == 2:
            ip, port = parts
            url = f"socks5://{ip}:{port}"
            proxies.append({'http': url, 'https': url})
    return proxies

def _fetch_with_proxy(url, proxy_dict, timeout=25):
    """Fetch a URL, optionally through a proxy."""
    return requests.get(url, stream=True, timeout=timeout, proxies=proxy_dict or None)

def download_engine(tasks, workers, preloaded_logo, preloaded_font_bytes, l_op, t_op, status_ui, progress_ui, log_ui, proxy_list=None):
    import time
    import itertools
    total = len(tasks)
    done = 0
    errors = []

    # Round-robin proxy cycle (None = no proxy/direct IP)
    proxy_cycle = itertools.cycle(proxy_list) if proxy_list else itertools.repeat(None)

    def fetch_task(task):
        last_err = None
        # Thử tối đa 5 lần, mỗi lần rớt mạng đổi sang 1 proxy / direct IP mới
        for attempt in range(5):
            proxy = next(proxy_cycle)
            proxy_label = list(proxy.values())[0].split('@')[-1] if proxy else "trực tiếp"
            try:
                r = requests.get(task['url'], stream=True, timeout=25, proxies=proxy, verify=False)
                return r, proxy_label
            except Exception as e:
                last_err = e
        # Nếu retry 5 proxy vẫn hỏng nộp báo cáo Exception để try/except catch lấy
        raise Exception(f"Thử 5 proxy đều không tới đích! Lỗi cuối cùng: {last_err}")

    with ThreadPoolExecutor(max_workers=workers) as exe:
        futures = {exe.submit(fetch_task, t): t for t in tasks}
        for f in as_completed(futures):
            t = futures[f]
            done += 1
            try:
                resp, proxy_label = f.result()
                if resp.status_code != 200:
                    raise Exception(f"HTTP {resp.status_code}")
                total_size = int(resp.headers.get('content-length', 0))
                downloaded = 0
                start = time.time()
                chunks = []
                for chunk in resp.iter_content(chunk_size=8192):
                    if not chunk: break
                    chunks.append(chunk)
                    downloaded += len(chunk)
                    pct = downloaded / total_size if total_size else 0
                    elapsed = time.time() - start
                    speed_kb = (downloaded / elapsed) / 1024 if elapsed > 0 else 0
                    # Per-file progress shown in progress_ui (cột trái)
                    status_ui.markdown(
                        f"**🚀 Tổng: {done}/{total} ({done/total:.0%})**  \n"
                        f"🔽 `{t['img_n']}` [{proxy_label}] — **{pct:.1%}** — {speed_kb:.1f} KB/s"
                    )
                    progress_ui.progress(min(pct, 1.0))
                content = b"".join(chunks)
                try:
                    final_img = add_smart_watermark(content, t['text_watermark'], preloaded_logo, preloaded_font_bytes, l_op, t_op)
                    final_img.save(os.path.join(t['path'], t['img_n']), "JPEG", quality=90)
                    st.session_state.logs.append(f"✅ Đã tải: {t['img_n']} [{proxy_label}]")
                except Exception as wm_err:
                    try:
                        raw_img = Image.open(BytesIO(content)).convert("RGB")
                        raw_img.save(os.path.join(t['path'], t['img_n']), "JPEG", quality=90)
                        st.session_state.logs.append(f"⚠️ Đã tải (không watermark): {t['img_n']} – {wm_err}")
                    except Exception as img_err:
                        raise Exception(f"Ảnh hỏng: {img_err}")
                if t.get('is_first'):
                    tong_dir = os.path.join(DOWNLOAD_DIR, "_Tong_Hop")
                    os.makedirs(tong_dir, exist_ok=True)
                    shutil.copy(os.path.join(t['path'], t['img_n']), os.path.join(tong_dir, t['img_n']))
            except Exception as e:
                st.session_state.logs.append(f"❌ Lỗi: {t['img_n']} – {e}")
                errors.append(t)
            # Update overall status after each file
            status_ui.markdown(
                f"**🚀 Tổng: {done}/{total} ({done/total:.0%})**  \n"
                f"{'✅ Đã xong' if done == total else f'⏳ Đang tải file tiếp theo...'}"
            )
            progress_ui.progress(done / total)
            # Log window (cột phải)
            log_ui.markdown(
                f'<div class="log-window">{"<br>".join(st.session_state.logs[::-1][:50])}</div>',
                unsafe_allow_html=True)
    return errors


def recalculate_stt(start_code_val):
    if st.session_state.preview_data is None or st.session_state.preview_data.empty: return
    match = re.match(r"^(.*?)(\d+)$", start_code_val.strip())
    if match:
        prefix = match.group(1); idx = int(match.group(2)); pad = len(match.group(2))
    else:
        prefix = start_code_val.strip(); idx = 1; pad = 0
        
    new_stts = []
    for _ in range(len(st.session_state.preview_data)):
        current_stt = f"{prefix}{str(idx).zfill(pad)}" if pad > 0 else f"{prefix}{idx}"
        new_stts.append(current_stt)
        idx += 1
    st.session_state.preview_data['STT'] = new_stts

def process_download(df_to_dl, col_folder, col_wm, workers, logo_p, font_p, l_op, t_op, status_ui, progress_ui, log_ui, skip_existing=False, proxy_list=None, check_proxies=False, test_url=None):
    st.session_state.run = True
    st.session_state.logs = []
    st.session_state.failed_tasks = []
    skipped_files_count = 0
    all_tasks = []

    # PRE-LOAD ASSETS INTO MEMORY
    preloaded_logo = None
    if logo_p and os.path.exists(logo_p):
        try: preloaded_logo = Image.open(logo_p).convert("RGBA")
        except: pass
        
    preloaded_font_bytes = None
    if font_p and font_p != "Mặc định" and os.path.exists(font_p):
        try:
            with open(font_p, "rb") as f:
                preloaded_font_bytes = BytesIO(f.read())
        except: pass

    if proxy_list and check_proxies:
        status_ui.info("🛡️ Đang kiểm tra tình trạng kết nối của các Proxy... Vui lòng chờ!")
        alive_proxies = []
        target_check_url = test_url if test_url else "http://gstatic.com/generate_204"
        
        def check_p(p):
            if p is None: return None
            try:
                requests.get(target_check_url, proxies=p, timeout=10)
                return p
            except:
                return "DEAD"
        
        real_proxies = [p for p in proxy_list if p is not None]
        with ThreadPoolExecutor(max_workers=30) as exe:
            results = exe.map(check_p, real_proxies)
        
        for p in results:
            if p != "DEAD":
                alive_proxies.append(p)
        
        if None in proxy_list:
            alive_proxies.append(None)
            
        proxy_list = alive_proxies
        # If user required proxy but all are dead and we didn't mix direct
        if not proxy_list:
            status_ui.error("❌ Tất cả proxy nhập vào đều đã chết hoặc timeout! ⛔ Đã hủy tải.")
            st.session_state.run = False
            return
        status_ui.success(f"✅ Kiểm tra proxy xong: {len([p for p in proxy_list if p is not None])} proxy sống.")

    if not os.path.exists(DOWNLOAD_DIR): os.makedirs(DOWNLOAD_DIR)

    for _, row in df_to_dl.iterrows():
        f_name = clean_folder_name([str(row[c]) for c in col_folder])
        wm_text = "-".join(filter(None, [str(row[c]) for c in col_wm]))
        wm_text = re.sub(r'-+', '-', wm_text).strip('-')

        f_path = os.path.join(DOWNLOAD_DIR, f_name)
        if not os.path.exists(f_path): os.makedirs(f_path)

        for i, url in enumerate(row['urls']):
            img_n = f"{row['STT']}.jpg" if i==0 else f"{row['STT']}-{i}.jpg"
            # Skip if file already exists and user chose to skip
            if skip_existing and os.path.exists(os.path.join(f_path, img_n)):
                skipped_files_count += 1
                st.session_state.logs.append(f"⏩ Bỏ qua: {os.path.join(f_path, img_n)} (đã tồn tại)")
                log_ui.markdown(f'<div class="log-window">{"" .join(st.session_state.logs[-50:])}</div>', unsafe_allow_html=True)
                continue
            all_tasks.append({
                'url': url, 'path': f_path, 'text_watermark': wm_text,
                'img_n': img_n, 'is_first': i==0
            })

        conn = sqlite3.connect(DB_NAME)
        conn.cursor().execute("INSERT INTO history (folder_name, ma_hang, time, path) VALUES (?, ?, ?, ?)",
                             (f_name, row['Mã Hàng'], datetime.now().strftime("%H:%M"), f_path))
        conn.commit(); conn.close()

    st.session_state.failed_tasks = download_engine(all_tasks, workers, preloaded_logo, preloaded_font_bytes, l_op, t_op, status_ui, progress_ui, log_ui, proxy_list=proxy_list)
    st.session_state.run = False

    if not st.session_state.failed_tasks:
        status_ui.success("🎯 Tải hoàn tất thành công 100%!")
        st.balloons()
    else:
        status_ui.warning(f"⚠️ Tải xong nhưng có {len(st.session_state.failed_tasks)} ảnh bị lỗi. Bấm nút 'TẢI LẠI CÁC FILE LỖI' bên trên để thử lại!")


# --- GIAO DIỆN CHÍNH ---
st.set_page_config(page_title="KiwiBebé Pro", layout="wide")
init_db()

st.markdown("""<style>
    .log-window { background-color: #1e1e1e; color: #00ff00; padding: 15px; border-radius: 8px; 
    font-family: 'Courier New', monospace; font-size: 13px; height: 300px; overflow-y: auto; border: 1px solid #444; }
    .error-box { background-color: #440000; color: #ffcccc; padding: 15px; border-radius: 8px; border: 1px solid #ff4444; margin: 10px 0; }
</style>""", unsafe_allow_html=True)

with st.sidebar:
    st.header("🐰 Điều khiển")
    user_input = st.text_area("Dán Link (mỗi link 1 dòng) hoặc HTML:", height=200, placeholder="https://link1.com\n...")
    workers = st.slider("⚡ Số luồng tải đồng thời:", 1, 50, 10, help="Càng cao tải càng nhanh nhưng dễ bị chặn. Khuyên dùng 5-15.")
    start_code = st.text_input("Mã bắt đầu (VD: S100, V01...):", "S1")
    
    with st.expander("� Proxy SOCKS5"):
        proxy_raw = st.text_area(
            "Danh sách proxy (mỗi dòng: IP:PORT:USER:PASS hoặc IP:PORT):",
            height=120,
            placeholder="1.2.3.4:1080:myuser:mypass\n5.6.7.8:1080"
        )
        use_proxy = st.checkbox("✅ Bật proxy", value=False)
        check_proxies = st.checkbox("🛡️ Tự động lọc proxy chết trước khi tải", value=True, help="Kiểm tra kết nối và loại bỏ các proxy không hoạt động để tránh lỗi khi tải")
        mix_direct = st.checkbox("🔄 Cân bằng luồng cả proxy lẫn trực tiếp", value=False, help="Xoay vòng proxy và mạng thật để tải nhanh hơn")

        proxy_list = parse_proxy_list(proxy_raw) if use_proxy and proxy_raw.strip() else []
        if use_proxy:
            if mix_direct:
                proxy_list.append(None)  # None = Mạng trực tiếp
            if proxy_list:
                st.success(f"🔌 Đã nạp {len(proxy_list)} IP tải (xoay vòng {'proxy + mạng gốc' if mix_direct else 'proxy'}).")
            else:
                st.warning("⚠️ Bật proxy nhưng danh sách trống – tải trực tiếp.")

    with st.expander("�🎨 Watermark"):
        # Load Fonts từ thư mục chứa app (hoặc trong thư mục ẩn của file exe)
        resource_dir = get_resource_path(".")
        fonts = [f for f in os.listdir(resource_dir) if f.endswith('.ttf')]
        
        sel_font_name = st.selectbox("Font:", fonts if fonts else ["Mặc định"])
        sel_font_path = get_resource_path(sel_font_name) if sel_font_name != "Mặc định" else "Mặc định"
        
        l_op = st.slider("Logo (%)", 50, 100, 100)
        t_op = st.slider("Chữ (%)", 0, 100, 100)
        
        # Load Logo
        logo_input_path = get_resource_path("Kiwibebe.jpg")
        logo_png_path = get_resource_path("Kiwibebe_fixed.png")
        
        if os.path.exists(logo_png_path):
            active_logo_path = logo_png_path
        elif os.path.exists(logo_input_path):
            active_logo_path = logo_input_path
        else:
            active_logo_path = None

    if st.button("🔍 PHÂN TÍCH DỮ LIỆU", use_container_width=True, type="primary"):
        if not user_input: 
            st.warning("Vui lòng nhập dữ liệu!")
        else:
            combined_html = ""
            lines = [line.strip() for line in user_input.split('\n') if line.strip()]
            
            if lines and lines[0].startswith('http'):
                with st.spinner(f"🔗 Đang kéo dữ liệu từ {len(lines)} link (tự động đổi proxy nếu bị chặn)..."):
                    for link in lines:
                        if link.startswith('http'):
                            success = False
                            proxies_to_try = proxy_list if proxy_list else [None]
                            for p in proxies_to_try:
                                try:
                                    r = requests.get(link, timeout=15, proxies=p)
                                    if r.status_code == 200:
                                        r.encoding = 'utf-8'
                                        combined_html += r.text + "\n"
                                        success = True
                                        break
                                except Exception:
                                    pass
                            
                            if not success:
                                st.error(f"❌ Lỗi tải link (đã thử mọi cách/proxy): {link}")
            else:
                combined_html = user_input

            soup = BeautifulSoup(combined_html, 'html.parser')
            rows = soup.find_all('tr')
            extracted = []
            current_item = None

            for row in rows:
                cols = row.find_all('td')
                if not cols or '合计' in row.get_text(): continue
                
                if len(cols) >= 4:
                    img_tags = row.find_all('img')
                    urls = [img.get('data-preview-src') or img.get('data-src') or img.get('src', '') for img in img_tags]
                    urls = ['https:' + u if u.startswith('//') else u for u in urls if u and "base64" not in u]
                    
                    ma_raw = cols[1].get_text(strip=True)
                    if not ma_raw or any(kw in ma_raw for kw in ["货号", "Mã", "图片"]): continue 
                    
                    ma_raw = re.sub(r'[\u4e00-\u9fff]+', '', ma_raw).strip()
                    if not ma_raw: ma_raw = f"SP{len(extracted)+1}"
                    
                    mau_sac_raw = cols[2].get_text(strip=True)
                    sl = "".join(re.findall(r'[\d.]+', cols[3].get_text(strip=True))) or "1"
                    gia = "".join(re.findall(r'[\d.]+', cols[4].get_text(strip=True))) or "0"
                    
                    if not urls: continue
                    
                    existing_item = next((item for item in extracted if item["Mã Hàng"] == ma_raw), None)
                    if existing_item:
                        current_item = existing_item
                        mau_sac_eng = translate_to_eng(mau_sac_raw)
                        
                        colors = [c.strip() for c in current_item["Màu Sắc"].split(",") if c.strip()]
                        if mau_sac_eng and mau_sac_eng not in colors:
                            if current_item["Màu Sắc"]:
                                current_item["Màu Sắc"] += f", {mau_sac_eng}"
                            else:
                                current_item["Màu Sắc"] = mau_sac_eng
                                
                        try:
                            cur_sl = float(current_item["SL"])
                            tot_sl = cur_sl + float(sl)
                            current_item["SL"] = str(int(tot_sl) if tot_sl.is_integer() else tot_sl)
                        except: pass
                        
                        for u in urls:
                            if u not in current_item["urls"]:
                                current_item["urls"].append(u)
                        current_item["Số Ảnh"] = len(current_item["urls"])
                    else:
                        current_item = {
                            "STT": "", 
                            "Mã Hàng": ma_raw, 
                            "Màu Sắc": translate_to_eng(mau_sac_raw),
                            "Giá": gia, 
                            "SL": sl, 
                            "Số Ảnh": len(urls), 
                            "urls": urls
                        }
                        extracted.append(current_item)
                
                elif len(cols) == 3:
                    if not current_item: continue 
                    mau_sac_raw = cols[0].get_text(strip=True)
                    sl = "".join(re.findall(r'[\d.]+', cols[1].get_text(strip=True))) or "1"
                    mau_sac_eng = translate_to_eng(mau_sac_raw)
                    
                    colors = [c.strip() for c in current_item["Màu Sắc"].split(",") if c.strip()]
                    if mau_sac_eng and mau_sac_eng not in colors:
                        if current_item["Màu Sắc"]:
                            current_item["Màu Sắc"] += f", {mau_sac_eng}"
                        else:
                            current_item["Màu Sắc"] = mau_sac_eng
                        
                    try:
                        cur_sl = float(current_item["SL"])
                        tot_sl = cur_sl + float(sl)
                        current_item["SL"] = str(int(tot_sl) if tot_sl.is_integer() else tot_sl)
                    except: pass
            
            if extracted:
                st.session_state.preview_data = pd.DataFrame(extracted)
                recalculate_stt(start_code) 
                st.success(f"Đã phân tích được {len(extracted)} mã hàng!")
            else:
                st.session_state.preview_data = pd.DataFrame()
                st.error("Không tìm thấy dữ liệu hợp lệ.")

    if st.button("🛑 DỪNG HẲN", use_container_width=True):
        st.session_state.run = False; st.rerun()

tab1, tab2 = st.tabs(["🔄 Trạm Tải", "📂 Quản Lý Thư Mục"])

with tab1:
    # ---- 2 cột: bên trái = tiến độ, bên phải = log ----
    col_prog, col_log = st.columns([1, 1])
    with col_prog:
        status_ui = st.empty()
        progress_ui = st.empty()
        file_info_ui = st.empty()  # hàng thứ 3: thông tin file đang tải
    with col_log:
        log_ui = st.empty()

    # ----- Retry failed downloads button (always visible) -----
    if st.session_state.failed_tasks:
        error_msg = f"⚠️ Phát hiện {len(st.session_state.failed_tasks)} ảnh bị lỗi (Mất mạng/Server chặn)!"
    else:
        error_msg = "✅ Không có file lỗi."
    st.markdown(f'<div class="error-box"><b>{error_msg}</b></div>', unsafe_allow_html=True)
    if st.button("🔄 TẢI LẠI CÁC FILE LỖI", type="primary"):
        if st.session_state.failed_tasks:
            retry_tasks = list(st.session_state.failed_tasks)
            st.session_state.failed_tasks = []
            # Prepare preloaded assets for retry
            preloaded_logo = None
            if active_logo_path and os.path.exists(active_logo_path):
                try: preloaded_logo = Image.open(active_logo_path).convert("RGBA")
                except: pass
                
            preloaded_font_bytes = None
            if sel_font_path and sel_font_path != "Mặc định" and os.path.exists(sel_font_path):
                try:
                    with open(sel_font_path, "rb") as f:
                        preloaded_font_bytes = BytesIO(f.read())
                except: pass

            st.session_state.failed_tasks = download_engine(
                retry_tasks,
                workers,
                preloaded_logo,
                preloaded_font_bytes,
                l_op,
                t_op,
                status_ui,
                progress_ui,
                log_ui,
                proxy_list=proxy_list,
            )
            st.rerun()
        else:
            st.info("Không có file lỗi để tải lại.")

    
    if st.session_state.preview_data is not None and not st.session_state.preview_data.empty:
        st.subheader("📋 Bảng Review Dữ Liệu")
        df_display = st.session_state.preview_data.drop(columns=['urls'])
        st.dataframe(df_display, use_container_width=True)
        
        st.divider()
        st.subheader("🛠️ Thao Tác Từng Mã Hàng")
        c1, c2 = st.columns(2)
        
        with c1:
            st.info("🗑️ XÓA MÃ KHỎI DANH SÁCH")
            to_delete = st.multiselect("Chọn các mã muốn xóa (STT sẽ tự động sắp xếp lại):", 
                                       df_display['Mã Hàng'].tolist(), key="del_multi")
            if st.button("Xóa các mã đã chọn", use_container_width=True):
                if to_delete:
                    st.session_state.preview_data = st.session_state.preview_data[~st.session_state.preview_data['Mã Hàng'].isin(to_delete)].reset_index(drop=True)
                    recalculate_stt(start_code) 
                    st.rerun()
                else:
                    st.warning("Vui lòng chọn ít nhất 1 mã để xóa.")
        
        with c2:
            st.info("⬇️ TÙY CHỌN TẢI XUỐNG")
            col_folder = st.multiselect("Cấu trúc TÊN THƯ MỤC:", ["STT", "Mã Hàng", "Màu Sắc", "Giá", "SL"], default=["STT", "Mã Hàng", "Màu Sắc", "Giá", "SL"])
            col_wm = st.multiselect("Cấu trúc chữ ĐÓNG DẤU:", ["STT", "Mã Hàng", "Màu Sắc", "Giá", "SL"], default=["STT", "Mã Hàng"])
            to_download = st.multiselect("Chọn các mã muốn tải RIÊNG (Bỏ trống = Tải tất cả):", df_display['Mã Hàng'].tolist(), key="dl_multi")
        # Checkbox to skip already downloaded images
        skip_existing = st.checkbox("⏭️ Bỏ qua ảnh đã tồn tại", value=True)
        if st.button("🚀 BẮT ĐẦU TẢI", type="primary", use_container_width=True):
            first_url = None
            if user_input:
                in_lines = [l.strip() for l in user_input.split('\n') if l.strip()]
                if in_lines and in_lines[0].startswith('http'):
                    first_url = in_lines[0]

            df_to_dl = st.session_state.preview_data[st.session_state.preview_data['Mã Hàng'].isin(to_download)] if to_download else st.session_state.preview_data
            process_download(df_to_dl, col_folder, col_wm, workers, active_logo_path, sel_font_path, l_op, t_op, status_ui, progress_ui, log_ui, skip_existing=skip_existing, proxy_list=proxy_list, check_proxies=check_proxies, test_url=first_url)

            
    else:
        st.info("💡 Vui lòng dán Link/HTML và bấm '🔍 PHÂN TÍCH DỮ LIỆU' bên thanh menu để bắt đầu.")

with tab2:
    if st.button("🔥 XOÁ SẠCH DỮ LIỆU TẢI VỀ", use_container_width=True):
        shutil.rmtree(DOWNLOAD_DIR, ignore_errors=True); os.makedirs(DOWNLOAD_DIR)
        conn = sqlite3.connect(DB_NAME); conn.cursor().execute("DROP TABLE IF EXISTS history"); conn.commit(); conn.close()
        st.session_state.logs = []; st.session_state.failed_tasks = []; st.session_state.preview_data = None
        st.rerun()

    st.write("---")
    conn = sqlite3.connect(DB_NAME)
    try: data = conn.cursor().execute("SELECT id, folder_name, ma_hang, time, path FROM history ORDER BY id DESC").fetchall()
    except: data = []
    conn.close()
    
    for d in data:
        db_id, f_name, ma_raw, time_str, f_path = d
        c1, c2, c3 = st.columns([4, 2, 1])
        with c1: st.info(f"📁 {f_name}")
        with c2: st.caption(f"🕒 {time_str}")
        with c3:
            if st.button("🗑️", key=f"del_{db_id}"):
                shutil.rmtree(f_path, ignore_errors=True)
                conn = sqlite3.connect(DB_NAME); conn.cursor().execute("DELETE FROM history WHERE id=?", (db_id,)); conn.commit(); conn.close()
                st.rerun()