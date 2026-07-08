# Created with Claude Code
# https://github.com/hsbrgX
# Rifky Faizal Ardiansyah


# ── AUTO-INSTALL ──────────────────────────────────────────
import subprocess, sys, importlib

for pkg in ["aiohttp"]:
    try:
        importlib.import_module(pkg)
    except ImportError:
        print(f"[*] Menginstall {pkg}...")
        result = subprocess.run(
            [sys.executable, "-m", "pip", "install", pkg],
            capture_output=True, text=True
        )
        if result.returncode == 0:
            print(f"[✓] {pkg} terinstall.\n")
        else:
            print(f"[✗] Gagal install {pkg}. Coba: pip install {pkg}")
            print(result.stderr[-300:])
            sys.exit(1)

# ── IMPORT ────────────────────────────────────────────────
import asyncio, csv, uuid, logging, time, random
from datetime import datetime
from pathlib import Path
import aiohttp

# ── PATH ──────────────────────────────────────────────────
# Selalu pakai folder yang sama dengan script
BASE_DIR = Path(sys.argv[0]).resolve().parent
BASE_DIR.mkdir(parents=True, exist_ok=True)

INPUT_FILE = BASE_DIR / "input.csv"
LOG_FILE   = BASE_DIR / "error.log"

# ── PARAMETER ─────────────────────────────────────────────
DELAY_SEC   = 1     # detik antar request
TIMEOUT_SEC = 30
MAX_RETRIES = 3
ENDPOINT    = "https://fasih-survey.bps.go.id/mobile/connector/api/hit/check-nometerpln"

# ── LOGGING ───────────────────────────────────────────────
logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8")]
)
log = logging.getLogger(__name__)

# ── BACA INPUT.CSV ──────────────────────────────────────────
def parse_input() -> list:
    """
    Format input.csv:
        nomor_meter
        [nama_user]
        [assignment_id]
        [jwt_token]
        11angka
        11angka
        ...
        nomor_meter
        [nama_user2]
        ...
    Return: list of dict {user, assignment_id, jwt_token, nomor_list}
    """
    if not INPUT_FILE.exists():
        print("[ERROR] Cek file input.csv di folder fasih!")
        print(f"{'='*58}\n")
        input("Tekan Enter untuk keluar...")
        sys.exit(0)

    akun_list = []
    current   = None

    with open(INPUT_FILE, encoding="utf-8") as f:
        lines = [l.strip() for l in f if l.strip()]

    print(f"  [DEBUG] Input file: {INPUT_FILE}")
    print(f"  [DEBUG] Total baris: {len(lines)}")
    for idx, l in enumerate(lines[:6]):
        print(f"  [DEBUG] [{idx}] {l[:50]!r}")

    i = 0
    while i < len(lines):
        line = lines[i]

        if line.lower() == "nomor_meter":
            # Simpan akun sebelumnya jika ada
            if current and current.get("jwt_token") and current.get("nomor_list"):
                akun_list.append(current)

            # Mulai akun baru — ambil 3 baris berikutnya: user, assignment_id, jwt
            if i + 3 <= len(lines) - 1:
                current = {
                    "user"         : lines[i+1].strip(),
                    "assignment_id": lines[i+2].strip(),
                    "jwt_token"    : lines[i+3].strip(),
                    "nomor_list"   : [],
                }
                i += 4
            else:
                i += 1
            continue

        # Baris nomor meter (11 angka)
        if current and line.isdigit() and len(line) == 11:
            current["nomor_list"].append(line)
        elif current and line.isdigit() and len(line) != 11:
            print(f"  [!] Skip (bukan 11 angka): {line}")

        i += 1

    # Simpan akun terakhir
    if current and current.get("jwt_token") and current.get("nomor_list"):
        akun_list.append(current)

    return akun_list

# ── HEADERS ───────────────────────────────────────────────
def build_headers(jwt_token: str) -> dict:
    return {
        "Authorization"  : f"bearer {jwt_token}",
        "User-Agent"     : "Dalvik/2.1.0 (Linux; U; Android 8.1.0; Android SDK built for x86 Build/OSM1.180201.021)",
        "X-Device-Id"    : str(uuid.uuid4()),
        "Content-Type"   : "application/json",
        "Accept-Encoding": "gzip",
        "Connection"     : "Keep-Alive",
    }

# ── CEK SATU NOMOR ────────────────────────────────────────
async def check_meter(
    session      : aiohttp.ClientSession,
    nomor        : str,
    assignment_id: str,
) -> str:
    """Return keterangan string."""
    payload = {
        "assignmentId": assignment_id,
        "body"        : {"nomor_meter": nomor}
    }
    retries = 0
    while retries <= MAX_RETRIES:
        try:
            async with session.post(ENDPOINT, json=payload) as resp:

                if resp.status == 200:
                    try:
                        raw  = await resp.json(content_type=None)
                        data = raw.get("data") or {}
                    except Exception:
                        data = {}

                    exists       = data.get("exists", False)
                    fasih_exists = data.get("fasih_exists", False)

                    if exists and fasih_exists:
                        return "[SUDAH DI SURVEY]"
                    elif exists and not fasih_exists:
                        return "[BELUM DI SURVEY]"
                    else:
                        return "[TIDAK DITEMUKAN]"

                elif resp.status in (401, 403):
                    return "[TOKEN EXPIRED]"

                elif resp.status == 429:
                    wait = (2 ** retries) + 1
                    print(f"\n    [!] Rate limit. Tunggu {wait}s...", flush=True)
                    await asyncio.sleep(wait)
                    retries += 1

                elif resp.status in (502, 503, 504):
                    await asyncio.sleep(2 ** retries)
                    retries += 1

                else:
                    log.error(f"[{nomor}] HTTP {resp.status}")
                    return f"[ERROR HTTP {resp.status}]"

        except asyncio.TimeoutError:
            retries += 1
            if retries > MAX_RETRIES:
                raise RuntimeError("ABORT_SERVER_DOWN")
            await asyncio.sleep(2)

        except aiohttp.ClientConnectorError as e:
            retries += 1
            if retries > MAX_RETRIES:
                raise RuntimeError("ABORT_SERVER_DOWN")
            await asyncio.sleep(2)

        except RuntimeError:
            raise

        except Exception as e:
            log.error(f"[{nomor}] {e}")
            return "[ERROR]"

    raise RuntimeError("ABORT_SERVER_DOWN")

# ── PROSES SATU AKUN ──────────────────────────────────────
async def proses_akun(akun: dict, idx_akun: int, total_akun: int) -> None:
    user          = akun["user"]
    assignment_id = akun["assignment_id"]
    jwt_token     = akun["jwt_token"]
    nomor_list    = akun["nomor_list"]
    total         = len(nomor_list)

    output_file = BASE_DIR / f"hasil_{user}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    print(f"\n[{idx_akun}/{total_akun}] {user} | {total} nomor")

    connector = aiohttp.TCPConnector(limit=1, keepalive_timeout=30)
    timeout   = aiohttp.ClientTimeout(total=TIMEOUT_SEC)

    with open(output_file, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(["no", "nomor_meter", "keterangan"])

        async with aiohttp.ClientSession(
            headers   = build_headers(jwt_token),
            connector = connector,
            timeout   = timeout,
        ) as session:

            for i, nomor in enumerate(nomor_list, 1):
                print(f"  [{i:>4}/{total}] {nomor}...", end=" ", flush=True)

                try:
                    ket = await check_meter(session, nomor, assignment_id)
                except RuntimeError:
                    print()
                    print(f"  [✗] Server tidak bisa dihubungi. Akun {user} dihentikan.")
                    writer.writerow([i, nomor, "[SERVER ERROR]"])
                    f.flush()
                    break

                print(ket)
                writer.writerow([i, nomor, ket])
                f.flush()

                if i < total:
                    await asyncio.sleep(DELAY_SEC)

    print(f"  -> {output_file.name}")

# ── VALIDASI DUPLIKAT TOKEN/ASSIGNMENT ───────────────────
def cek_duplikat(akun_list: list) -> None:
    seen_token      = {}
    seen_assignment = {}
    errors          = []

    for akun in akun_list:
        user = akun["user"]
        tok  = akun["jwt_token"]
        asid = akun["assignment_id"]

        if tok in seen_token:
            errors.append(f"JWT token {user} SAMA dengan {seen_token[tok]}")
        else:
            seen_token[tok] = user

        if asid in seen_assignment:
            errors.append(f"Assignment ID {user} SAMA dengan {seen_assignment[asid]}")
        else:
            seen_assignment[asid] = user

    if errors:
        print("\n[✗] DUPLIKAT DITEMUKAN — script dihentikan:")
        for e in errors:
            print(f"  • {e}")
        print("  Pastikan tiap user punya token dan assignment ID berbeda.")
        sys.exit(1)

    print(f"[✓] Token dan Assignment ID semua akun berbeda.")

# ── MAIN ──────────────────────────────────────────────────
async def main() -> None:
    akun_list = parse_input()

    if not akun_list:
        print("\n[✗] Tidak ada akun valid di input.csv")
        print("    Pastikan format sudah benar.")
        input("Tekan Enter untuk keluar...")
        sys.exit(1)

    cek_duplikat(akun_list)

    total_akun  = len(akun_list)
    total_nomor = sum(len(a["nomor_list"]) for a in akun_list)
    print(f"Total akun: {total_akun} | Total nomor: {total_nomor}")

    for i, akun in enumerate(akun_list, 1):
        await proses_akun(akun, i, total_akun)

    print(f"\nSelesai. Output: {BASE_DIR}")

# ── ENTRY POINT ───────────────────────────────────────────
if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n  [!] Dihentikan pengguna (Ctrl+C).")
    except PermissionError:
        print("\n  [✗] Tidak ada izin akses storage.")
        print("      Jalankan dulu: termux-setup-storage")
        sys.exit(1)
    except Exception as e:
        print(f"\n  [✗] Error: {e}")
        sys.exit(1)
