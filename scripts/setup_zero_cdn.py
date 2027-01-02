"""Construction autonome (100 % stdlib Python) du bundle Zéro-CDN pour CI/CD et build Docker multi-stage.

Télécharge les librairies figées dans ./vendor/, neutralise tout @import externe Google Fonts
dans ./css/*.css et compile ./css/tailwind.min.css via Tailwind Standalone CLI sans dépendre
de Node.js ni des packages pip du backend FastAPI.
"""
from __future__ import annotations

import logging
import os
import platform
import re
import ssl
import stat
import subprocess
import sys
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("ZeroCDN-Builder")

ROOT_PATH = Path(__file__).resolve().parent.parent
TAILWIND_CLI_VERSION = "v3.4.17"

ZERO_CDN_VENDOR_MANIFEST: tuple[tuple[str, str], ...] = (
    # 1. Leaflet 1.9.4 (CSS, JS & icônes PNG locales)
    ("https://unpkg.com/leaflet@1.9.4/dist/leaflet.css", "vendor/leaflet/leaflet.css"),
    ("https://unpkg.com/leaflet@1.9.4/dist/leaflet.js", "vendor/leaflet/leaflet.js"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon.png", "vendor/leaflet/images/marker-icon.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon-2x.png", "vendor/leaflet/images/marker-icon-2x.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png", "vendor/leaflet/images/marker-shadow.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/layers.png", "vendor/leaflet/images/layers.png"),
    ("https://unpkg.com/leaflet@1.9.4/dist/images/layers-2x.png", "vendor/leaflet/images/layers-2x.png"),
    # 2. Font Awesome Free 6.5.1 (CSS + Webfonts WOFF2/TTF)
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/css/all.min.css", "vendor/fontawesome/css/all.min.css"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-solid-900.woff2", "vendor/fontawesome/webfonts/fa-solid-900.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-solid-900.ttf", "vendor/fontawesome/webfonts/fa-solid-900.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-regular-400.woff2", "vendor/fontawesome/webfonts/fa-regular-400.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-regular-400.ttf", "vendor/fontawesome/webfonts/fa-regular-400.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-brands-400.woff2", "vendor/fontawesome/webfonts/fa-brands-400.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-brands-400.ttf", "vendor/fontawesome/webfonts/fa-brands-400.ttf"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-v4compatibility.woff2", "vendor/fontawesome/webfonts/fa-v4compatibility.woff2"),
    ("https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/webfonts/fa-v4compatibility.ttf", "vendor/fontawesome/webfonts/fa-v4compatibility.ttf"),
    # 3. Microsoft MSAL Browser 2.38.3 (Authentification Entra ID)
    ("https://cdn.jsdelivr.net/npm/@azure/msal-browser@2.38.3/lib/msal-browser.min.js", "vendor/msal/msal-browser.min.js"),
    # 4. html2pdf.js 0.10.1 (Export PDF)
    ("https://cdnjs.cloudflare.com/ajax/libs/html2pdf.js/0.10.1/html2pdf.bundle.min.js", "vendor/html2pdf/html2pdf.bundle.min.js"),
    # 5. Chart.js 4.4.4 (Graphiques Dashboard Direction)
    ("https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js", "vendor/chartjs/chart.umd.min.js"),
)

REQUIRED_ZERO_CDN_FILES: tuple[str, ...] = (
    "css/tailwind.min.css",
    *(rel for _, rel in ZERO_CDN_VENDOR_MANIFEST),
)


def _resolve_tailwind_cli_binary_name() -> str:
    sys_name = platform.system().lower()
    machine = platform.machine().lower()
    is_arm = machine in {"arm64", "aarch64"}
    if sys_name == "windows":
        return "tailwindcss-windows-x64.exe"
    if sys_name == "darwin":
        return "tailwindcss-macos-arm64" if is_arm else "tailwindcss-macos-x64"
    return "tailwindcss-linux-arm64" if is_arm else "tailwindcss-linux-x64"


def _download_atomic(url: str, dest: Path, timeout_sec: float = 35.0) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = dest.with_suffix(dest.suffix + f".{os.getpid()}.part")
    ssl_ctx = ssl.create_default_context()
    req = urllib.request.Request(
        url, headers={"User-Agent": "ControlTower-ZeroCDN-DockerBuilder/1.0"}
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec, context=ssl_ctx) as resp:
            payload = resp.read()
        if not payload:
            raise RuntimeError(f"Réponse vide reçue depuis {url}")
        tmp_dest.write_bytes(payload)
        os.replace(tmp_dest, dest)
    finally:
        if tmp_dest.exists():
            try:
                tmp_dest.unlink()
            except OSError as cleanup_err:
                logger.debug("Nettoyage fichier temporaire ignoré : %s", cleanup_err)


def _sanitize_css_external_imports(root_dir: Path) -> None:
    css_folder = root_dir / "css"
    if not css_folder.is_dir():
        return
    ext_import_rx = re.compile(
        r"@import\s+url\(\s*['\"]?https?://fonts\.googleapis\.com[^)]*\)\s*;?",
        flags=re.IGNORECASE,
    )
    for css_file in css_folder.glob("*.css"):
        if css_file.name in {"tailwind.min.css", "tailwind.input.css"}:
            continue
        raw_css = css_file.read_text(encoding="utf-8")
        if "fonts.googleapis.com" in raw_css and ext_import_rx.search(raw_css):
            cleaned_css = ext_import_rx.sub(
                "/* [ZERO-CDN] Import Google Fonts externe neutralisé au build */",
                raw_css,
            )
            if cleaned_css != raw_css:
                css_file.write_text(cleaned_css, encoding="utf-8")
                logger.info("🔒 @import Google Fonts neutralisé dans %s.", css_file.name)


def build_zero_cdn_bundle(force_download: bool = False) -> tuple[bool, list[str]]:
    to_fetch = [
        (url, ROOT_PATH / rel)
        for url, rel in ZERO_CDN_VENDOR_MANIFEST
        if force_download
        or not ((ROOT_PATH / rel).is_file() and (ROOT_PATH / rel).stat().st_size > 40)
    ]

    if to_fetch:
        logger.info("📦 Téléchargement parallèle de %d artéfacts dans ./vendor/...", len(to_fetch))
        errors: list[str] = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            fut_map = {
                pool.submit(_download_atomic, url, dest, 35.0): dest
                for url, dest in to_fetch
            }
            for fut in as_completed(fut_map):
                dest = fut_map[fut]
                try:
                    fut.result()
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"{dest.name}: {exc}")
        if errors:
            raise RuntimeError("Échec téléchargement /vendor : " + "; ".join(errors))

    _sanitize_css_external_imports(ROOT_PATH)

    tw_name = _resolve_tailwind_cli_binary_name()
    tw_cache_bin = (
        Path(tempfile.gettempdir())
        / "tc_tailwind_cli_cache"
        / TAILWIND_CLI_VERSION
        / tw_name
    )
    if not tw_cache_bin.is_file() or tw_cache_bin.stat().st_size < 1_000_000:
        tw_url = (
            f"https://github.com/tailwindlabs/tailwindcss/releases/download/"
            f"{TAILWIND_CLI_VERSION}/{tw_name}"
        )
        logger.info("🎨 Téléchargement du compilateur Tailwind Standalone %s...", TAILWIND_CLI_VERSION)
        _download_atomic(tw_url, tw_cache_bin, timeout_sec=90.0)
        if platform.system().lower() != "windows":
            tw_cache_bin.chmod(
                tw_cache_bin.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
            )

    cfg_path = ROOT_PATH / "tailwind.config.js"
    inp_path = ROOT_PATH / "css" / "tailwind.input.css"
    out_css = ROOT_PATH / "css" / "tailwind.min.css"
    out_css.parent.mkdir(parents=True, exist_ok=True)

    logger.info("⚙️ Compilation et minification de css/tailwind.min.css...")
    subprocess.run(
        [
            str(tw_cache_bin),
            "-c",
            str(cfg_path),
            "-i",
            str(inp_path),
            "-o",
            str(out_css),
            "--minify",
        ],
        cwd=str(ROOT_PATH),
        check=True,
    )

    missing = [
        rel
        for rel in REQUIRED_ZERO_CDN_FILES
        if not ((ROOT_PATH / rel).is_file() and (ROOT_PATH / rel).stat().st_size > 40)
    ]
    return len(missing) == 0, missing


if __name__ == "__main__":
    force_flag = "--force" in sys.argv
    ok, missing_list = build_zero_cdn_bundle(force_download=force_flag)
    if ok:
        css_sz = (ROOT_PATH / "css" / "tailwind.min.css").stat().st_size
        logger.info(
            "✅ Bundle Zéro-CDN figé et vérifié (%d fichiers locaux, tailwind.min.css = %d octets).",
            len(REQUIRED_ZERO_CDN_FILES),
            css_sz,
        )
        sys.exit(0)
    logger.error("❌ Fichiers Zéro-CDN manquants : %s", missing_list)
    sys.exit(1)
