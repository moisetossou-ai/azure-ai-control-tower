# syntax=docker/dockerfile:1
# ==============================================================================
# TOUR DE CONTRÔLE IA — DOCKERFILE MULTI-STAGE DURCI (ZÉRO-CDN • AZURE CONTAINER APPS)
# Compatible avec les 3 rôles ACA depuis une seule image ACR :
#   1. Frontal & API FastAPI (commande par défaut : uvicorn main:app sur port 8000)
#   2. Worker Multi-Agents LangGraph : python fabric_agent_consumer.py
#   3. Worker Simulateur Temps Réel  : python fabric_realtime_simulator.py
# ==============================================================================

# ------------------------------------------------------------------------------
# STAGE 1 : Génération isolée et mise en cache du bundle Frontend Zéro-CDN
# (100 % stdlib Python — aucun pip install requis, binaire Tailwind exclu de l'image finale)
# ------------------------------------------------------------------------------
FROM python:3.11-slim-bookworm AS zero-cdn-builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Copier uniquement les sources frontend afin de préserver le cache Docker
# lorsque seuls les fichiers Python du backend (main.py, api/, workers) changent
COPY tailwind.config.js index.html ./
COPY css/ ./css/
COPY js/ ./js/
COPY scripts/setup_zero_cdn.py ./scripts/setup_zero_cdn.py

# Télécharge ./vendor/ (19 fichiers figés), nettoie les @import externes et compile ./css/tailwind.min.css
RUN python3 scripts/setup_zero_cdn.py && rm -rf /tmp/tc_tailwind_cli_cache

# ------------------------------------------------------------------------------
# STAGE 2 : Installation isolée des dépendances Python dans /opt/venv
# ------------------------------------------------------------------------------
FROM python:3.11-slim-bookworm AS python-deps

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /deps

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    && python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --upgrade pip setuptools wheel \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN /opt/venv/bin/pip install -r requirements.txt

# ------------------------------------------------------------------------------
# STAGE 3 : Image Runtime Production Durcie (Non-Root • Zéro-CDN Figé • CSP 'self')
# ------------------------------------------------------------------------------
FROM python:3.11-slim-bookworm AS runtime

LABEL org.opencontainers.image.title="Tour de Controle IA" \
      org.opencontainers.image.version="1.0.1" \
      org.opencontainers.image.description="Supervision Temps Reel Multi-Agents Zero-CDN pour Azure Container Apps"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    PORT=8000 \
    ENVIRONMENT=production \
    ZERO_CDN_AUTO_BOOTSTRAP=false \
    CSP_STRICT_SELF_HOSTED=true \
    OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=false

WORKDIR /app

# Certificats racines CA à jour (requis pour Entra ID, Cosmos DB, Foundry et le proxy de tuiles SSL)
# + utilisateur système non-privilégié (UID 10001, sans shell interactif)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && update-ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --no-create-home --shell /usr/sbin/nologin appuser

# 1. Environnement virtuel Python pré-compilé
COPY --from=python-deps /opt/venv /opt/venv

# 2. Code applicatif backend & frontend
COPY --chown=root:appgroup . /app

# 3. Bundle Zéro-CDN figé issu du Stage 1 (/app/vendor + /app/css/tailwind.min.css)
COPY --from=zero-cdn-builder --chown=root:appgroup /build/vendor /app/vendor
COPY --from=zero-cdn-builder --chown=root:appgroup /build/css /app/css

# Vérification d'intégrité au build : échoue immédiatement si l'un des 20 fichiers Zéro-CDN manque
RUN python3 -c "from main import _inspect_zero_cdn_bundle; ok, m = _inspect_zero_cdn_bundle(); assert ok, f'Bundle Zero-CDN incomplet: {m}'" \
    && chmod -R u=rwX,go=rX /app

USER 10001:10001

EXPOSE 8000

# Sonde de santé native en stdlib Python (évite d'embarquer curl/wget dans l'image de prod)
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python3", "-c", "import os, sys, urllib.request; p = os.getenv('PORT', '8000'); r = urllib.request.urlopen(f'http://127.0.0.1:{p}/health', timeout=4); sys.exit(0 if r.status == 200 else 1)"]

# Démarrage Uvicorn adapté au Reverse Proxy TLS / Ingress Azure Container Apps
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--forwarded-allow-ips", "*"]
