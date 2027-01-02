// js/auth.js
import { state } from './state.js?v=20261224ui107';
import { escapeHtml, showNotification, formatRoleLabel, sanitizeUrl } from './utils.js?v=20261224ui107';

let authInitPromise = null;

const ALL_NAV_TAB_IDS = [
  "tab-dashboard-btn",
  "tab-fullscreen-map-btn",
  "tab-exec-dashboard-btn",
  "tab-hitl-btn",
  "tab-history-btn",
  "tab-fleet-manager-btn",
  "tab-simulator-btn",
  "tab-usage-btn",
  "tab-rules-btn",
  "tab-admin-roles-btn",
  "tab-studio-btn",
  "tab-connect-data-pro-btn",
];

// ============================================================================
// CONTRÔLEUR D'ATTENTE INTELLIGENT AU DÉMARRAGE À FROID (COLD START)
// ============================================================================
const bootOverlayState = {
  startedAt: 0,
  timerId: null,
  currentStep: 1,
  completed: false,
  failed: false,
  controlsBound: false,
};

function formatBootElapsed(ms) {
  const totalSec = Math.max(0, Math.floor(ms / 1000));
  const min = String(Math.floor(totalSec / 60)).padStart(2, "0");
  const sec = String(totalSec % 60).padStart(2, "0");
  return `${min}:${sec}`;
}

function renderBootStepRow(stepNum, activeStep, failed = false) {
  const row = document.getElementById(`ct-boot-step-${stepNum}`);
  const icon = document.getElementById(`ct-boot-step-icon-${stepNum}`);
  if (!row || !icon) return;

  row.classList.remove(
    "opacity-50",
    "bg-cyan-50/80",
    "border-cyan-200",
    "bg-emerald-50/70",
    "border-emerald-200",
    "bg-rose-50/80",
    "border-rose-200"
  );

  if (failed && stepNum === activeStep) {
    row.classList.add("bg-rose-50/80", "border-rose-200");
    icon.className = "fa-solid fa-triangle-exclamation text-rose-600 text-xs";
  } else if (stepNum < activeStep) {
    row.classList.add("bg-emerald-50/70", "border-emerald-200");
    icon.className = "fa-solid fa-circle-check text-emerald-600 text-xs";
  } else if (stepNum === activeStep) {
    row.classList.add("bg-cyan-50/80", "border-cyan-200");
    icon.className = "fa-solid fa-circle-notch fa-spin text-cyan-600 text-xs";
  } else {
    row.classList.add("opacity-50");
    icon.className = "fa-regular fa-circle text-slate-400 text-xs";
  }
}

function bindZeroTrustAndBootButtons() {
  if (bootOverlayState.controlsBound) return;
  const retryBtn = document.getElementById("ct-coldstart-retry-btn");
  const ztLoginBtn = document.getElementById("zt-btn-login");
  const ztLogoutBtn = document.getElementById("zt-btn-logout");
  const ztCopyBtn = document.getElementById("zt-btn-copy-id");
  if (!retryBtn && !ztLoginBtn) return;

  bootOverlayState.controlsBound = true;

  retryBtn?.addEventListener("click", () => {
    initAuth(true);
  });

  ztLoginBtn?.addEventListener("click", () => {
    handleAuthAction();
  });

  ztLogoutBtn?.addEventListener("click", () => {
    handleAuthAction();
  });

  ztCopyBtn?.addEventListener("click", () => {
    const email = document.getElementById("zt-account-email")?.textContent || "--";
    const oid = document.getElementById("zt-account-oid")?.textContent || "--";
    navigator.clipboard?.writeText(`Compte : ${email} | OID Entra ID : ${oid}`);
    const lbl = document.getElementById("zt-copy-label");
    if (lbl) {
      lbl.textContent = "Identifiant copié !";
      setTimeout(() => {
        lbl.textContent = "Copier mon identifiant";
      }, 2200);
    }
  });
}

export const ctBootOverlay = {
  start() {
    bindZeroTrustAndBootButtons();
    bootOverlayState.startedAt = Date.now();
    bootOverlayState.currentStep = 1;
    bootOverlayState.completed = false;
    bootOverlayState.failed = false;

    const overlay = document.getElementById("ct-coldstart-overlay");
    const errBox = document.getElementById("ct-boot-error-box");
    const hintBox = document.getElementById("ct-boot-coldstart-hint");
    const subEl = document.getElementById("ct-boot-subtitle");
    const bar = document.getElementById("ct-boot-progress-bar");
    const timerEl = document.getElementById("ct-boot-timer");
    const step3Span = document.querySelector("#ct-boot-step-3 span");

    if (overlay) overlay.classList.remove("hidden", "opacity-0", "pointer-events-none");
    if (errBox) errBox.classList.add("hidden");
    if (hintBox) hintBox.classList.add("hidden");
    if (subEl) {
      subEl.textContent = "Connexion aux services applicatifs et vérification de votre session Zero-Trust...";
    }
    if (step3Span) {
      step3Span.textContent = "3. Vérification des droits d'accès";
    }
    if (bar) bar.style.width = "16%";
    if (timerEl) timerEl.textContent = "00:00";

    [1, 2, 3].forEach((n) => renderBootStepRow(n, 1, false));

    if (bootOverlayState.timerId) clearInterval(bootOverlayState.timerId);
    bootOverlayState.timerId = setInterval(() => {
      if (bootOverlayState.completed) return;
      const elapsed = Date.now() - bootOverlayState.startedAt;
      const tEl = document.getElementById("ct-boot-timer");
      if (tEl) tEl.textContent = formatBootElapsed(elapsed);

      if (elapsed >= 3500 && hintBox) {
        hintBox.classList.remove("hidden");
        const hintText = document.getElementById("ct-boot-hint-text");
        if (hintText) {
          hintText.textContent =
            elapsed < 28000
              ? "Sortie de veille économique en cours : après plusieurs heures d'inactivité, le réveil des conteneurs Azure Container Apps prend habituellement 15 à 40 secondes."
              : "Finalisation du démarrage des conteneurs Cloud et ouverture du canal sécurisé... Merci de patienter encore quelques secondes.";
        }
      }

      if (bar && bootOverlayState.currentStep === 1) {
        const pct = Math.min(64, 16 + Math.floor(elapsed / 850));
        bar.style.width = `${pct}%`;
      }
    }, 400);
  },

  onRetry(attempt) {
    const subEl = document.getElementById("ct-boot-subtitle");
    if (subEl && attempt > 1) {
      subEl.textContent = `Réveil des conteneurs applicatifs en cours (tentative automatique #${attempt})...`;
    }
  },

  setStep(stepNum) {
    bootOverlayState.currentStep = stepNum;
    [1, 2, 3].forEach((n) => renderBootStepRow(n, stepNum, false));
    const bar = document.getElementById("ct-boot-progress-bar");
    const subEl = document.getElementById("ct-boot-subtitle");
    if (stepNum === 2) {
      if (bar) bar.style.width = "74%";
      if (subEl) subEl.textContent = "Initialisation de la connexion sécurisée Microsoft Entra ID...";
    } else if (stepNum === 3) {
      if (bar) bar.style.width = "90%";
      if (subEl) subEl.textContent = "Vérification Zero-Trust de vos droits d'accès applicatifs...";
    }
  },

  setWarmupPhase(message) {
    if (bootOverlayState.completed || bootOverlayState.failed) return;
    bootOverlayState.currentStep = 3;
    [1, 2, 3].forEach((n) => renderBootStepRow(n, 3, false));
    const bar = document.getElementById("ct-boot-progress-bar");
    const subEl = document.getElementById("ct-boot-subtitle");
    const step3Span = document.querySelector("#ct-boot-step-3 span");
    if (bar) bar.style.width = "92%";
    if (subEl && message) subEl.textContent = message;
    if (step3Span) step3Span.textContent = "3. Réveil Cosmos DB & conteneurs workers";
  },

  succeed() {
    if (bootOverlayState.completed || bootOverlayState.failed) return;
    bootOverlayState.completed = true;
    if (bootOverlayState.timerId) {
      clearInterval(bootOverlayState.timerId);
      bootOverlayState.timerId = null;
    }
    [1, 2, 3].forEach((n) => renderBootStepRow(n, 4, false));
    const bar = document.getElementById("ct-boot-progress-bar");
    if (bar) bar.style.width = "100%";

    const overlay = document.getElementById("ct-coldstart-overlay");
    if (!overlay) return;
    const elapsed = Date.now() - bootOverlayState.startedAt;
    const holdMs = elapsed < 600 ? 350 : 260;
    setTimeout(() => {
      overlay.classList.add("opacity-0", "pointer-events-none");
      setTimeout(() => overlay.classList.add("hidden"), 240);
    }, holdMs);
  },

  fail(message) {
    bootOverlayState.failed = true;
    bootOverlayState.completed = true;
    if (bootOverlayState.timerId) {
      clearInterval(bootOverlayState.timerId);
      bootOverlayState.timerId = null;
    }
    [1, 2, 3].forEach((n) => renderBootStepRow(n, bootOverlayState.currentStep, true));
    const errBox = document.getElementById("ct-boot-error-box");
    const errMsg = document.getElementById("ct-boot-error-msg");
    if (errMsg && message) errMsg.textContent = message;
    if (errBox) errBox.classList.remove("hidden");
  },
};
window.ctBootOverlay = ctBootOverlay;

// ============================================================================
// POLITIQUE ZERO-TRUST STRICTE (« 0 DROIT = AUCUN ONGLET NI VÉHICULE VISIBLE »)
// ============================================================================
export function hasAuthorizedAccess() {
  if (!state.currentUser) return false;
  const roles = Array.isArray(state.userRoles) ? state.userRoles : [];
  return roles.some((r) => {
    const clean = String(r || "").trim();
    return clean !== "" && clean !== "Invité - Accès Restreint";
  });
}
window.hasAuthorizedAccess = hasAuthorizedAccess;

export function purgeZeroTrustClientData() {
  state.FLEET_MAP = {};
  state.pendingArbitrations = [];
  state.resolvedHistory = [];
  state.usageHistory = [];
  state.selectedFleetTruckId = null;
  state.selectedHitlTruckId = null;
  state.serverTotalFleetCount = 0;
  state.serverVehicleDocCount = 0;
  state.serverOtherFleetRecords = [];
  state.otherEventsSummary = null;
  if (state.hitlTicketIdByVehicle instanceof Map) {
    state.hitlTicketIdByVehicle.clear();
  }
  state.stats = { total: 0, auto: 0 };

  if (typeof window.clearAllMapLayers === "function") {
    try {
      window.clearAllMapLayers();
    } catch (_e) {}
  }

  [
    "total-events-count",
    "auto-resolved-count",
    "human-arbitrage-count",
    "other-events-count",
    "kpi-total-tokens",
    "events-per-minute",
    "fleet-visible-count",
    "logs-visible-count",
    "nav-hitl-badge",
    "nav-history-badge",
    "nav-fleet-count",
  ].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.textContent = "0";
  });

  const detailPanel = document.getElementById("fleet-selected-detail-panel");
  if (detailPanel) {
    detailPanel.classList.add("hidden");
    detailPanel.innerHTML = "";
  }
  const fleetGrid = document.getElementById("fleet-grid");
  if (fleetGrid) {
    fleetGrid.innerHTML =
      '<div class="col-span-full p-4 rounded-xl bg-slate-50 border border-slate-200 text-center text-slate-400 italic">Accès verrouillé (Zero-Trust).</div>';
  }
  const logsEl = document.getElementById("logs-container");
  if (logsEl) logsEl.innerHTML = "";
}
window.purgeZeroTrustClientData = purgeZeroTrustClientData;

export function updateZeroTrustGate(mode) {
  bindZeroTrustAndBootButtons();
  const body = document.body;
  const navEl = document.getElementById("sidebar-main-nav");
  const lockScreen = document.getElementById("zero-trust-lock-screen");
  const unauthPanel = document.getElementById("zt-panel-unauthenticated");
  const noRightsPanel = document.getElementById("zt-panel-no-rights");
  const simNotice = document.getElementById("zt-simulating-notice");

  if (mode === "UNAUTHENTICATED" || mode === "NO_RIGHTS") {
    if (typeof window.setAppImmersiveMode === "function") {
      window.setAppImmersiveMode(false);
    } else {
      body?.classList.remove("ct-app-immersive");
    }
    body?.classList.add("ct-zt-locked");
    if (navEl) {
      navEl.classList.add("hidden");
      navEl.style.display = "none";
    }
    ALL_NAV_TAB_IDS.forEach((id) => {
      const btn = document.getElementById(id);
      if (btn) {
        btn.classList.add("hidden");
        btn.style.display = "none";
      }
    });
    document.querySelectorAll('main[id^="view-"]').forEach((v) => {
      v.classList.add("hidden");
      v.classList.remove("flex");
    });
    document.getElementById("cw-minimized-floating-bar")?.classList.add("hidden");

    purgeZeroTrustClientData();

    if (lockScreen) lockScreen.classList.remove("hidden");
    if (unauthPanel) unauthPanel.classList.toggle("hidden", mode !== "UNAUTHENTICATED");
    if (noRightsPanel) noRightsPanel.classList.toggle("hidden", mode !== "NO_RIGHTS");
    if (simNotice) simNotice.classList.toggle("hidden", !state.isSimulating);

    if (mode === "NO_RIGHTS") {
      const claims = state.currentUser?.idTokenClaims || {};
      const email =
        state.currentUserEmail ||
        claims.preferred_username ||
        claims.upn ||
        claims.email ||
        state.currentUser?.username ||
        "--";
      const oid = state.currentUserOid || claims.oid || state.currentUser?.localAccountId || "--";
      const emailEl = document.getElementById("zt-account-email");
      const oidEl = document.getElementById("zt-account-oid");
      if (emailEl) emailEl.textContent = email;
      if (oidEl) oidEl.textContent = oid;
    }
    return;
  }

  // Mode AUTHORIZED
  body?.classList.remove("ct-zt-locked");
  if (navEl) {
    navEl.classList.remove("hidden");
    navEl.style.display = "";
  }
  if (lockScreen) lockScreen.classList.add("hidden");

  const anyVisibleView = Array.from(document.querySelectorAll('main[id^="view-"]')).some(
    (v) => !v.classList.contains("hidden")
  );
  if (!anyVisibleView) {
    const dashView = document.getElementById("view-dashboard");
    if (dashView) dashView.classList.remove("hidden");
  }
}
window.updateZeroTrustGate = updateZeroTrustGate;

function purgeLegacyLocalStorageTokens(clientId = "") {
  try {
    const keysToDelete = [];
    for (let i = 0; i < window.localStorage.length; i++) {
      const k = window.localStorage.key(i);
      if (!k) continue;
      if (
        k.includes("login.windows.net") ||
        k.includes("microsoftonline.com") ||
        k.includes("msal.") ||
        (clientId && k.includes(clientId))
      ) {
        keysToDelete.push(k);
      }
    }
    keysToDelete.forEach((k) => window.localStorage.removeItem(k));
  } catch (e) {
    // Stockage local inaccessible
  }
}

function clearStaleMsalInteractions(clientId = "") {
  try {
    [window.localStorage, window.sessionStorage].forEach((store) => {
      if (!store) return;
      const keysToRemove = [];
      for (let i = 0; i < store.length; i++) {
        const k = store.key(i);
        if (!k) continue;
        if (
          k.includes("interaction.status") ||
          k.includes("request.params") ||
          (clientId && k.includes(clientId) && k.includes("interaction"))
        ) {
          keysToRemove.push(k);
        }
      }
      keysToRemove.forEach((k) => store.removeItem(k));
    });
  } catch (e) {
    console.warn("Nettoyage cache interaction MSAL ignoré :", e);
  }
}

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 10000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

export async function fetchWithColdStartRetry(
  url,
  options = {},
  { maxElapsedMs = 62000, perAttemptTimeoutMs = 10000, retryDelayMs = 1800, onAttempt = null } = {}
) {
  const startedAt = Date.now();
  let attempt = 0;
  let lastError = null;

  while (Date.now() - startedAt < maxElapsedMs) {
    attempt += 1;
    if (typeof onAttempt === "function") {
      onAttempt(attempt, Date.now() - startedAt);
    }
    try {
      const res = await fetchJsonWithTimeout(url, options, perAttemptTimeoutMs);
      if (res.ok) return res;
      if (![502, 503, 504, 429].includes(res.status)) {
        return res;
      }
      lastError = new Error(`HTTP ${res.status}`);
    } catch (err) {
      lastError = err;
    }

    if (Date.now() - startedAt + retryDelayMs >= maxElapsedMs) break;
    await new Promise((r) => setTimeout(r, retryDelayMs));
  }

  if (lastError) throw lastError;
  return null;
}

// Jeton d'accès API strict (aucun repli sur idToken)
export async function getAuthToken() {
  if (!state.msalInstance || !state.currentUser) return null;
  const clientId = state.msalInstance.config.auth.clientId;
  if (!clientId) return null;
  try {
    const silentPromise = state.msalInstance.acquireTokenSilent({
      scopes: [`api://${clientId}/access_as_user`],
      account: state.currentUser,
    });
    const timeoutPromise = new Promise((_, reject) =>
      setTimeout(() => reject(new Error("MSAL acquireTokenSilent timeout (6s)")), 6000)
    );
    const tokenResponse = await Promise.race([silentPromise, timeoutPromise]);
    return (tokenResponse && tokenResponse.accessToken) || null;
  } catch (e) {
    console.warn("Jeton API expiré ou délai MSAL dépassé :", e);
    return null;
  }
}

export async function initAuth(forceRetry = false) {
  if (state.msalInstance && !forceRetry) return state.msalInstance;
  if (authInitPromise && !forceRetry) return authInitPromise;

  authInitPromise = (async () => {
    ctBootOverlay.start();

    if (typeof msal === "undefined") {
      ctBootOverlay.fail("La librairie Microsoft Entra ID (MSAL) est bloquée par le navigateur ou le réseau.");
      showNotification("Librairie MSAL introuvable (CDN bloqué).", "error");
      return null;
    }

    // Étape 1 : Réveil tolérant au Cold Start d'Azure Container Apps (~65 s max)
    let authConfig = null;
    try {
      const response = await fetchWithColdStartRetry(
        "/api/auth-config",
        { cache: "no-store" },
        {
          maxElapsedMs: 65000,
          perAttemptTimeoutMs: 10000,
          retryDelayMs: 2000,
          onAttempt: (attempt) => ctBootOverlay.onRetry(attempt),
        }
      );
      if (response && response.ok) {
        authConfig = await response.json();
      }
    } catch (err) {
      console.error("Délai Cold Start dépassé sur /api/auth-config :", err);
    }

    if (!authConfig || !authConfig.clientId) {
      if (typeof window.updateMenuVisibility === "function") {
        window.updateMenuVisibility(false);
      }
      updateUserUI();
      ctBootOverlay.fail(
        "Les conteneurs Cloud ne répondent pas encore ou votre connexion Internet est coupée. Cliquez sur Réessayer."
      );
      return null;
    }

    // Chargement non bloquant de la marque une fois le conteneur actif
    fetchJsonWithTimeout("/api/config", {}, 8000)
      .then(async (res) => {
        if (!res || !res.ok) return;
        const brandConfig = await res.json();
        if (brandConfig.company_title && !localStorage.getItem("company_title")) {
          localStorage.setItem("company_title", String(brandConfig.company_title));
        }
        const safeLogo = sanitizeUrl(brandConfig.company_logo_url);
        if (safeLogo && !localStorage.getItem("company_logo")) {
          localStorage.setItem("company_logo", safeLogo);
        }
        document.dispatchEvent(new Event("brandingLoaded"));
      })
      .catch(() => {});

    purgeLegacyLocalStorageTokens(authConfig.clientId);

    const el = document.getElementById("admin-session-clientid");
    if (el) el.innerText = authConfig.clientId;

    // Étape 2 : Connexion sécurisée Microsoft Entra ID
    ctBootOverlay.setStep(2);

    try {
      const msalApp = new msal.PublicClientApplication({
        auth: {
          clientId: authConfig.clientId,
          authority: authConfig.authority,
          redirectUri: window.location.origin,
          navigateToLoginRequestUrl: false,
        },
        cache: {
          cacheLocation: "sessionStorage",
          storeAuthStateInCookie: false,
        },
      });
      await msalApp.initialize();
      state.msalInstance = msalApp;

      const redirectResponse = await msalApp.handleRedirectPromise().catch((err) => {
        console.error("Erreur retour redirection MSAL :", err);
        clearStaleMsalInteractions(authConfig.clientId);
        const code = String(err?.errorCode || err?.message || "");
        if (code && !code.includes("user_cancelled")) {
          const subMsg = String(err?.errorMessage || "");
          const aadMatch = subMsg.match(/AADSTS\d+/);
          const diag = aadMatch ? ` — ${aadMatch[0]} (ClientId: ${authConfig.clientId.slice(0, 8)}…)` : "";
          showNotification(`Échec Entra ID (${code}${diag}).`, "error");
        }
        return null;
      });

      // Étape 3 : Vérification Zero-Trust des droits d'accès
      ctBootOverlay.setStep(3);

      if (redirectResponse && redirectResponse.account) {
        state.currentUser = redirectResponse.account;
        msalApp.setActiveAccount(state.currentUser);
        await triggerBackendBootstrap();
        updateUserUI();
        const authorized = hasAuthorizedAccess();
        if (typeof window.updateMenuVisibility === "function") {
          window.updateMenuVisibility(authorized);
        }
        if (authorized) {
          window.dispatchEvent(new CustomEvent("authSessionReady"));
          showNotification(`Bienvenue, ${state.currentUser.name || state.currentUser.username}`, "success");
        }
      } else {
        const active = msalApp.getActiveAccount();
        const accounts = msalApp.getAllAccounts();
        state.currentUser = active || (accounts.length > 0 ? accounts[accounts.length - 1] : null);
        if (state.currentUser) {
          msalApp.setActiveAccount(state.currentUser);
          await triggerBackendBootstrap();
          updateUserUI();
          const authorized = hasAuthorizedAccess();
          if (typeof window.updateMenuVisibility === "function") {
            window.updateMenuVisibility(authorized);
          }
          if (authorized) {
            window.dispatchEvent(new CustomEvent("authSessionReady"));
          }
        } else {
          updateUserUI();
          if (typeof window.updateMenuVisibility === "function") {
            window.updateMenuVisibility(false);
          }
        }
      }
    } catch (e) {
      console.error("Erreur initialisation MSAL :", e);
      state.msalInstance = null;
      updateUserUI();
      if (typeof window.updateMenuVisibility === "function") {
        window.updateMenuVisibility(false);
      }
    }

    if (!window.__MAIN_HANDLES_DOMAIN_BOOT__ || forceRetry || !state.msalInstance) {
      ctBootOverlay.succeed();
    } else if (hasAuthorizedAccess()) {
      ctBootOverlay.setWarmupPhase(
        "Réveil de Cosmos DB, des conteneurs workers et synchronisation de la flotte..."
      );
    } else {
      ctBootOverlay.setWarmupPhase(
        "Finalisation du contexte métier et ouverture du portail Zero-Trust..."
      );
    }
    return state.msalInstance;
  })();

  try {
    return await authInitPromise;
  } finally {
    authInitPromise = null;
  }
}

async function triggerBackendBootstrap() {
  state.serverVerifiedRoles = null;
  try {
    const token = await getAuthToken();
    if (!token) {
      state.serverVerifiedRoles = ["Invité - Accès Restreint"];
      updateUserUI();
      return;
    }

    const headers = { Authorization: `Bearer ${token}` };
    const [sessionRes, rolesRes] = await Promise.all([
      fetchWithColdStartRetry(
        "/api/admin/session",
        { headers },
        { maxElapsedMs: 28000, perAttemptTimeoutMs: 10000, retryDelayMs: 1600 }
      ).catch(() => null),
      fetchWithColdStartRetry(
        "/api/admin/roles",
        { headers },
        { maxElapsedMs: 28000, perAttemptTimeoutMs: 10000, retryDelayMs: 1600 }
      ).catch(() => null),
    ]);

    if (sessionRes && sessionRes.ok) {
      const sessionData = await sessionRes.json();
      if (Array.isArray(sessionData.roles) && sessionData.roles.length > 0) {
        state.serverVerifiedRoles = sessionData.roles;
      }
    }
    if (rolesRes && rolesRes.ok) {
      state.adminAuthorizedUsers = await rolesRes.json();
      document.dispatchEvent(new Event("renderAdminUsers"));
    }
    if (!state.serverVerifiedRoles) {
      state.serverVerifiedRoles = ["Invité - Accès Restreint"];
    }
    updateUserUI();
  } catch (err) {
    state.serverVerifiedRoles = ["Invité - Accès Restreint"];
    console.warn("Bootstrap RBAC échoué (mode Fail-Closed) :", err.message);
    updateUserUI();
  }
}

export async function handleAuthAction() {
  const btnEl = document.getElementById("auth-action-btn");

  if (state.currentUser) {
    const accountToLogout = state.currentUser;
    const activeCid = state.msalInstance?.config?.auth?.clientId || "";
    state.currentUser = null;
    state.userRoles = [];
    state.serverVerifiedRoles = null;
    state.isSimulating = false;
    purgeZeroTrustClientData();
    clearStaleMsalInteractions(activeCid);

    if (typeof window.updateMenuVisibility === "function") {
      window.updateMenuVisibility(false);
    }
    updateUserUI();

    if (state.msalInstance) {
      try {
        await state.msalInstance.logoutRedirect({
          account: accountToLogout,
          postLogoutRedirectUri: window.location.origin,
        });
        return;
      } catch (err) {
        console.warn("Redirection logout ignorée (session locale déjà purgée) :", err);
      }
    }
    return;
  }

  if (btnEl) {
    btnEl.disabled = true;
    btnEl.innerText = "Redirection...";
  }

  try {
    try {
      const cfgCheck = await fetchJsonWithTimeout("/api/auth-config", { cache: "no-store" }, 8000);
      if (cfgCheck.ok) {
        const freshCfg = await cfgCheck.json();
        const curCid = state.msalInstance?.config?.auth?.clientId || "";
        if (freshCfg?.clientId && freshCfg.clientId !== curCid) {
          purgeLegacyLocalStorageTokens(curCid);
          state.msalInstance = null;
        }
      }
    } catch (e) {
      // Poursuite avec l'instance existante si réseau transitoire
    }

    if (!state.msalInstance) await initAuth(true);
    if (typeof msal === "undefined" || !state.msalInstance) {
      showNotification("Configuration Entra ID indisponible (/api/auth-config).", "error");
      if (btnEl) {
        btnEl.disabled = false;
        btnEl.innerText = "Connexion";
      }
      return;
    }

    const clientId = state.msalInstance.config.auth.clientId;
    clearStaleMsalInteractions(clientId);

    const loginRequest = {
      scopes: ["openid", "profile", "email", `api://${clientId}/access_as_user`],
      redirectUri: window.location.origin,
      prompt: "select_account",
    };

    await state.msalInstance.loginRedirect(loginRequest);
  } catch (redirErr) {
    const code = String(redirErr?.errorCode || redirErr?.message || "");
    showNotification(`Échec redirection Entra ID (${code || "Erreur auth"}).`, "error");
    if (btnEl && !state.currentUser) {
      btnEl.disabled = false;
      btnEl.innerText = "Connexion";
    }
  }
}

export function updateUserUI() {
  const nameEl = document.getElementById("user-name");
  const badgeEl = document.getElementById("user-role-badge");
  const btnEl = document.getElementById("auth-action-btn");
  const adminNameEl = document.getElementById("admin-session-name");
  const adminEmailEl = document.getElementById("admin-session-email");
  const avatarIcon = document.getElementById("user-avatar-icon");

  if (!state.currentUser) {
    state.userRoles = [];
    if (nameEl) nameEl.innerText = "Non connecté";
    if (badgeEl) badgeEl.innerText = "Authentification requise";
    if (btnEl) {
      btnEl.disabled = false;
      btnEl.innerText = "Connexion";
      btnEl.className = "px-2 py-1 rounded-lg bg-cyan-600 hover:bg-cyan-500 text-white text-[10px] font-bold transition shadow-sm cursor-pointer";
    }
    if (adminNameEl) adminNameEl.innerText = "--";
    if (adminEmailEl) adminEmailEl.innerText = "--";
    const adminOidEl = document.getElementById("admin-session-oid");
    if (adminOidEl) adminOidEl.innerText = "--";
    if (avatarIcon) avatarIcon.className = "fa-solid fa-lock text-slate-400 text-xl";
    applyRoleRestrictions();
    return;
  }

  const claims = state.currentUser.idTokenClaims || {};
  const claimsRoles = Array.isArray(claims.roles) ? claims.roles : [];
  const userId = (
    claims.preferred_username ||
    claims.upn ||
    claims.email ||
    state.currentUser.username ||
    claims.oid ||
    ""
  ).toLowerCase();

  const dbUser = (state.adminAuthorizedUsers || []).find(
    (u) => u.identifier && u.identifier.toLowerCase() === userId
  );

  // Mode Fail-Closed : aucune attribution implicite d'Admin.All côté navigateur
  if (!state.isSimulating) {
    if (Array.isArray(state.serverVerifiedRoles) && state.serverVerifiedRoles.length > 0) {
      state.userRoles = state.serverVerifiedRoles;
    } else if (claimsRoles.length > 0) {
      state.userRoles = claimsRoles;
    } else if (dbUser && Array.isArray(dbUser.roles) && dbUser.roles.length > 0) {
      state.userRoles = dbUser.roles;
    } else {
      state.userRoles = ["Invité - Accès Restreint"];
    }
  }

  state.currentUserEmail = userId;
  if (nameEl) nameEl.innerText = state.currentUser.name || userId;
  if (badgeEl && !state.isSimulating) {
    badgeEl.innerText = formatRoleLabel(state.userRoles[0] || "Invité - Accès Restreint");
  }
  if (btnEl) {
    btnEl.disabled = false;
    btnEl.innerText = "Déconnexion";
    btnEl.className = "px-2 py-1 rounded-lg bg-rose-600 hover:bg-rose-500 text-white text-[10px] font-bold transition shadow-sm cursor-pointer";
  }

  const userOid = claims.oid || state.currentUser.localAccountId || "--";
  state.currentUserOid = userOid !== "--" ? userOid : "";

  if (adminNameEl) adminNameEl.innerText = state.currentUser.name || "Utilisateur Azure";
  if (adminEmailEl) adminEmailEl.innerText = userId;
  const adminOidEl = document.getElementById("admin-session-oid");
  if (adminOidEl) adminOidEl.innerText = userOid;

  const foundryOidInput = document.getElementById("foundry-admin-oid-input");
  if (foundryOidInput && !foundryOidInput.value && state.currentUserOid) {
    foundryOidInput.value = state.currentUserOid;
  }

  const adminRoles = document.getElementById("admin-session-roles");
  if (adminRoles) {
    adminRoles.innerHTML = state.userRoles
      .map(
        (r) =>
          `<span class="px-2 py-0.5 rounded bg-rose-50 text-rose-700 border border-rose-200 font-bold">${escapeHtml(formatRoleLabel(r))}</span>`
      )
      .join("");
  }

  if (avatarIcon) {
    if (!hasAuthorizedAccess()) {
      avatarIcon.className = "fa-solid fa-user-lock text-rose-500 text-xl";
    } else if (hasRole("Admin.All") || hasRole("Fleet.Admin.All")) {
      avatarIcon.className = "fa-solid fa-user-tie text-xl";
    } else {
      avatarIcon.className = "fa-solid fa-user text-xl";
    }
  }

  applyRoleRestrictions();
}

export function hasRole(roleName) {
  if (!hasAuthorizedAccess()) return false;
  return state.userRoles.some(
    (r) => r === roleName || r === "Admin.All" || r === "Fleet.Admin.All" || r.includes(roleName)
  );
}

export function applyRoleRestrictions() {
  const isAuthenticated = Boolean(state.currentUser);
  const isAuthorized = hasAuthorizedAccess();

  const setDisp = (id, condition) => {
    const el = document.getElementById(id);
    if (el) {
      el.style.display = condition ? "flex" : "none";
      el.classList.toggle("hidden", !condition);
    }
  };

  const editBtn = document.getElementById("company-edit-btn");
  const logoBox = document.getElementById("company-logo-container");
  const titleEl = document.getElementById("company-title");
  const wsBlock = document.getElementById("websocket-admin-block");

  // ZERO-TRUST STRICT : non connecté OU aucun droit attribué => 0 onglet, 0 véhicule
  if (!isAuthenticated || !isAuthorized) {
    ALL_NAV_TAB_IDS.forEach((id) => setDisp(id, false));
    if (editBtn) editBtn.style.display = "none";
    if (logoBox) logoBox.style.cursor = "default";
    if (titleEl) titleEl.style.cursor = "default";
    if (wsBlock) wsBlock.style.display = "none";
    updateZeroTrustGate(isAuthenticated ? "NO_RIGHTS" : "UNAUTHENTICATED");
    document.dispatchEvent(
      new CustomEvent("ctEntraUserSessionSynced", {
        detail: { user: null, authorized: false },
      })
    );
    return;
  }

  updateZeroTrustGate("AUTHORIZED");

  const isSuperAdmin = state.userRoles.some((r) => r === "Admin.All" || r === "Fleet.Admin.All");
  const isManager = hasRole("Operations.Manager");
  const isApprover = hasRole("Dispatcher.Approver");
  const isFinops = hasRole("FinOps.Auditor");

  if (editBtn) editBtn.style.display = isSuperAdmin ? "inline-block" : "none";
  if (logoBox) logoBox.style.cursor = isSuperAdmin ? "pointer" : "default";
  if (titleEl) titleEl.style.cursor = isSuperAdmin ? "pointer" : "default";

  setDisp("tab-dashboard-btn", true);
  setDisp("tab-fullscreen-map-btn", true);
  setDisp("tab-exec-dashboard-btn", isSuperAdmin || isManager || isFinops);
  setDisp("tab-hitl-btn", isSuperAdmin || isManager || isApprover);
  setDisp("tab-history-btn", isSuperAdmin || isManager || isFinops);
  setDisp("tab-fleet-manager-btn", isSuperAdmin || isManager);

  setDisp("tab-simulator-btn", isSuperAdmin);
  setDisp("tab-usage-btn", isSuperAdmin);
  setDisp("tab-rules-btn", isSuperAdmin);
  setDisp("tab-admin-roles-btn", isSuperAdmin);
  setDisp("tab-studio-btn", isSuperAdmin);
  setDisp("tab-connect-data-pro-btn", isSuperAdmin);

  if (wsBlock) wsBlock.style.display = isSuperAdmin ? "flex" : "none";

  document.dispatchEvent(
    new CustomEvent("ctEntraUserSessionSynced", {
      detail: { user: state.currentUser, authorized: true },
    })
  );
}

export async function loadRbacUsersFromApi() {
  try {
    const token = await getAuthToken();
    if (!token) return;
    const res = await fetchJsonWithTimeout(
      "/api/admin/roles",
      { headers: { Authorization: `Bearer ${token}` } },
      10000
    );
    if (res.ok) {
      state.adminAuthorizedUsers = await res.json();
      document.dispatchEvent(new Event("renderAdminUsers"));
    }
  } catch (err) {
    console.warn("Échec récupération RBAC backend :", err);
  }
}

export async function assignRole(type, identifier, role) {
  if (!identifier) {
    return showNotification(
      type === "GROUP" ? "Saisis un nom de groupe valide." : "Saisis une adresse email valide.",
      "error"
    );
  }
  try {
    const token = await getAuthToken();
    const res = await fetch("/api/admin/roles", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({ identifier, entity_type: type, role }),
    });
    if (res.ok) {
      showNotification(`Accès accordé à ${identifier} (${formatRoleLabel(role)}).`, "success");
      await triggerBackendBootstrap();
      const authorized = hasAuthorizedAccess();
      if (typeof window.updateMenuVisibility === "function") {
        window.updateMenuVisibility(authorized);
      }
    } else {
      showNotification("Erreur lors de l'enregistrement backend.", "error");
    }
  } catch (e) {
    showNotification("Erreur réseau vers le serveur.", "error");
  }
}

export async function revokeRole(identifierToRevoke) {
  if (!identifierToRevoke || !state.currentUser) return;
  const claims = state.currentUser.idTokenClaims || {};
  const activeEmail = (
    claims.preferred_username ||
    claims.upn ||
    claims.email ||
    state.currentUser.username ||
    ""
  ).toLowerCase();
  if (activeEmail && activeEmail === identifierToRevoke.toLowerCase()) {
    return showNotification("Action impossible : vous ne pouvez pas révoquer votre propre compte actif.", "error");
  }

  try {
    const token = await getAuthToken();
    const res = await fetch(`/api/admin/roles/${encodeURIComponent(identifierToRevoke)}`, {
      method: "DELETE",
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
    if (res.ok) {
      showNotification(`Accès révoqués pour ${identifierToRevoke}.`, "success");
      await triggerBackendBootstrap();
      const authorized = hasAuthorizedAccess();
      if (typeof window.updateMenuVisibility === "function") {
        window.updateMenuVisibility(authorized);
      }
    } else {
      showNotification("Erreur lors de la révocation en base.", "error");
    }
  } catch (e) {
    showNotification("Erreur réseau vers le serveur.", "error");
  }
}
