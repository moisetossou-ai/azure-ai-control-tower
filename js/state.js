// js/state.js — Singleton partagé & contrat complet (v=20261224ui107)

const DEFAULT_STATE_SCHEMA = {
  // Données métiers principales
  FLEET_MAP: {},
  usageHistory: [],
  pendingArbitrations: [],
  resolvedHistory: [],
  adminAuthorizedUsers: [],
  domainProfile: null,

  // Compteurs & gouvernance LLM / FinOps
  stats: { total: 0, auto: 0 },
  tokenStats: { prompt: 0, completion: 0, total: 0, model: "gpt-4o-mini" },
  filteredUsageTotals: null,
  activeLlmModel: "gpt-4o-mini",
  defaultDeploymentModel: "",
  activeFabricSku: "F2",
  fabricOnlyPaused: false,
  fabricCapacityExists: null,
  fabricWorkspaceExists: null,
  eventhubsExists: null,

  // Métriques de débit temps réel (Eventstream / Event Hubs / WebSocket)
  streamMetrics: {
    eventTimestamps: [], // Tampon des horodatages (ms) sur fenêtre glissante de 60s
    eventsPerMinute: 0,
    maxGaugeRate: 120    // Échelle haute de référence pour la jauge (120 trames/min)
  },
  streamEvents: [],
  serverIngestedFramesLast60s: 0,
  serverIngestedFramesTsMs: 0,

  // Synchronisation serveur & compteurs de parc Cosmos DB
  serverConfirmedPendingMap: new Map(),
  serverPendingCount: 0,
  serverTotalFleetCount: 0,
  serverVehicleDocCount: 0,
  serverOtherFleetRecords: [],
  otherEventsSummary: null,
  hitlTicketIdByVehicle: new Map(),

  // Utilisateur et Authentification Zero-Trust Entra ID
  isAuthenticated: false,
  userRoles: [],
  originalRoles: [],
  serverVerifiedRoles: null,
  currentUser: null,
  currentUserEmail: "",
  currentUserOid: "",
  msalInstance: null,

  // Sélections UI, pagination & mode d'affichage
  rightColumnViewMode: "journal",
  selectedFleetTruckId: null,
  selectedHitlTruckId: null,
  lastSelectedHitlTruckId: null,
  selectedJournalTruckId: null,
  selectedJournalEntrySig: null,
  selectedUsageIds: new Set(),
  historyPagination: { page: 1, pageSize: 100 },
  usagePagination: { page: 1, pageSize: 100 },

  // Simulation manuelle & dictée vocale
  isSimulating: false,
  isRecording: false,
  recognition: null,
  lastSimVoiceCmdUsed: "",

  // Cartographie (références des objets Leaflet)
  maps: { main: null, fullscreen: null, hitl: null },
  markers: {},
  fsMarkers: {},
  hitlMarkers: {},

  // WebSocket et application
  ws: null,
  isPaused: false,
  logsFilter: { category: 'ALL', search: '', fullHistory: false, sortDir: 'desc', minDelay: 'ALL' },

  // Paramètres de tri persistants
  sortParams: {
    hitl: { col: 'date', desc: true },
    history: { col: 'date', desc: true },
    usage: { col: 'date', desc: true },
    fleet: { col: 'id', desc: false }
  },

  // Constantes de référence
  AXES: [
    "A1 - Paris-Lille",
    "A7 - Lyon-Marseille",
    "A10 - Tours-Bordeaux",
    "A6 - Paris-Lyon",
    "A4 - Paris-Strasbourg",
    "A13 - Paris-Rouen"
  ],
  CORRIDOR_CENTERS: {
    "A1 - Paris-Lille": [49.80, 2.70],
    "A7 - Lyon-Marseille": [44.55, 4.80],
    "A10 - Tours-Bordeaux": [46.10, 0.15],
    "A6 - Paris-Lyon": [47.10, 4.30],
    "A4 - Paris-Strasbourg": [48.95, 4.80],
    "A13 - Paris-Rouen": [49.20, 1.40]
  },

  // Fonctions de calcul pour le débit glissant (Throughput)
  recordStreamEvent(epochMs = Date.now()) {
    this.streamMetrics.eventTimestamps.push(epochMs);
    return this.purgeStaleStreamEvents();
  },

  purgeStaleStreamEvents() {
    const now = Date.now();
    const cutoff = now - 60000;
    while (
      this.streamMetrics.eventTimestamps.length > 0 &&
      this.streamMetrics.eventTimestamps[0] < cutoff
    ) {
      this.streamMetrics.eventTimestamps.shift();
    }
    const count = this.streamMetrics.eventTimestamps.length;
    this.streamMetrics.eventsPerMinute = count;
    return this.streamMetrics.eventsPerMinute;
  },

  // Gouvernance Mémoire Client (Protection fuite RAM sur sessions longues)
  pushWithLimit(targetArray, item, maxItems = 500) {
    if (!Array.isArray(targetArray)) return;
    targetArray.unshift(item);
    if (targetArray.length > maxItems) {
      targetArray.pop();
    }
  }
};

const sharedState =
  globalThis.__CT_SHARED_STATE__ ||
  (globalThis.__CT_SHARED_STATE__ = {});

for (const [key, value] of Object.entries(DEFAULT_STATE_SCHEMA)) {
  if (!(key in sharedState)) {
    sharedState[key] = value;
  }
}

export const state = sharedState;
