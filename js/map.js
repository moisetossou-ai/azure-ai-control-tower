// js/map.js
import { state } from './state.js?v=20261224ui107';
import { escapeHtml, formatDisplayDateTime, sanitizeIconClass } from './utils.js?v=20261224ui107';

// Tuiles cartographiques servies en same-origin ('self') via le proxy backend FastAPI (/api/maps/tiles/...)
// Évite tout appel direct du navigateur vers Internet public (compatible Zscaler / CSP stricte / Azure Maps Render V2).
const MAP_TILES = {
  dark: '/api/maps/tiles/dark/{z}/{y}/{x}.png',
  darkLabels: '/api/maps/tiles/darkLabels/{z}/{y}/{x}.png',
  satellite: '/api/maps/tiles/satellite/{z}/{y}/{x}.png',
  satelliteRoads: '/api/maps/tiles/satelliteRoads/{z}/{y}/{x}.png',
  satelliteLabels: '/api/maps/tiles/satelliteLabels/{z}/{y}/{x}.png',
  medium: '/api/maps/tiles/medium/{z}/{y}/{x}.png',
  light: '/api/maps/tiles/light/{z}/{y}/{x}.png',
  street: '/api/maps/tiles/street/{z}/{y}/{x}.png'
};

// Repli direct automatique si le proxy backend (/api/maps/tiles/...) renvoie 404 ou 502
const DIRECT_FALLBACK_TILES = {
  dark: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}',
  darkLabels: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}',
  satellite: 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}',
  satelliteRoads: 'https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Transportation/MapServer/tile/{z}/{y}/{x}',
  satelliteLabels: 'https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}',
  medium: 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Topo_Map/MapServer/tile/{z}/{y}/{x}',
  light: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}',
  street: 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}'
};

function _formatDirectTileUrl(tpl, coords) {
  if (!tpl || !coords) return '';
  return tpl
    .replace('{z}', String(coords.z))
    .replace('{y}', String(coords.y))
    .replace('{x}', String(coords.x));
}

function _createResilientTileLayer(tileKey, options = {}) {
  const proxyUrl = MAP_TILES[tileKey];
  const directTpl = DIRECT_FALLBACK_TILES[tileKey];
  const layer = L.tileLayer(proxyUrl, options);
  let proxyLoadedCount = 0;
  let proxyErrorStreak = 0;
  let switchedToDirect = false;

  layer.on('tileload', (ev) => {
    const src = String(ev?.tile?.src || '');
    if (src.includes('/api/maps/tiles/')) {
      proxyLoadedCount += 1;
      proxyErrorStreak = 0;
    }
  });

  layer.on('tileerror', (ev) => {
    if (!directTpl) return;
    proxyErrorStreak += 1;

    // 1. Si aucune dalle proxy n'a pu charger (ex. ancien main.py non redémarré), basculer immédiatement toute la couche
    if (!switchedToDirect && (proxyLoadedCount === 0 || proxyErrorStreak >= 3)) {
      switchedToDirect = true;
      try {
        layer.setUrl(directTpl);
        return;
      } catch (_e) {}
    }

    // 2. Réparation unitaire d'une dalle isolée avec restauration explicite de .leaflet-tile-loaded
    if (ev?.tile && ev?.coords && !ev.tile.dataset.tcRetriedDirect) {
      ev.tile.dataset.tcRetriedDirect = '1';
      const fallbackSrc = _formatDirectTileUrl(directTpl, ev.coords);
      if (fallbackSrc) {
        ev.tile.addEventListener(
          'load',
          () => {
            ev.tile.classList.add('leaflet-tile-loaded');
            ev.tile.style.visibility = 'visible';
            ev.tile.style.opacity = '1';
          },
          { once: true }
        );
        ev.tile.src = fallbackSrc;
      }
    }
  });

  return layer;
}

const VALID_MAP_STYLES = new Set(['dark', 'satellite', 'medium', 'light', 'street']);
const DEFAULT_MAP_STYLE = 'medium';
const MAP_STYLE_STORAGE_KEY = 'tourcontrole_map_style_v1';
const MAP_STYLE_SELECT_IDS = ['map-style-dash', 'fs-map-style', 'hitl-map-style'];
const MAP_CONTAINER_IDS = ['fleet-map', 'fullscreen-fleet-map', 'hitl-fleet-map'];

function normalizeMapStyleKey(rawKey) {
  const cleaned = String(rawKey || '').trim().toLowerCase();
  return VALID_MAP_STYLES.has(cleaned) ? cleaned : DEFAULT_MAP_STYLE;
}

function loadSavedMapStyle() {
  try {
    const saved = localStorage.getItem(MAP_STYLE_STORAGE_KEY);
    if (saved && VALID_MAP_STYLES.has(saved)) {
      return saved;
    }
  } catch (_e) {}
  return DEFAULT_MAP_STYLE;
}

function saveMapStylePreference(styleKey) {
  try {
    localStorage.setItem(MAP_STYLE_STORAGE_KEY, normalizeMapStyleKey(styleKey));
  } catch (_e) {}
}

function syncMapStyleSelectors(styleKey) {
  const normalized = normalizeMapStyleKey(styleKey);
  MAP_STYLE_SELECT_IDS.forEach((selId) => {
    const sel = document.getElementById(selId);
    if (sel && sel.value !== normalized) {
      sel.value = normalized;
    }
  });
}

function _isDarkHudMapStyle(styleKey) {
  const normalized = normalizeMapStyleKey(styleKey);
  return normalized === 'dark' || normalized === 'satellite';
}

function applyMapContainerTheme(styleKey) {
  const normalized = normalizeMapStyleKey(styleKey);
  const isDark = _isDarkHudMapStyle(normalized);
  const isSatellite = normalized === 'satellite';
  MAP_CONTAINER_IDS.forEach((mapId) => {
    const el = document.getElementById(mapId);
    if (!el) return;
    el.classList.toggle('map-theme-dark', isDark);
    el.classList.toggle('map-theme-light', !isDark);
    el.classList.toggle('map-theme-satellite', isSatellite);
  });
}

function createMapTileLayer(styleKey) {
  const normalized = normalizeMapStyleKey(styleKey);
  if (normalized === 'dark') {
    const baseDark = _createResilientTileLayer('dark', {
      maxNativeZoom: 18,
      maxZoom: 19,
      pane: 'tilePane',
      className: 'map-tiles-dark-base'
    });
    const refDark = _createResilientTileLayer('darkLabels', {
      maxNativeZoom: 18,
      maxZoom: 19,
      pane: 'tilePane',
      opacity: 0.55,
      className: 'map-tiles-dark-labels'
    });
    return L.layerGroup([baseDark, refDark]);
  }
  if (normalized === 'satellite') {
    const baseSat = _createResilientTileLayer('satellite', {
      maxNativeZoom: 19,
      maxZoom: 19,
      pane: 'tilePane',
      className: 'map-tiles-satellite-base'
    });
    const roadsSat = _createResilientTileLayer('satelliteRoads', {
      maxNativeZoom: 18,
      maxZoom: 19,
      pane: 'tilePane',
      opacity: 0.78,
      className: 'map-tiles-satellite-roads'
    });
    const labelsSat = _createResilientTileLayer('satelliteLabels', {
      maxNativeZoom: 18,
      maxZoom: 19,
      pane: 'tilePane',
      opacity: 0.92,
      className: 'map-tiles-satellite-labels'
    });
    return L.layerGroup([baseSat, roadsSat, labelsSat]);
  }
  if (normalized === 'medium') {
    return _createResilientTileLayer('medium', {
      maxNativeZoom: 18,
      maxZoom: 19,
      pane: 'tilePane',
      className: 'map-tiles-intermediate'
    });
  }
  return _createResilientTileLayer(normalized, {
    maxNativeZoom: 18,
    maxZoom: 19,
    pane: 'tilePane'
  });
}

export function getCurrentMapStyle() {
  return currentMapStyle;
}

let currentMapStyle = loadSavedMapStyle();

if (typeof window !== 'undefined') {
  window.getCurrentMapStyle = getCurrentMapStyle;
  const _syncInitialSavedMapStyle = () => {
    currentMapStyle = loadSavedMapStyle();
    syncMapStyleSelectors(currentMapStyle);
    applyMapContainerTheme(currentMapStyle);
  };
  if (typeof document !== 'undefined') {
    if (document.readyState === 'loading') {
      document.addEventListener('DOMContentLoaded', _syncInitialSavedMapStyle, { once: true });
    } else {
      _syncInitialSavedMapStyle();
    }
  }
}
let currentDashLayer = null;
let currentFsLayer = null;
let currentHitlLayer = null;

// --- VARIABLES DE SUIVI DES VÉHICULES SÉLECTIONNÉS ---
let activeDashTruckId = null;
let activeFullscreenTruckId = null;
let activeHitlTruckId = null;

function getActiveVehicleIcon() {
  return sanitizeIconClass(state.domainProfile && state.domainProfile.vehicle_icon, 'fa-truck');
}

function getActiveCargoLabel() {
  return (state.domainProfile && state.domainProfile.cargo_label) || 'Fret';
}

export function clearAllMapLayers() {
  if (state.maps.main) {
    Object.values(state.markers || {}).forEach((m) => {
      try { if (state.maps.main.hasLayer(m)) state.maps.main.removeLayer(m); } catch (_e) {}
    });
  }
  if (state.maps.fullscreen) {
    Object.values(state.fsMarkers || {}).forEach((m) => {
      try { if (state.maps.fullscreen.hasLayer(m)) state.maps.fullscreen.removeLayer(m); } catch (_e) {}
    });
  }
  if (state.maps.hitl) {
    Object.values(state.hitlMarkers || {}).forEach((m) => {
      try { if (state.maps.hitl.hasLayer(m)) state.maps.hitl.removeLayer(m); } catch (_e) {}
    });
  }
  _clearNominalClustersForMap('main');
  _clearNominalClustersForMap('fullscreen');
  state.markers = {};
  state.fsMarkers = {};
  state.hitlMarkers = {};
  activeDashTruckId = null;
  activeFullscreenTruckId = null;
  activeHitlTruckId = null;
}

export function fitMapToActiveDomain(options = {}) {
  if (!state.maps.main) return;
  const animate = options && options.animate === false ? false : true;
  if (typeof window !== 'undefined' && typeof window.isDashMultiSelectionActive === 'function' && window.isDashMultiSelectionActive()) {
    if (typeof window.renderDashMultiSelectionOnMap === 'function') {
      window.renderDashMultiSelectionOnMap({ fitBounds: true, animate });
    }
    return;
  }
  if (typeof window !== 'undefined' && typeof window.clearDashRouteOverlays === 'function') {
    window.clearDashRouteOverlays();
  }
  try {
    state.maps.main.options.zoomSnap = 0.1;
    state.maps.main.options.zoomDelta = 0.5;
    state.maps.main.invalidateSize({ pan: false });
  } catch (_e) {}

  const activeVehicles = (typeof window !== 'undefined' && typeof window.getVisibleDashFleetAndJournalVehicles === 'function')
    ? window.getVisibleDashFleetAndJournalVehicles()
    : Object.values(state.FLEET_MAP || {}).filter(
        (t) => t && t.status !== 'maintenance' && Number.isFinite(Number(t.lat)) && Number.isFinite(Number(t.lng))
      );

  if (activeVehicles.length === 1) {
    const only = activeVehicles[0];
    if (animate) {
      state.maps.main.flyTo([Number(only.lat), Number(only.lng)], 10, { duration: 0.65 });
    } else {
      state.maps.main.setView([Number(only.lat), Number(only.lng)], 10, { animate: false });
    }
  } else if (activeVehicles.length > 1) {
    const coords = activeVehicles.map((t) => [Number(t.lat), Number(t.lng)]);
    const bounds = L.latLngBounds(coords);
    const ne = bounds.getNorthEast();
    const sw = bounds.getSouthWest();
    if (Math.abs(ne.lat - sw.lat) < 0.002 && Math.abs(ne.lng - sw.lng) < 0.002) {
      if (animate) {
        state.maps.main.flyTo([ne.lat, ne.lng], 11, { duration: 0.65 });
      } else {
        state.maps.main.setView([ne.lat, ne.lng], 11, { animate: false });
      }
    } else {
      const fitOpts = {
        paddingTopLeft: [24, 22],
        paddingBottomRight: [24, 38],
        maxZoom: 12,
        animate
      };
      if (animate) {
        state.maps.main.flyToBounds(bounds, { ...fitOpts, duration: 0.65 });
      } else {
        state.maps.main.fitBounds(bounds, fitOpts);
      }
    }
  }
  scheduleSmartMapDensitySync('main');
}

function _resolveFleetKeyCaseInsensitive(rawId) {
  if (!rawId) return null;
  const targetUp = String(rawId).toUpperCase().trim();
  if (!targetUp) return null;
  if (state.FLEET_MAP && state.FLEET_MAP[rawId]) return rawId;
  const found = Object.keys(state.FLEET_MAP || {}).find((k) => k.toUpperCase() === targetUp);
  return found || rawId;
}

export function setHighlightDashTruck(truckId) {
  const oldKey = _resolveFleetKeyCaseInsensitive(activeDashTruckId);
  const nextKey = _resolveFleetKeyCaseInsensitive(truckId);
  activeDashTruckId = nextKey;

  if (oldKey && oldKey !== nextKey && state.FLEET_MAP[oldKey]) {
    updateTruckMarker(state.FLEET_MAP[oldKey]);
  }
  if (nextKey && state.FLEET_MAP[nextKey]) {
    updateTruckMarker(state.FLEET_MAP[nextKey]);
  }

  // Garantir que tous les autres véhicules restent à 80 % d'opacité et que seul le véhicule sélectionné passe à 100 %
  const nextUpper = nextKey ? String(nextKey).toUpperCase() : '';
  Object.entries(state.markers || {}).forEach(([mId, mk]) => {
    if (!mk) return;
    const isSel = Boolean(nextUpper && String(mId).toUpperCase() === nextUpper);
    const targetOp = isSel ? 1.0 : 0.80;
    try {
      if (typeof mk.setOpacity === 'function') mk.setOpacity(targetOp);
      const el = typeof mk.getElement === 'function' ? mk.getElement() : null;
      if (el && !isSel && el.classList.contains('pin-active') && state.FLEET_MAP[mId]) {
        updateTruckMarker(state.FLEET_MAP[mId]);
      }
    } catch (_e) {}
  });
  if (typeof document !== 'undefined') {
    const sigSec = document.getElementById('dash-last-signal-section');
    if (sigSec) {
      const sigTruckUp = String(sigSec.dataset.truckId || '').toUpperCase().trim();
      sigSec.classList.toggle('is-signal-map-selected', Boolean(nextUpper && sigTruckUp && sigTruckUp === nextUpper));
    }
  }
  scheduleSmartMapDensitySync('main');
}

export function setHighlightFullscreenTruck(truckId) {
  const oldKey = _resolveFleetKeyCaseInsensitive(activeFullscreenTruckId);
  const nextKey = _resolveFleetKeyCaseInsensitive(truckId);
  activeFullscreenTruckId = nextKey;

  if (oldKey && oldKey !== nextKey && state.FLEET_MAP[oldKey]) {
    updateFullscreenTruckMarker(state.FLEET_MAP[oldKey]);
  }
  if (nextKey && state.FLEET_MAP[nextKey]) {
    updateFullscreenTruckMarker(state.FLEET_MAP[nextKey]);
  }
  scheduleSmartMapDensitySync('fullscreen');
}

export function setHighlightHitlTruck(truckId) {
  const oldUpper = activeHitlTruckId ? String(activeHitlTruckId).toUpperCase().trim() : '';
  const nextUpper = truckId ? String(truckId).toUpperCase().trim() : '';
  activeHitlTruckId = truckId || null;

  if (oldUpper && oldUpper !== nextUpper) {
    const oldTruck = (state.pendingArbitrations || []).find(
      (t) => String(t?.truck_id || t?.id || '').toUpperCase().trim() === oldUpper
    );
    if (oldTruck) updateHitlTruckMarker(oldTruck);
  }
  if (nextUpper) {
    const newTruck = (state.pendingArbitrations || []).find(
      (t) => String(t?.truck_id || t?.id || '').toUpperCase().trim() === nextUpper
    );
    if (newTruck) updateHitlTruckMarker(newTruck);
  }

  // Garantir 80 % d'opacité par défaut sur la carte Arbitrages & Suivi et 100 % sur le dossier sélectionné
  Object.entries(state.hitlMarkers || {}).forEach(([mId, mk]) => {
    if (!mk) return;
    const isSel = Boolean(nextUpper && String(mId).toUpperCase().trim() === nextUpper);
    const targetOp = isSel ? 1.0 : 0.80;
    try {
      if (typeof mk.setOpacity === 'function') mk.setOpacity(targetOp);
    } catch (_e) {}
  });
  scheduleSmartMapDensitySync('hitl');
}

const _mapResizeObservers = new Map();

function _bindLeafletAutoResize(mapKey, mapInstance, containerEl) {
  if (!mapInstance || !containerEl || typeof ResizeObserver === 'undefined') return;
  if (_mapResizeObservers.has(mapKey)) {
    try { _mapResizeObservers.get(mapKey).disconnect(); } catch (_e) {}
  }
  let lastW = 0;
  let lastH = 0;
  let rafId = null;
  const targetBox = containerEl.parentElement || containerEl;
  const obs = new ResizeObserver((entries) => {
    const rect = entries[0]?.contentRect;
    const w = Math.round(rect ? rect.width : targetBox.clientWidth);
    const h = Math.round(rect ? rect.height : targetBox.clientHeight);
    if (w <= 0 || h <= 0 || (w === lastW && h === lastH)) return;
    const wasZero = (lastW === 0 || lastH === 0);
    lastW = w;
    lastH = h;
    if (rafId) cancelAnimationFrame(rafId);
    rafId = requestAnimationFrame(() => {
      rafId = null;
      try {
        mapInstance.invalidateSize({ pan: wasZero, animate: false });
        if (wasZero && mapKey === 'main') {
          document.dispatchEvent(new CustomEvent('dashMapBecameVisible'));
        }
        if (wasZero && mapKey === 'hitl') {
          document.dispatchEvent(new CustomEvent('hitlMapBecameVisible'));
        }
        scheduleSmartMapDensitySync(mapKey);
      } catch (_e) {}
    });
  });
  obs.observe(targetBox);
  _mapResizeObservers.set(mapKey, obs);
}

export function initMap() {
  const el = document.getElementById('fleet-map');
  if (!el) return;
  currentMapStyle = loadSavedMapStyle();
  syncMapStyleSelectors(currentMapStyle);
  applyMapContainerTheme(currentMapStyle);
  state.maps.main = L.map('fleet-map', { zoomControl: false, attributionControl: false, maxZoom: 19, zoomSnap: 0.1, zoomDelta: 0.5 }).setView([46.6033, 2.20], 6);
  currentDashLayer = createMapTileLayer(currentMapStyle).addTo(state.maps.main);
  _bindLeafletAutoResize('main', state.maps.main, el);
  _bindSmartMapDensityEvents('main', state.maps.main);
}

export function initFullscreenMap() {
  const el = document.getElementById('fullscreen-fleet-map');
  if (!el) return;
  currentMapStyle = loadSavedMapStyle();
  syncMapStyleSelectors(currentMapStyle);
  applyMapContainerTheme(currentMapStyle);
  state.maps.fullscreen = L.map('fullscreen-fleet-map', { zoomControl: true, attributionControl: false, maxZoom: 19 }).setView([46.6033, 2.20], 6);
  currentFsLayer = createMapTileLayer(currentMapStyle).addTo(state.maps.fullscreen);
  _bindLeafletAutoResize('fullscreen', state.maps.fullscreen, el);
  _bindSmartMapDensityEvents('fullscreen', state.maps.fullscreen);

  Object.values(state.FLEET_MAP).forEach(t => {
    if (t.status !== "maintenance") updateFullscreenTruckMarker(t);
  });
  setTimeout(() => {
    state.maps.fullscreen?.invalidateSize({ pan: false });
    scheduleSmartMapDensitySync('fullscreen');
  }, 150);
}

const HITL_FRANCE_BOUNDS = [
  [41.35, -4.95],
  [51.14, 9.60]
];

function _isHitlMapFramedOnFrance(map) {
  if (!map || typeof map.getCenter !== 'function' || typeof map.getZoom !== 'function') return false;
  try {
    const c = map.getCenter();
    const z = map.getZoom();
    return (
      Number.isFinite(c?.lat) &&
      Number.isFinite(c?.lng) &&
      c.lat >= 44.2 &&
      c.lat <= 48.3 &&
      c.lng >= 0.4 &&
      c.lng <= 4.4 &&
      z >= 5.0 &&
      z <= 6.75
    );
  } catch (_e) {
    return false;
  }
}

export function initHitlMap() {
  const el = document.getElementById('hitl-fleet-map');
  if (!el) return;
  currentMapStyle = loadSavedMapStyle();
  syncMapStyleSelectors(currentMapStyle);
  applyMapContainerTheme(currentMapStyle);
  state.maps.hitl = L.map('hitl-fleet-map', {
    zoomControl: true,
    attributionControl: false,
    maxZoom: 19,
    zoomSnap: 0.25,
    zoomDelta: 0.5
  }).setView([46.6033, 2.20], 6);

  const stageEl = document.getElementById('hitl-map-stage-box') || el;
  if ((stageEl?.clientWidth || 0) < 60 || (stageEl?.clientHeight || 0) < 60) {
    state.maps.hitl._needsInitialFranceFit = true;
  }

  currentHitlLayer = createMapTileLayer(currentMapStyle).addTo(state.maps.hitl);
  _bindLeafletAutoResize('hitl', state.maps.hitl, el);
  _bindSmartMapDensityEvents('hitl', state.maps.hitl);

  state.pendingArbitrations.forEach(t => updateHitlTruckMarker(t));

  const syncInitialHitlFrame = () => {
    if (!state.maps.hitl) return;
    const hasPending = Array.isArray(state.pendingArbitrations) && state.pendingArbitrations.length > 0;
    if (!hasPending && !activeHitlTruckId) {
      resetHitlMapView({ animate: false, force: true });
    } else {
      try { state.maps.hitl.invalidateSize({ pan: false, animate: false }); } catch (_e) {}
    }
  };
  syncInitialHitlFrame();
  requestAnimationFrame(syncInitialHitlFrame);
  setTimeout(syncInitialHitlFrame, 180);
}

export function changeMapStyle(styleKey) {
  const normalized = normalizeMapStyleKey(styleKey);
  currentMapStyle = normalized;
  saveMapStylePreference(normalized);
  syncMapStyleSelectors(normalized);
  applyMapContainerTheme(normalized);

  if (state.maps.main) {
    if (currentDashLayer) state.maps.main.removeLayer(currentDashLayer);
    currentDashLayer = createMapTileLayer(normalized).addTo(state.maps.main);
  }
  if (state.maps.fullscreen) {
    if (currentFsLayer) state.maps.fullscreen.removeLayer(currentFsLayer);
    currentFsLayer = createMapTileLayer(normalized).addTo(state.maps.fullscreen);
  }
  if (state.maps.hitl) {
    if (currentHitlLayer) state.maps.hitl.removeLayer(currentHitlLayer);
    currentHitlLayer = createMapTileLayer(normalized).addTo(state.maps.hitl);
  }

  Object.values(state.FLEET_MAP || {}).forEach((veh) => {
    if (!veh || veh.status === 'maintenance') return;
    if (state.maps.main && state.markers && state.markers[veh.id]) updateTruckMarker(veh);
    if (state.maps.fullscreen && state.fsMarkers && state.fsMarkers[veh.id]) updateFullscreenTruckMarker(veh);
  });
  if (state.maps.hitl && Array.isArray(state.pendingArbitrations)) {
    state.pendingArbitrations.forEach((p) => updateHitlTruckMarker(p));
  }
  document.dispatchEvent(new CustomEvent('mapStyleChanged', { detail: { style: normalized } }));
}

export function resetDashMapView() {
  if (typeof window !== 'undefined' && typeof window.isDashMultiSelectionActive === 'function' && window.isDashMultiSelectionActive()) {
    fitMapToActiveDomain();
    return;
  }
  setHighlightDashTruck(null);
  fitMapToActiveDomain();
}

export function resetFullscreenMapView() {
  if (state.maps.fullscreen) state.maps.fullscreen.flyTo([46.6033, 2.20], 6);
  setHighlightFullscreenTruck(null);
  closeFullscreenCard();
}

export function resetHitlMapView(options = {}) {
  const map = state.maps.hitl;
  if (!map) return;
  const opts = (options && typeof options === 'object' && !('target' in options)) ? options : {};
  const hitlView = document.getElementById('view-hitl');
  const stageEl = document.getElementById('hitl-map-stage-box');
  if (hitlView && hitlView.classList.contains('hidden')) {
    map._needsInitialFranceFit = true;
    return;
  }

  const w = stageEl?.clientWidth || hitlView?.clientWidth || 0;
  const h = stageEl?.clientHeight || hitlView?.clientHeight || 0;
  if (w < 60 || h < 60) {
    map._needsInitialFranceFit = true;
    return;
  }

  const forceFit = opts.force !== false || Boolean(map._needsInitialFranceFit);
  if (!forceFit && _isHitlMapFramedOnFrance(map)) {
    return;
  }

  const shouldAnimate = Boolean(opts.animate) && !map._needsInitialFranceFit;
  map._needsInitialFranceFit = false;

  try { map.stop(); } catch (_e) {}
  try { map.invalidateSize({ pan: false, animate: false }); } catch (_e) {}

  if (typeof L !== 'undefined') {
    try {
      map.fitBounds(HITL_FRANCE_BOUNDS, {
        padding: [24, 24],
        maxZoom: 6.5,
        animate: shouldAnimate,
        duration: 0.55
      });
      return;
    } catch (_e) {}
  }

  try {
    map.setView([46.6033, 2.20], 6, { animate: shouldAnimate });
  } catch (_e) {}
}

export function focusTruckOnMap(truckId, eventOverride = null) {
  if (!truckId) return;
  const targetUpper = String(truckId).toUpperCase();
  const realKey = Object.keys(state.FLEET_MAP || {}).find(k => k.toUpperCase() === targetUpper) || truckId;
  const t = state.FLEET_MAP[realKey] || eventOverride;
  if (t && state.maps.main) {
    try { state.maps.main.stop(); } catch (_e) {}
    setHighlightDashTruck(t.id || realKey);
    const payload = eventOverride ? { ...t, ...eventOverride, id: t.id || realKey, truck_id: t.id || realKey } : t;
    document.dispatchEvent(new CustomEvent('truckFocused', { detail: payload }));
  }
}

export function focusTruckOnHitlMap(truckId, skipFlyTo = false) {
  if (!state.maps.hitl) initHitlMap();
  const targetUpper = String(truckId || '').toUpperCase();
  const fleetKey = Object.keys(state.FLEET_MAP || {}).find(k => k.toUpperCase() === targetUpper) || truckId;
  const t = state.pendingArbitrations.find(p => String(p.truck_id || p.id || '').toUpperCase() === targetUpper) || state.FLEET_MAP[fleetKey];
  if (t && state.maps.hitl) {
    try { state.maps.hitl.stop(); } catch (_e) {}
    const lat = Number(t.lat || t.latitude || (state.FLEET_MAP[fleetKey] && state.FLEET_MAP[fleetKey].lat) || 48.8584);
    const lng = Number(t.lng || t.longitude || (state.FLEET_MAP[fleetKey] && state.FLEET_MAP[fleetKey].lng) || 2.2945);
    if (!skipFlyTo) {
      const domainKey = String((state.domainProfile && state.domainProfile.domain_key) || 'FRET').toUpperCase();
      const targetZoom = domainKey === 'CARVISITE' ? 13 : (domainKey === 'TAXITOUR' ? 12 : 10);
      state.maps.hitl.flyTo([lat, lng], targetZoom, { duration: 0.8 });
    }
    setHighlightHitlTruck(t.truck_id || t.id || fleetKey);
    showHitlTruckCard(t);
  }
}

const ICON_TO_DOMAIN_ARCHETYPE = {
  'fa-truck': 'FRET',
  'fa-taxi': 'TAXITOUR',
  'fa-bus': 'CARVISITE',
  'fa-helicopter': 'HELICO',
  'fa-truck-medical': 'MEDICAL',
  'fa-van-shuttle': 'ASCENSEUR',
  'fa-ship': 'MARITIME',
  'fa-truck-moving': 'BTP',
  'fa-bolt': 'ENERGIE',
  'fa-shield-halved': 'SECURITE',
  'fa-truck-fast': 'DERNIERKM',
  'fa-car-burst': 'ASSISTANCE',
  'fa-train': 'INTERSITE'
};

const VALID_DOMAIN_ARCHETYPES = new Set(Object.values(ICON_TO_DOMAIN_ARCHETYPE));

const PREFIX_TO_DOMAIN_ARCHETYPE = [
  ['HELI-', 'HELICO'],
  ['TAXI-', 'TAXITOUR'],
  ['BUS-', 'CARVISITE'],
  ['MED-', 'MEDICAL'],
  ['TECH-', 'ASCENSEUR'],
  ['BOAT-', 'MARITIME'],
  ['BTP-', 'BTP'],
  ['ENR-', 'ENERGIE'],
  ['SEC-', 'SECURITE'],
  ['LKM-', 'DERNIERKM'],
  ['DEP-', 'ASSISTANCE'],
  ['NAV-', 'INTERSITE'],
  ['TRUCK-', 'FRET']
];

export function resolveVehicleSilhouetteArchetype(t = null) {
  const prof = state.domainProfile || {};
  const rawProfIcon = sanitizeIconClass(prof.vehicle_icon, '');
  if (rawProfIcon && ICON_TO_DOMAIN_ARCHETYPE[rawProfIcon]) {
    const mappedByIcon = ICON_TO_DOMAIN_ARCHETYPE[rawProfIcon];
    const explicitDom = String(t?.domain_key || t?.domain || prof.domain_key || '').toUpperCase().trim();
    if (rawProfIcon !== 'fa-truck' || !explicitDom || explicitDom === 'FRET' || !VALID_DOMAIN_ARCHETYPES.has(explicitDom)) {
      return mappedByIcon;
    }
  }
  const domKey = String(t?.domain_key || t?.domain || prof.domain_key || '').toUpperCase().trim();
  if (domKey && VALID_DOMAIN_ARCHETYPES.has(domKey)) {
    return domKey;
  }
  const idUp = String(t?.truck_id || t?.id || '').toUpperCase().trim();
  for (const [pref, arch] of PREFIX_TO_DOMAIN_ARCHETYPE) {
    if (idUp.startsWith(pref)) return arch;
  }
  return (rawProfIcon && ICON_TO_DOMAIN_ARCHETYPE[rawProfIcon]) || 'FRET';
}

const DOMAIN_BRAND_2COLOR_PALETTES = {
  FRET:       { c1: '#10B981', c2: '#F59E0B', lightC1: '#10B981', lightC2: '#D97706' },
  TAXITOUR:   { c1: '#2563EB', c2: '#FBBF24', lightC1: '#2563EB', lightC2: '#D97706' },
  CARVISITE:  { c1: '#06B6D4', c2: '#F59E0B', lightC1: '#0891B2', lightC2: '#D97706' },
  HELICO:     { c1: '#4F46E5', c2: '#38BDF8', lightC1: '#4F46E5', lightC2: '#0284C7' },
  MEDICAL:    { c1: '#F8FAFC', c2: '#E11D48', lightC1: '#0284C7', lightC2: '#E11D48' },
  ASCENSEUR:  { c1: '#3B82F6', c2: '#06B6D4', lightC1: '#2563EB', lightC2: '#0891B2' },
  MARITIME:   { c1: '#0284C7', c2: '#10B981', lightC1: '#0284C7', lightC2: '#059669' },
  BTP:        { c1: '#F59E0B', c2: '#3730A3', lightC1: '#D97706', lightC2: '#3730A3' },
  ENERGIE:    { c1: '#2563EB', c2: '#F59E0B', lightC1: '#2563EB', lightC2: '#D97706' },
  SECURITE:   { c1: '#312E81', c2: '#E11D48', lightC1: '#312E81', lightC2: '#E11D48' },
  DERNIERKM:  { c1: '#10B981', c2: '#FBBF24', lightC1: '#059669', lightC2: '#D97706' },
  ASSISTANCE: { c1: '#E11D48', c2: '#F59E0B', lightC1: '#E11D48', lightC2: '#D97706' },
  INTERSITE:  { c1: '#06B6D4', c2: '#1D4ED8', lightC1: '#0891B2', lightC2: '#1D4ED8' }
};

function _svgDonutWheelPath(cx, cy, rOut = 3.2, rIn = 1.35) {
  return (
    `M ${(cx - rOut).toFixed(2)},${cy.toFixed(2)} ` +
    `a ${rOut.toFixed(2)},${rOut.toFixed(2)} 0 1,0 ${(2 * rOut).toFixed(2)},0 ` +
    `a ${rOut.toFixed(2)},${rOut.toFixed(2)} 0 1,0 ${(-2 * rOut).toFixed(2)},0 Z ` +
    `M ${(cx - rIn).toFixed(2)},${cy.toFixed(2)} ` +
    `a ${rIn.toFixed(2)},${rIn.toFixed(2)} 0 1,1 ${(2 * rIn).toFixed(2)},0 ` +
    `a ${rIn.toFixed(2)},${rIn.toFixed(2)} 0 1,1 ${(-2 * rIn).toFixed(2)},0 Z`
  );
}

const DOMAIN_UI_MONO_ACCENT = {
  FRET:       { dark: '#0284C7', light: '#0284C7' },
  TAXITOUR:   { dark: '#D97706', light: '#D97706' },
  CARVISITE:  { dark: '#4F46E5', light: '#4F46E5' },
  HELICO:     { dark: '#0284C7', light: '#0284C7' },
  MEDICAL:    { dark: '#059669', light: '#059669' },
  ASCENSEUR:  { dark: '#7C3AED', light: '#7C3AED' },
  MARITIME:   { dark: '#2563EB', light: '#2563EB' },
  BTP:        { dark: '#EA580C', light: '#EA580C' },
  ENERGIE:    { dark: '#CA8A04', light: '#CA8A04' },
  SECURITE:   { dark: '#E11D48', light: '#E11D48' },
  DERNIERKM:  { dark: '#0D9488', light: '#0D9488' },
  ASSISTANCE: { dark: '#DC2626', light: '#DC2626' },
  INTERSITE:  { dark: '#6D28D9', light: '#6D28D9' }
};

const DOMAIN_OPTICAL_CENTER = {
  FRET:       { cx: 24.20, cy: 15.93 },
  TAXITOUR:   { cx: 24.53, cy: 15.27 },
  CARVISITE:  { cx: 24.27, cy: 14.87 },
  HELICO:     { cx: 23.60, cy: 14.93 },
  MEDICAL:    { cx: 24.40, cy: 16.13 },
  ASCENSEUR:  { cx: 24.33, cy: 14.80 },
  MARITIME:   { cx: 25.13, cy: 15.33 },
  BTP:        { cx: 24.80, cy: 15.80 },
  ENERGIE:    { cx: 24.27, cy: 14.47 },
  SECURITE:   { cx: 24.40, cy: 16.20 },
  DERNIERKM:  { cx: 24.40, cy: 14.80 },
  ASSISTANCE: { cx: 24.47, cy: 15.53 },
  INTERSITE:  { cx: 24.40, cy: 15.80 }
};

function resolveVehicleCirclePalette(arch, t, {
  colorMode = 'status', // 'status' (cartes GPS) | 'brand-dark' | 'brand-light' | 'on-solid'
  priority = null,
  isCritical = null,
  isAutoAlert = false,
  isSelected = false,
  isLightMap = false
} = {}) {
  if (colorMode === 'on-solid') {
    return {
      circleFill: 'rgba(255, 255, 255, 0.26)',
      iconFill: '#FFFFFF',
      filter: 'none'
    };
  }

  if (colorMode === 'brand-dark' || colorMode === 'brand-light') {
    const mono = DOMAIN_UI_MONO_ACCENT[arch] || DOMAIN_UI_MONO_ACCENT.FRET;
    const bgHex = colorMode === 'brand-light' ? mono.light : mono.dark;
    return {
      circleFill: bgHex,
      iconFill: '#FFFFFF',
      filter: 'none'
    };
  }

  const lightSurface = Boolean(isLightMap || (typeof currentMapStyle === 'string' && !_isDarkHudMapStyle(currentMapStyle)));
  const crit = isCritical !== null
    ? Boolean(isCritical)
    : Boolean(t && (t.status === 'critical' || t.requires_human || t.requires_hitl));
  const prio = Number(priority ?? t?.priority ?? 1) || 1;

  // Code couleur des pastilles rondes sans contour : Rubis (HITL), Indigo (P3), Orange (P2), Vert Émeraude (P1)
  let circleHex = '#059669';
  if (crit) {
    circleHex = '#E11D48';
  } else if (prio >= 3) {
    circleHex = '#4F46E5';
  } else if (prio === 2 || isAutoAlert) {
    circleHex = '#D97706';
  }

  if (isSelected) {
    const glowRgba = crit
      ? 'rgba(244, 63, 94, 0.90)'
      : (lightSurface ? 'rgba(2, 132, 199, 0.82)' : 'rgba(56, 189, 248, 0.92)');
    return {
      circleFill: circleHex,
      iconFill: '#FFFFFF',
      filter: `drop-shadow(0 0 9px ${glowRgba}) drop-shadow(0 3px 6px rgba(0,0,0,0.48))`
    };
  }

  return {
    circleFill: circleHex,
    iconFill: '#FFFFFF',
    filter: lightSurface
      ? 'drop-shadow(0 2px 5px rgba(15,23,42,0.26))'
      : 'drop-shadow(0 3px 6px rgba(0,0,0,0.52))'
  };
}

export function buildDomainVehicleSvgString(t, opts = {}) {
  const arch = opts.archetype || resolveVehicleSilhouetteArchetype(t);
  const pal = resolveVehicleCirclePalette(arch, t, opts);
  const svgW = opts.svgWidth || '100%';
  const svgH = opts.svgHeight || '100%';
  const styleAttr = (opts.forCanvasImage || pal.filter === 'none')
    ? ' style="overflow:visible;"'
    : ` style="overflow:visible;filter:${pal.filter};"`;

  let p1 = '';
  let p2 = '';

  switch (arch) {
    case 'TAXITOUR':
      p1 = 'M 4.0,18.2 C 4.0,15.8 5.8,14.4 8.6,14.0 C 10.8,9.8 14.4,8.0 19.6,8.0 H 27.6 C 32.8,8.0 36.2,10.6 38.6,14.0 C 42.8,14.5 45.2,16.4 45.2,19.2 C 45.2,20.9 44.0,22.0 42.2,22.0 H 41.0 A 5.0,5.0 0 0,0 31.0,22.0 H 19.4 A 5.0,5.0 0 0,0 9.4,22.0 H 6.8 C 5.0,22.0 4.0,20.4 4.0,18.2 Z M 13.0,14.2 C 14.2,11.4 16.4,10.2 19.6,10.2 H 21.4 A 1.0,1.0 0 0,1 22.4,11.2 V 13.8 A 1.0,1.0 0 0,1 21.4,14.8 H 13.6 C 12.9,14.8 12.7,14.6 13.0,14.2 Z M 24.4,11.2 A 1.0,1.0 0 0,1 25.4,10.2 H 27.8 C 31.2,10.2 33.8,11.6 35.4,14.1 C 35.7,14.6 35.4,14.8 34.7,14.8 H 25.4 A 1.0,1.0 0 0,1 24.4,13.8 Z M 41.6,17.6 a 1.2,1.2 0 1,0 2.4,0 a 1.2,1.2 0 1,0 -2.4,0 Z M 24.85,16.6 H 26.75 A 0.65,0.65 0 0,1 27.4,17.25 V 17.25 A 0.65,0.65 0 0,1 26.75,17.9 H 24.85 A 0.65,0.65 0 0,1 24.2,17.25 V 17.25 A 0.65,0.65 0 0,1 24.85,16.6 Z';
      p2 = 'M 21.05,4.1 H 26.15 A 1.45,1.45 0 0,1 27.6,5.55 V 6.1 A 0.9,0.9 0 0,1 26.7,7 H 20.5 A 0.9,0.9 0 0,1 19.6,6.1 V 5.55 A 1.45,1.45 0 0,1 21.05,4.1 Z M 10.6,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 12.85,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 32.2,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 34.45,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'CARVISITE':
      p1 = 'M 9.6,6.2 H 37.6 A 7.6,7.6 0 0,1 45.2,13.8 V 19 A 3,3 0 0,1 42.2,22 H 40.4 A 5,5 0 0,0 30.4,22 H 19.2 A 5,5 0 0,0 9.2,22 H 7.6 A 4.2,4.2 0 0,1 3.4,17.8 V 12.4 A 6.2,6.2 0 0,1 9.6,6.2 Z M 9.3,9.2 H 11.5 A 1.9,1.9 0 0,1 13.4,11.1 V 12.8 A 1.9,1.9 0 0,1 11.5,14.7 H 9.3 A 1.9,1.9 0 0,1 7.4,12.8 V 11.1 A 1.9,1.9 0 0,1 9.3,9.2 Z M 17.1,9.2 H 19.3 A 1.9,1.9 0 0,1 21.2,11.1 V 12.8 A 1.9,1.9 0 0,1 19.3,14.7 H 17.1 A 1.9,1.9 0 0,1 15.2,12.8 V 11.1 A 1.9,1.9 0 0,1 17.1,9.2 Z M 24.9,9.2 H 27.1 A 1.9,1.9 0 0,1 29,11.1 V 12.8 A 1.9,1.9 0 0,1 27.1,14.7 H 24.9 A 1.9,1.9 0 0,1 23,12.8 V 11.1 A 1.9,1.9 0 0,1 24.9,9.2 Z M 32.7,9.2 H 38.3 A 3.1,3.1 0 0,1 41.4,12.3 V 13.6 A 1.8,1.8 0 0,1 39.6,15.4 H 32.7 A 1.9,1.9 0 0,1 30.8,13.5 V 11.1 A 1.9,1.9 0 0,1 32.7,9.2 Z M 41.45,18.2 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z';
      p2 = 'M 14.45,3.3 H 26.05 A 0.95,0.95 0 0,1 27,4.25 V 4.25 A 0.95,0.95 0 0,1 26.05,5.2 H 14.45 A 0.95,0.95 0 0,1 13.5,4.25 V 4.25 A 0.95,0.95 0 0,1 14.45,3.3 Z M 10.4,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 12.65,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 31.6,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 33.85,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'HELICO':
      p1 = 'M 9.67,13.5 H 18.2 C 20.0,10.0 24.0,8.6 29.4,8.6 H 32.0 C 39.2,8.6 44.4,12.6 44.4,16.8 C 44.4,20.0 41.2,21.8 35.8,21.8 H 27.6 C 23.0,21.8 19.8,20.0 18.4,17.1 H 9.67 A 3.6,3.6 0 1,1 9.67,13.5 Z M 5.05,15.2 a 1.45,1.45 0 1,0 2.9,0 a 1.45,1.45 0 1,0 -2.9,0 Z M 31.2,10.8 H 33.0 C 37.8,10.8 41.4,13.2 41.8,16.0 C 41.9,16.7 41.4,17.2 40.5,17.2 H 31.2 A 1.5,1.5 0 0,1 29.7,15.7 V 12.3 A 1.5,1.5 0 0,1 31.2,10.8 Z M 24.8,11.8 H 25.6 A 2.2,2.2 0 0,1 27.8,14 V 14.4 A 2.2,2.2 0 0,1 25.6,16.6 H 24.8 A 2.2,2.2 0 0,1 22.6,14.4 V 14 A 2.2,2.2 0 0,1 24.8,11.8 Z';
      p2 = 'M 15.25,3.5 H 42.25 A 1.25,1.25 0 0,1 43.5,4.75 A 1.25,1.25 0 0,1 42.25,6.0 H 30.5 V 6.7 A 1.1,1.1 0 0,1 29.4,7.8 H 28.2 A 1.1,1.1 0 0,1 27.1,6.7 V 6.0 H 15.25 A 1.25,1.25 0 0,1 14.0,4.75 A 1.25,1.25 0 0,1 15.25,3.5 Z M 20.5,24.6 H 24.4 L 25.2,22.9 H 27.4 L 26.6,24.6 H 34.4 L 33.6,22.9 H 35.8 L 36.6,24.6 H 40.0 C 41.3,24.6 42.1,24.0 42.6,23.2 A 1.0,1.0 0 0,1 44.3,24.2 C 43.4,25.8 41.9,26.6 39.8,26.6 H 20.5 A 1.0,1.0 0 0,1 20.5,24.6 Z';
      break;

    case 'MEDICAL':
      p1 = 'M 9.2,6.2 H 26.8 C 29.0,6.2 30.2,7.5 30.8,9.4 H 35.6 C 39.6,9.4 42.8,12.2 44.5,16.2 C 45.4,18.2 45.3,20.4 43.6,22.0 H 41.6 A 5.0,5.0 0 0,0 31.6,22.0 H 19.8 A 5.0,5.0 0 0,0 9.8,22.0 H 7.6 A 3.8,3.8 0 0,1 3.8,18.2 V 11.6 A 5.4,5.4 0 0,1 9.2,6.2 Z M 16.35,9.2 H 18.05 A 0.85,0.85 0 0,1 18.9,10.05 V 12 H 20.85 A 0.85,0.85 0 0,1 21.7,12.85 V 14.55 A 0.85,0.85 0 0,1 20.85,15.4 H 18.9 V 17.35 A 0.85,0.85 0 0,1 18.05,18.2 H 16.35 A 0.85,0.85 0 0,1 15.5,17.35 V 15.4 H 13.55 A 0.85,0.85 0 0,1 12.7,14.55 V 12.85 A 0.85,0.85 0 0,1 13.55,12 H 15.5 V 10.05 A 0.85,0.85 0 0,1 16.35,9.2 Z M 32.0,11.6 H 35.8 C 38.2,11.6 40.2,13.2 41.1,15.4 C 41.4,16.2 40.9,16.8 40.0,16.8 H 32.0 A 1.3,1.3 0 0,1 30.7,15.5 V 12.9 A 1.3,1.3 0 0,1 32.0,11.6 Z M 41.75,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z';
      p2 = 'M 33.1,5.8 H 36.1 A 1.3,1.3 0 0,1 37.4,7.1 V 7.6 A 0.8,0.8 0 0,1 36.6,8.4 H 32.6 A 0.8,0.8 0 0,1 31.8,7.6 V 7.1 A 1.3,1.3 0 0,1 33.1,5.8 Z M 11,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.25,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 32.8,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 35.05,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'ASCENSEUR':
      p1 = 'M 9.0,8.8 H 35.0 C 39.2,8.8 42.6,11.6 44.4,15.8 C 45.3,18.0 45.2,20.4 43.5,22.0 H 41.4 A 5.0,5.0 0 0,0 31.4,22.0 H 19.6 A 5.0,5.0 0 0,0 9.6,22.0 H 7.6 A 3.8,3.8 0 0,1 3.8,18.2 V 14.0 A 5.2,5.2 0 0,1 9.0,8.8 Z M 10.6,12.2 H 23.4 A 2.2,2.2 0 0,1 25.6,14.4 V 14.4 A 2.2,2.2 0 0,1 23.4,16.6 H 10.6 A 2.2,2.2 0 0,1 8.4,14.4 V 14.4 A 2.2,2.2 0 0,1 10.6,12.2 Z M 30.8,11.2 H 35.4 C 38.0,11.2 40.0,12.8 41.0,15.2 C 41.3,16.0 40.8,16.6 39.9,16.6 H 30.8 A 1.3,1.3 0 0,1 29.5,15.3 V 12.5 A 1.3,1.3 0 0,1 30.8,11.2 Z M 41.65,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z';
      p2 = 'M 9.6,3.2 H 31.4 A 2,2 0 0,1 33.4,5.2 V 5.6 A 2,2 0 0,1 31.4,7.6 H 9.6 A 2,2 0 0,1 7.6,5.6 V 5.2 A 2,2 0 0,1 9.6,3.2 Z M 11.65,4.3 H 14.75 A 0.85,0.85 0 0,1 15.6,5.15 V 5.65 A 0.85,0.85 0 0,1 14.75,6.5 H 11.65 A 0.85,0.85 0 0,1 10.8,5.65 V 5.15 A 0.85,0.85 0 0,1 11.65,4.3 Z M 18.95,4.3 H 22.05 A 0.85,0.85 0 0,1 22.9,5.15 V 5.65 A 0.85,0.85 0 0,1 22.05,6.5 H 18.95 A 0.85,0.85 0 0,1 18.1,5.65 V 5.15 A 0.85,0.85 0 0,1 18.95,4.3 Z M 26.25,4.3 H 29.35 A 0.85,0.85 0 0,1 30.2,5.15 V 5.65 A 0.85,0.85 0 0,1 29.35,6.5 H 26.25 A 0.85,0.85 0 0,1 25.4,5.65 V 5.15 A 0.85,0.85 0 0,1 26.25,4.3 Z M 10.8,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.05,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 32.6,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 34.85,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'MARITIME':
      p1 = 'M 5.4,15.6 H 32.0 L 43.2,14.2 C 45.2,14.0 46.2,15.4 45.4,17.2 L 42.4,21.6 C 41.2,23.2 39.2,24.0 36.8,24.0 H 11.4 C 8.2,24.0 6.0,22.0 5.0,18.4 C 4.5,16.8 4.6,15.6 5.4,15.6 Z M 11.95,19.4 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 19.95,19.4 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 27.95,19.4 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 5.2,26.3 C 8.5,24.9 12.0,24.9 15.5,26.1 C 19.0,27.3 22.5,27.3 26.0,26.1 C 29.5,24.9 33.0,24.9 36.5,26.1 C 39.5,27.1 41.8,26.9 43.4,26.1 A 1.0,1.0 0 0,1 44.2,27.9 C 42.0,28.9 39.0,29.0 35.8,27.9 C 32.8,26.9 29.8,26.9 26.7,27.9 C 23.0,29.1 18.6,29.1 14.8,27.9 C 11.8,26.9 8.8,26.9 6.0,28.1 A 1.0,1.0 0 0,1 5.2,26.3 Z';
      p2 = 'M 15.1,8.6 H 29.9 A 2.9,2.9 0 0,1 32.8,11.5 V 13.2 A 1.2,1.2 0 0,1 31.6,14.4 H 13.4 A 1.2,1.2 0 0,1 12.2,13.2 V 11.5 A 2.9,2.9 0 0,1 15.1,8.6 Z M 16.3,10.4 H 19.3 A 1.3,1.3 0 0,1 20.6,11.7 V 11.7 A 1.3,1.3 0 0,1 19.3,13 H 16.3 A 1.3,1.3 0 0,1 15,11.7 V 11.7 A 1.3,1.3 0 0,1 16.3,10.4 Z M 23.9,10.4 H 28.5 A 1.3,1.3 0 0,1 29.8,11.7 V 11.7 A 1.3,1.3 0 0,1 28.5,13 H 23.9 A 1.3,1.3 0 0,1 22.6,11.7 V 11.7 A 1.3,1.3 0 0,1 23.9,10.4 Z M 17.6,3.8 H 18.8 A 1.8,1.8 0 0,1 20.6,5.6 V 5.7 A 1.8,1.8 0 0,1 18.8,7.5 H 17.6 A 1.8,1.8 0 0,1 15.8,5.7 V 5.6 A 1.8,1.8 0 0,1 17.6,3.8 Z M 10.95,3.5 a 1.45,1.45 0 1,0 2.9,0 a 1.45,1.45 0 1,0 -2.9,0 Z';
      break;

    case 'BTP':
      p1 = 'M 11.2,5.6 H 22.8 C 27.6,5.6 30.6,9.2 30.2,13.4 C 29.8,17.0 26.8,18.8 22.2,18.8 H 10.8 C 6.6,18.8 4.0,16.0 4.4,12.0 C 4.8,8.2 7.4,5.6 11.2,5.6 Z M 11.19,15.04 L 14.43,8.39 A 1.1,1.1 -64 0,1 16.41,9.36 L 13.17,16.01 A 1.1,1.1 -64 0,1 11.19,15.04 Z M 18.39,15.04 L 21.63,8.39 A 1.1,1.1 -64 0,1 23.61,9.36 L 20.37,16.01 A 1.1,1.1 -64 0,1 18.39,15.04 Z';
      p2 = 'M 5.4,20.0 H 30.4 V 12.2 A 2.6,2.6 0 0,1 33.0,9.6 H 37.2 C 40.8,9.6 43.6,12.2 45.0,16.0 C 45.8,18.0 45.6,20.4 44.0,22.0 H 42.8 A 4.4,4.4 0 0,0 34.0,22.0 H 25.0 A 4.4,4.4 0 0,0 16.2,22.0 H 15.2 A 4.4,4.4 0 0,0 6.4,22.0 H 5.4 A 1.2,1.2 0 0,1 4.2,20.8 C 4.2,20.3 4.7,20.0 5.4,20.0 Z M 33.2,11.6 H 36.8 C 39.2,11.6 41.0,13.1 41.8,15.3 C 42.1,16.0 41.6,16.6 40.8,16.6 H 33.2 A 1.2,1.2 0 0,1 32.0,15.4 V 12.8 A 1.2,1.2 0 0,1 33.2,11.6 Z M 42.1,18.8 a 1.1,1.1 0 1,0 2.2,0 a 1.1,1.1 0 1,0 -2.2,0 Z M 34.4,6.6 H 36.8 A 1,1 0 0,1 37.8,7.6 V 7.6 A 1,1 0 0,1 36.8,8.6 H 34.4 A 1,1 0 0,1 33.4,7.6 V 7.6 A 1,1 0 0,1 34.4,6.6 Z M 7.5,22.8 a 3.3,3.3 0 1,0 6.6,0 a 3.3,3.3 0 1,0 -6.6,0 Z M 9.45,22.8 a 1.35,1.35 0 1,0 2.7,0 a 1.35,1.35 0 1,0 -2.7,0 Z M 17.3,22.8 a 3.3,3.3 0 1,0 6.6,0 a 3.3,3.3 0 1,0 -6.6,0 Z M 19.25,22.8 a 1.35,1.35 0 1,0 2.7,0 a 1.35,1.35 0 1,0 -2.7,0 Z M 35.1,22.8 a 3.3,3.3 0 1,0 6.6,0 a 3.3,3.3 0 1,0 -6.6,0 Z M 37.05,22.8 a 1.35,1.35 0 1,0 2.7,0 a 1.35,1.35 0 1,0 -2.7,0 Z';
      break;

    case 'ENERGIE':
      p1 = 'M 8.6,8.4 H 23.6 A 4.4,4.4 0 0,1 28,12.8 V 19.8 A 2.2,2.2 0 0,1 25.8,22 H 20.2 A 5,5 0 0,0 10.2,22 H 7.6 A 4,4 0 0,1 3.6,18 V 13.4 A 5,5 0 0,1 8.6,8.4 Z M 18.2,9.8 L 12.0,15.5 H 15.8 L 14.2,20.2 L 21.0,14.1 H 17.2 Z M 24.7,2.5 H 27.2 A 1.4,1.4 0 0,1 28.6,3.9 V 4.7 A 2.1,2.1 0 0,1 26.5,6.8 H 25.4 A 2.1,2.1 0 0,1 23.3,4.7 V 3.9 A 1.4,1.4 0 0,1 24.7,2.5 Z M 11.4,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.65,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      p2 = 'M 8.45,5.54 L 20.79,3.59 A 1.15,1.15 -9 0,1 21.15,5.86 L 8.81,7.81 A 1.15,1.15 -9 0,1 8.45,5.54 Z M 29.6,12.8 A 3,3 0 0,1 32.6,9.8 H 36.46 C 40.26,9.8 42.6,12.6 44.5,16.3 C 45.5,18.2 45.4,20.4 43.4,22 H 42.15 A 4.95,4.95 0 0,0 32.25,22 H 31.6 A 2,2 0 0,1 29.6,20 Z M 33.2,11.9 H 36.46 C 38.46,11.9 42.2,13.5 42.6,15.4 C 42.8,16.2 42.2,16.5 41.3,16.5 H 33.2 A 1.3,1.3 0 0,1 31.9,15.2 V 13.2 A 1.3,1.3 0 0,1 33.2,11.9 Z M 41.85,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z M 33.8,6.8 H 36.6 A 1,1 0 0,1 37.6,7.8 V 7.8 A 1,1 0 0,1 36.6,8.8 H 33.8 A 1,1 0 0,1 32.8,7.8 V 7.8 A 1,1 0 0,1 33.8,6.8 Z M 33.4,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 35.65,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'SECURITE':
      p1 = 'M 9.2,6.2 H 24.2 A 4.4,4.4 0 0,1 28.6,10.6 V 19.8 A 2.2,2.2 0 0,1 26.4,22 H 20.45 A 5.05,5.05 0 0,0 10.35,22 H 7.6 A 4,4 0 0,1 3.6,18 V 11.8 A 5.6,5.6 0 0,1 9.2,6.2 Z M 16.4,9.4 L 20.8,11.0 C 21.3,11.2 21.6,11.6 21.6,12.2 V 14.4 C 21.6,16.8 19.4,18.6 16.4,19.6 C 13.4,18.6 11.2,16.8 11.2,14.4 V 12.2 C 11.2,11.6 11.5,11.2 12.0,11.0 Z M 11.55,22.8 a 3.85,3.85 0 1,0 7.7,0 a 3.85,3.85 0 1,0 -7.7,0 Z M 13.85,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      p2 = 'M 30.2,12.2 A 3,3 0 0,1 33.2,9.2 H 36.89 C 40.69,9.2 42.8,12 44.7,15.7 C 45.7,17.6 45.6,20.4 43.6,22 H 42.35 A 4.95,4.95 0 0,0 32.45,22 H 32.2 A 2,2 0 0,1 30.2,20 Z M 33.9,11.6 H 39.3 A 1.9,1.9 0 0,1 41.2,13.5 V 14 A 1.4,1.4 0 0,1 39.8,15.4 H 33.9 A 1.5,1.5 0 0,1 32.4,13.9 V 13.1 A 1.5,1.5 0 0,1 33.9,11.6 Z M 42.05,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z M 34.4,5.8 H 37 A 1.2,1.2 0 0,1 38.2,7 V 7.5 A 0.7,0.7 0 0,1 37.5,8.2 H 33.9 A 0.7,0.7 0 0,1 33.2,7.5 V 7 A 1.2,1.2 0 0,1 34.4,5.8 Z M 33.55,22.8 a 3.85,3.85 0 1,0 7.7,0 a 3.85,3.85 0 1,0 -7.7,0 Z M 35.85,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'DERNIERKM':
      p1 = 'M 10.6,6.0 H 31.8 C 37.8,6.0 42.6,9.8 44.6,15.4 C 45.5,17.8 45.3,20.4 43.4,22.0 H 41.0 A 5.0,5.0 0 0,0 31.0,22.0 H 19.6 A 5.0,5.0 0 0,0 9.6,22.0 H 7.8 A 4.0,4.0 0 0,1 3.8,18.0 V 12.8 A 6.8,6.8 0 0,1 10.6,6.0 Z M 11.3,10.2 H 17.9 A 2.3,2.3 0 0,1 20.2,12.5 V 15.1 A 2.3,2.3 0 0,1 17.9,17.4 H 11.3 A 2.3,2.3 0 0,1 9,15.1 V 12.5 A 2.3,2.3 0 0,1 11.3,10.2 Z M 24.7,9.6 H 25.5 A 2.3,2.3 0 0,1 27.8,11.9 V 15.1 A 2.3,2.3 0 0,1 25.5,17.4 H 24.7 A 2.3,2.3 0 0,1 22.4,15.1 V 11.9 A 2.3,2.3 0 0,1 24.7,9.6 Z M 30.2,8.8 H 33.4 C 37.4,8.8 40.6,11.4 42.0,15.0 C 42.3,15.8 41.8,16.4 40.8,16.4 H 30.2 A 1.4,1.4 0 0,1 28.8,15.0 V 10.2 A 1.4,1.4 0 0,1 30.2,8.8 Z M 41.6,18.6 a 1.2,1.2 0 1,0 2.4,0 a 1.2,1.2 0 1,0 -2.4,0 Z';
      p2 = 'M 14.3,10 H 14.9 A 0.9,0.9 0 0,1 15.8,10.9 V 12.1 A 0.9,0.9 0 0,1 14.9,13 H 14.3 A 0.9,0.9 0 0,1 13.4,12.1 V 10.9 A 0.9,0.9 0 0,1 14.3,10 Z M 25.95,3.2 H 31.65 A 0.95,0.95 0 0,1 32.6,4.15 V 4.15 A 0.95,0.95 0 0,1 31.65,5.1 H 25.95 A 0.95,0.95 0 0,1 25,4.15 V 4.15 A 0.95,0.95 0 0,1 25.95,3.2 Z M 10.8,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.05,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z M 32.2,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 34.45,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'ASSISTANCE':
      p1 = 'M 6.8,16 H 25.6 A 2,2 0 0,1 27.6,18 V 20 A 2,2 0 0,1 25.6,22 H 20 A 5,5 0 0,0 10,22 H 7 A 3,3 0 0,1 4,19 V 18.8 A 2.8,2.8 0 0,1 6.8,16 Z M 13.23,4.92 L 24.76,12.13 A 1.5,1.5 32 0,1 23.17,14.68 L 11.64,7.47 A 1.5,1.5 32 0,1 13.23,4.92 Z M 10.2,9.7 A 1.0,1.0 0 0,1 12.2,9.7 V 11.8 A 3.0,3.0 0 0,1 6.2,11.8 A 1.0,1.0 0 0,1 8.2,11.8 A 1.0,1.0 0 0,0 10.2,11.8 Z M 11.2,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.45,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      p2 = 'M 29.2,12.6 A 3,3 0 0,1 32.2,9.6 H 36.24 C 40.04,9.6 42.6,12.4 44.5,16.1 C 45.5,18 45.4,20.4 43.4,22 H 42 A 5,5 0 0,0 32,22 H 31.2 A 2,2 0 0,1 29.2,20 Z M 32.8,11.7 H 36.24 C 38.24,11.7 42.2,13.3 42.6,15.2 C 42.8,16 42.2,16.3 41.3,16.3 H 32.8 A 1.3,1.3 0 0,1 31.5,15 V 13 A 1.3,1.3 0 0,1 32.8,11.7 Z M 41.85,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z M 33.8,6.2 H 36.4 A 1.2,1.2 0 0,1 37.6,7.4 V 7.9 A 0.7,0.7 0 0,1 36.9,8.6 H 33.3 A 0.7,0.7 0 0,1 32.6,7.9 V 7.4 A 1.2,1.2 0 0,1 33.8,6.2 Z M 33.2,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 35.45,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;

    case 'INTERSITE':
      p1 = 'M 9.6,7.6 H 31.8 C 38.6,7.6 45.4,12.0 45.4,17.2 C 45.4,19.8 43.4,21.2 40.2,21.2 H 8.4 A 4.4,4.4 0 0,1 4.0,16.8 V 13.2 A 5.6,5.6 0 0,1 9.6,7.6 Z M 9.9,10.8 H 11.3 A 2.1,2.1 0 0,1 13.4,12.9 V 13.5 A 2.1,2.1 0 0,1 11.3,15.6 H 9.9 A 2.1,2.1 0 0,1 7.8,13.5 V 12.9 A 2.1,2.1 0 0,1 9.9,10.8 Z M 17.5,10.8 H 18.9 A 2.1,2.1 0 0,1 21,12.9 V 13.5 A 2.1,2.1 0 0,1 18.9,15.6 H 17.5 A 2.1,2.1 0 0,1 15.4,13.5 V 12.9 A 2.1,2.1 0 0,1 17.5,10.8 Z M 25.1,10.8 H 26.5 A 2.1,2.1 0 0,1 28.6,12.9 V 13.5 A 2.1,2.1 0 0,1 26.5,15.6 H 25.1 A 2.1,2.1 0 0,1 23,13.5 V 12.9 A 2.1,2.1 0 0,1 25.1,10.8 Z M 30.8,10.8 H 33.4 C 37.4,10.8 40.8,13.0 41.8,15.2 C 42.1,15.9 41.6,16.4 40.7,16.4 H 30.8 A 1.4,1.4 0 0,1 29.4,15.0 V 12.2 A 1.4,1.4 0 0,1 30.8,10.8 Z M 41.7,18.4 a 1.1,1.1 0 1,0 2.2,0 a 1.1,1.1 0 1,0 -2.2,0 Z';
      p2 = 'M 15.5,4.5 H 22.5 A 1,1 0 0,1 23.5,5.5 V 5.5 A 1,1 0 0,1 22.5,6.5 H 15.5 A 1,1 0 0,1 14.5,5.5 V 5.5 A 1,1 0 0,1 15.5,4.5 Z M 10.6,22.3 H 17.2 A 1,1 0 0,1 18.2,23.3 V 23.3 A 1,1 0 0,1 17.2,24.3 H 10.6 A 1,1 0 0,1 9.6,23.3 V 23.3 A 1,1 0 0,1 10.6,22.3 Z M 29.4,22.3 H 36 A 1,1 0 0,1 37,23.3 V 23.3 A 1,1 0 0,1 36,24.3 H 29.4 A 1,1 0 0,1 28.4,23.3 V 23.3 A 1,1 0 0,1 29.4,22.3 Z M 4.55,25.3 H 44.25 A 0.95,0.95 0 0,1 45.2,26.25 V 26.25 A 0.95,0.95 0 0,1 44.25,27.2 H 4.55 A 0.95,0.95 0 0,1 3.6,26.25 V 26.25 A 0.95,0.95 0 0,1 4.55,25.3 Z';
      break;

    case 'FRET':
    default:
      p1 = 'M 9.2,5.4 H 22.6 A 4.8,4.8 0 0,1 27.4,10.2 V 19.8 A 2.2,2.2 0 0,1 25.2,22 H 20.25 A 5.05,5.05 0 0,0 10.15,22 H 7.6 A 4.2,4.2 0 0,1 3.4,17.8 V 11.2 A 5.8,5.8 0 0,1 9.2,5.4 Z M 9.5,9.6 H 21.3 A 1.5,1.5 0 0,1 22.8,11.1 V 11.1 A 1.5,1.5 0 0,1 21.3,12.6 H 9.5 A 1.5,1.5 0 0,1 8,11.1 V 11.1 A 1.5,1.5 0 0,1 9.5,9.6 Z M 9.3,14.2 H 16.9 A 1.3,1.3 0 0,1 18.2,15.5 V 15.5 A 1.3,1.3 0 0,1 16.9,16.8 H 9.3 A 1.3,1.3 0 0,1 8,15.5 V 15.5 A 1.3,1.3 0 0,1 9.3,14.2 Z M 11.4,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 13.65,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      p2 = 'M 29,12.6 A 3,3 0 0,1 32,9.6 H 36.13 C 39.93,9.6 42.6,12.4 44.5,16.1 C 45.5,18 45.4,20.4 43.4,22 H 42 A 5,5 0 0,0 32,22 H 31 A 2,2 0 0,1 29,20 Z M 32.6,11.7 H 36.13 C 38.13,11.7 42.2,13.3 42.6,15.2 C 42.8,16 42.2,16.3 41.3,16.3 H 32.6 A 1.3,1.3 0 0,1 31.3,15 V 13 A 1.3,1.3 0 0,1 32.6,11.7 Z M 41.85,18.8 a 1.15,1.15 0 1,0 2.3,0 a 1.15,1.15 0 1,0 -2.3,0 Z M 33.2,22.8 a 3.8,3.8 0 1,0 7.6,0 a 3.8,3.8 0 1,0 -7.6,0 Z M 35.45,22.8 a 1.55,1.55 0 1,0 3.1,0 a 1.55,1.55 0 1,0 -3.1,0 Z';
      break;
  }

  if (opts.bareSilhouette) {
    const bareColor = opts.bareFill || pal.circleFill;
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 30" width="${svgW}" height="${svgH}"${styleAttr} aria-hidden="true"><path fill="${bareColor}" fill-rule="evenodd" d="${p1}"/><path fill="${bareColor}" fill-rule="evenodd" d="${p2}"/></svg>`;
  }

  const optCenter = DOMAIN_OPTICAL_CENTER[arch] || DOMAIN_OPTICAL_CENTER.FRET;
  const vehScale = 0.92;
  const tx = (32 - optCenter.cx * vehScale).toFixed(2);
  const ty = (32 - optCenter.cy * vehScale).toFixed(2);

  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64" width="${svgW}" height="${svgH}"${styleAttr} aria-hidden="true"><circle cx="32" cy="32" r="30" fill="${pal.circleFill}"/><g transform="translate(${tx},${ty}) scale(${vehScale})"><path fill="${pal.iconFill}" fill-rule="evenodd" d="${p1}"/><path fill="${pal.iconFill}" fill-rule="evenodd" d="${p2}"/></g></svg>`;
}

if (typeof window !== 'undefined') {
  window.buildDomainVehicleSvgString = buildDomainVehicleSvgString;
  window.resolveVehicleSilhouetteArchetype = resolveVehicleSilhouetteArchetype;
  window.ICON_TO_DOMAIN_ARCHETYPE = ICON_TO_DOMAIN_ARCHETYPE;
}

// ============================================================================
// MOTEUR HAUTE VOLUMÉTRIE « OPTION 2 COMPLÈTE » (10 à 10 000+ VÉHICULES)
// 1. Viewport Culling : seuls les marqueurs visibles à l'écran sont montés dans le DOM Leaflet
// 2. Clustering « Alert-First » : les urgences (HITL / Auto / Sélection) restent toujours détachées au 1er plan ;
//    seuls les véhicules nominaux trop denses fusionnent en capsules verre fumé sans bordure
// 3. Grille spatiale 2D d'anti-collision des étiquettes (équivalent allowOverlap: false + révélation au survol)
// ============================================================================
const _nominalClusterLayerGroups = { main: null, fullscreen: null };
const _nominalClusterMarkersPool = { main: new Map(), fullscreen: new Map() };
const _smartDensityRafByMap = { main: null, fullscreen: null, hitl: null };
const _smartMapBoundSet = new WeakSet();

function _clearNominalClustersForMap(mapKey) {
  const pool = _nominalClusterMarkersPool[mapKey];
  const lg = _nominalClusterLayerGroups[mapKey];
  if (lg) {
    try { lg.clearLayers(); } catch (_e) {}
  }
  if (pool) {
    pool.forEach((mk) => {
      try { mk.remove(); } catch (_e) {}
    });
    pool.clear();
  }
}

export function getActiveNominalClustersSnapshot(mapKey = 'main') {
  const pool = _nominalClusterMarkersPool[mapKey];
  const map = state.maps && state.maps[mapKey];
  if (!pool || !map) return [];
  const list = [];
  pool.forEach((mk) => {
    if (mk && mk.__tcClusterMeta && (_nominalClusterLayerGroups[mapKey]?.hasLayer(mk) || map.hasLayer(mk))) {
      list.push({
        latLng: mk.getLatLng(),
        count: mk.__tcClusterMeta.count,
        sampleIds: mk.__tcClusterMeta.sampleIds,
        archetype: mk.__tcClusterMeta.archetype
      });
    }
  });
  return list;
}

function _bindSmartMapDensityEvents(mapKey, mapInstance) {
  if (!mapInstance || _smartMapBoundSet.has(mapInstance)) return;
  _smartMapBoundSet.add(mapInstance);
  mapInstance.on('moveend zoomend viewreset resize', () => {
    scheduleSmartMapDensitySync(mapKey);
  });
}

export function scheduleSmartMapDensitySync(mapKey = 'main') {
  if (!['main', 'fullscreen', 'hitl'].includes(mapKey)) return;
  if (_smartDensityRafByMap[mapKey]) return;
  _smartDensityRafByMap[mapKey] = requestAnimationFrame(() => {
    _smartDensityRafByMap[mapKey] = null;
    syncSmartMapDensity(mapKey);
  });
}

function _isTruckActivelyAlerting(t, pendingUpperSet, fsProtectedSet = null) {
  if (!t) return { isCritical: false, isAutoAlert: false };
  const idUp = String(t.truck_id || t.id || '').toUpperCase().trim();
  const isCritical =
    t.status === 'critical' ||
    Boolean(t.requires_human) ||
    Boolean(t.requires_hitl) ||
    Boolean(pendingUpperSet && pendingUpperSet.has(idUp));
  if (isCritical) {
    return { isCritical: true, isAutoAlert: false };
  }
  const delayMin = Number(t.delay ?? t.delay_minutes) || 0;
  const commentClean = String(t.comment || '').trim();
  const hasNonNom = Boolean(commentClean) && !/^(?:ras|nominal|trafic\s+nominal|aucun|en\s+transit|-+)$/i.test(commentClean);
  const isAutoAlert =
    (!t.human_closed && Number(t.priority) >= 2 && (delayMin >= 15 || (delayMin > 0 && hasNonNom))) ||
    Boolean(fsProtectedSet && fsProtectedSet.has(idUp));
  return { isCritical: false, isAutoAlert };
}

function _computeAdaptiveClusterCellPx(zoom, totalActiveFleet, inViewNominalCount) {
  if (zoom >= 13) return 0; // Au niveau rue / quartier, tous les véhicules sont dégroupés individuellement
  if (totalActiveFleet <= 100 && inViewNominalCount <= 80) {
    // Sur une flotte standard (ex. 30 véhicules Fret / CarVisite / TaxiTour), conserver chaque véhicule individuel visible :
    // l'anti-collision spatiale s'occupe seule d'éviter tout chevauchement des noms.
    return 0;
  }
  if (inViewNominalCount <= 250) {
    return zoom >= 10 ? 34 : 44;
  }
  if (inViewNominalCount <= 900) {
    return zoom >= 10 ? 44 : 54;
  }
  return zoom >= 10 ? 52 : 62;
}

function _applySavedFullscreenDomState(id, mk) {
  if (!mk) return;
  if (typeof window !== 'undefined' && typeof window.__tcBindFsPopoverClick === 'function') {
    window.__tcBindFsPopoverClick(id, mk);
  }
  const el = typeof mk.getElement === 'function' ? mk.getElement() : null;
  if (!el) return;
  const op = typeof mk.__tcFsDesiredOpacity === 'number' ? mk.__tcFsDesiredOpacity : 0.80;
  el.style.opacity = String(op);
  const flags = mk.__tcFsClassFlags;
  if (flags) {
    el.classList.toggle('tc-fs-marker-dimmed', Boolean(flags.dimmed));
    el.classList.toggle('tc-fs-marker-secondary-alert', Boolean(flags.secondary));
    el.classList.toggle('tc-fs-marker-alert', Boolean(flags.alert));
    el.classList.toggle('tc-fs-marker-has-halo-label', Boolean(flags.hasHaloLabel));
    el.classList.toggle('tc-fs-p2-pin-fixed', Boolean(flags.p2PinFixed));
  }
}

class _ScreenSpatialGrid {
  constructor(cellSize = 64) {
    this.cellSize = cellSize;
    this.buckets = new Map();
  }
  _range(box) {
    const cs = this.cellSize;
    return {
      cx0: Math.floor(box.x0 / cs),
      cx1: Math.floor(box.x1 / cs),
      cy0: Math.floor(box.y0 / cs),
      cy1: Math.floor(box.y1 / cs)
    };
  }
  insert(box) {
    const { cx0, cx1, cy0, cy1 } = this._range(box);
    for (let cx = cx0; cx <= cx1; cx++) {
      for (let cy = cy0; cy <= cy1; cy++) {
        const k = `${cx}_${cy}`;
        let arr = this.buckets.get(k);
        if (!arr) {
          arr = [];
          this.buckets.set(k, arr);
        }
        arr.push(box);
      }
    }
  }
  intersects(box, ignoreOwner = '') {
    const { cx0, cx1, cy0, cy1 } = this._range(box);
    for (let cx = cx0; cx <= cx1; cx++) {
      for (let cy = cy0; cy <= cy1; cy++) {
        const arr = this.buckets.get(`${cx}_${cy}`);
        if (!arr) continue;
        for (let i = 0; i < arr.length; i++) {
          const other = arr[i];
          if (ignoreOwner && other.owner === ignoreOwner) continue;
          if (box.x0 < other.x1 && box.x1 > other.x0 && box.y0 < other.y1 && box.y1 > other.y0) {
            return true;
          }
        }
      }
    }
    return false;
  }
  overlapScore(box, ignoreOwner = '') {
    let score = 0;
    const { cx0, cx1, cy0, cy1 } = this._range(box);
    const seen = new Set();
    for (let cx = cx0; cx <= cx1; cx++) {
      for (let cy = cy0; cy <= cy1; cy++) {
        const arr = this.buckets.get(`${cx}_${cy}`);
        if (!arr) continue;
        for (let i = 0; i < arr.length; i++) {
          const other = arr[i];
          if ((ignoreOwner && other.owner === ignoreOwner) || seen.has(other)) continue;
          seen.add(other);
          const ox = Math.min(box.x1, other.x1) - Math.max(box.x0, other.x0);
          const oy = Math.min(box.y1, other.y1) - Math.max(box.y0, other.y0);
          if (ox > 0 && oy > 0) {
            const weight = other.isBody ? 4.0 : 1.0;
            score += ox * oy * weight;
          }
        }
      }
    }
    return score;
  }
}

const _ADAPTIVE_LABEL_POS_CLASSES = [
  'pos-bottom-nudge-left',
  'pos-bottom-nudge-right',
  'pos-bottom-far-left',
  'pos-bottom-far-right',
  'pos-bottom-step',
  'pos-top'
];

function _copyAdaptiveLabelSlotClass(prevEl) {
  if (!prevEl) return '';
  const prevLbl = prevEl.querySelector ? prevEl.querySelector('.tc-map-veh-label') : null;
  if (!prevLbl) return '';
  for (let i = 0; i < _ADAPTIVE_LABEL_POS_CLASSES.length; i++) {
    const cls = _ADAPTIVE_LABEL_POS_CLASSES[i];
    if (prevLbl.classList.contains(cls)) return cls;
  }
  return '';
}

function _buildCandidateLabelSlotsForVehicle(it, allItems, selfIndex) {
  const lw = Math.round(String(it.id || '').length * 5.0 + 2);
  const lh = 10;
  const halfH = it.h / 2;

  let sideNeighborDx = 0;
  let nearestSideDist = Infinity;
  let hasCloseBodyDirectlyBelow = false;

  for (let j = 0; j < allItems.length; j++) {
    if (j === selfIndex) continue;
    const nb = allItems[j];
    const dx = it.pt.x - nb.pt.x; // < 0 si it est à gauche de nb, > 0 si it est à droite de nb
    const dy = it.pt.y - nb.pt.y;
    const dist = Math.hypot(dx, dy);

    if (Math.abs(dx) < 52 && Math.abs(dy) < 18 && dist < nearestSideDist) {
      nearestSideDist = dist;
      sideNeighborDx = dx;
    }
    if (nb.pt.y > it.pt.y && (nb.pt.y - it.pt.y) < 27 && Math.abs(dx) < 20) {
      hasCloseBodyDirectlyBelow = true;
    }
  }

  const centerSlot  = { cls: '',                       x0: it.pt.x - lw * 0.50, y0: it.pt.y + halfH + 1 };
  const nudgeLeft   = { cls: 'pos-bottom-nudge-left',  x0: it.pt.x - lw * 0.68, y0: it.pt.y + halfH + 1 };
  const nudgeRight  = { cls: 'pos-bottom-nudge-right', x0: it.pt.x - lw * 0.32, y0: it.pt.y + halfH + 1 };
  const farLeft     = { cls: 'pos-bottom-far-left',    x0: it.pt.x - lw * 0.88, y0: it.pt.y + halfH + 1 };
  const farRight    = { cls: 'pos-bottom-far-right',   x0: it.pt.x - lw * 0.12, y0: it.pt.y + halfH + 1 };
  const stepBottom  = { cls: 'pos-bottom-step',        x0: it.pt.x - lw * 0.50, y0: it.pt.y + halfH + 11 };
  const topSlot     = { cls: 'pos-top',                x0: it.pt.x - lw * 0.50, y0: it.pt.y - halfH - lh - 1 };

  let ordered;
  if (nearestSideDist <= 46 && sideNeighborDx !== 0) {
    // Deux véhicules côte à côte : écarter symétriquement leurs noms EN DESSOUS (gauche pour celui de gauche, droite pour celui de droite)
    if (sideNeighborDx < 0) {
      ordered = [nudgeLeft, farLeft, centerSlot, stepBottom, topSlot, nudgeRight, farRight];
    } else {
      ordered = [nudgeRight, farRight, centerSlot, stepBottom, topSlot, nudgeLeft, farLeft];
    }
  } else if (hasCloseBodyDirectlyBelow) {
    // Un autre véhicule est collé juste en dessous : privilégier le dessus ou les côtés bas pour ne couvrir aucune silhouette
    ordered = [topSlot, farLeft, farRight, centerSlot, stepBottom];
  } else {
    ordered = [centerSlot, nudgeLeft, nudgeRight, farLeft, farRight, stepBottom, topSlot];
  }

  return ordered.map((c) => ({
    cls: c.cls,
    box: { x0: c.x0, y0: c.y0, x1: c.x0 + lw, y1: c.y0 + lh, owner: it.idUp, isBody: false }
  }));
}

export function syncSmartMapDensity(mapKey = 'main') {
  const map = state.maps && state.maps[mapKey];
  if (!map || typeof L === 'undefined') return;

  const containerEl = typeof map.getContainer === 'function' ? map.getContainer() : null;
  if (!containerEl || containerEl.clientWidth < 40 || containerEl.clientHeight < 40) return;

  let rawBounds = null;
  try {
    rawBounds = map.getBounds();
  } catch (_e) {
    return;
  }
  if (!rawBounds || !rawBounds.isValid()) return;

  const paddedBounds = rawBounds.pad(0.18);
  const zoom = Number(map.getZoom()) || 6;

  // --- CAS 1 : Carte Arbitrages & Suivi (uniquement des dossiers HITL critiques) ---
  if (mapKey === 'hitl') {
    const isGlobalHitlMode =
      document.getElementById('btn-toggle-hitl-all-markers')?.dataset.mode === 'global' ||
      Boolean(typeof window !== 'undefined' && window.__tcHitlAnimActive);
    const multiIsoSet = (typeof window !== 'undefined' && window.__tcHitlIsolatedUpperSet instanceof Set && window.__tcHitlIsolatedUpperSet.size > 0)
      ? window.__tcHitlIsolatedUpperSet
      : null;
    const activeHitlUp = activeHitlTruckId ? String(activeHitlTruckId).toUpperCase().trim() : '';
    const mountedHitlItems = [];

    Object.entries(state.hitlMarkers || {}).forEach(([idKey, mk]) => {
      if (!mk) return;
      const idUp = String(idKey).toUpperCase().trim();
      const isSel = Boolean((activeHitlUp && idUp === activeHitlUp) || (multiIsoSet && multiIsoSet.has(idUp)));

      if (!isGlobalHitlMode) {
        if (multiIsoSet && !multiIsoSet.has(idUp)) {
          if (map.hasLayer(mk)) map.removeLayer(mk);
          return;
        }
        if (!multiIsoSet && activeHitlUp && !isSel) {
          if (map.hasLayer(mk)) map.removeLayer(mk);
          return;
        }
      }

      const ll = mk.getLatLng();
      const inView = isSel || paddedBounds.contains(ll);
      if (!inView) {
        if (map.hasLayer(mk)) map.removeLayer(mk);
        return;
      }
      if (!map.hasLayer(mk) && (isGlobalHitlMode || isSel || !activeHitlUp)) {
        mk.addTo(map);
      }
      if (map.hasLayer(mk)) {
        const pt = map.latLngToContainerPoint(ll);
        const sz = mk.options?.icon?.options?.iconSize || [34, 34];
        mountedHitlItems.push({ id: idKey, idUp, mk, pt, w: Number(sz[0]) || 34, h: Number(sz[1]) || 34, isSel });
      }
    });

    const hitlGrid = new _ScreenSpatialGrid(64);
    mountedHitlItems.forEach((it) => {
      hitlGrid.insert({
        x0: it.pt.x - it.w / 2 + 3,
        y0: it.pt.y - it.h / 2 + 3,
        x1: it.pt.x + it.w / 2 - 3,
        y1: it.pt.y + it.h / 2 - 2,
        owner: it.idUp,
        isBody: true
      });
    });

    mountedHitlItems.sort((a, b) => (b.isSel ? 1 : 0) - (a.isSel ? 1 : 0) || a.idUp.localeCompare(b.idUp, 'fr', { numeric: true }));
    const keepAllHitlVisible = mountedHitlItems.length <= 120;
    mountedHitlItems.forEach((it, idx) => {
      const el = typeof it.mk.getElement === 'function' ? it.mk.getElement() : null;
      if (!el) return;
      const lblEl = el.querySelector('.tc-map-veh-label');
      if (lblEl) lblEl.classList.remove(..._ADAPTIVE_LABEL_POS_CLASSES);

      const candidates = _buildCandidateLabelSlotsForVehicle(it, mountedHitlItems, idx);
      let chosen = null;
      let bestFallback = candidates[0];
      let bestScore = Infinity;
      for (let c = 0; c < candidates.length; c++) {
        const cand = candidates[c];
        const sc = hitlGrid.overlapScore(cand.box, it.idUp);
        if (sc === 0) {
          chosen = cand;
          break;
        }
        if (sc < bestScore) {
          bestScore = sc;
          bestFallback = cand;
        }
      }
      if (chosen || it.isSel || keepAllHitlVisible) {
        const winner = chosen || bestFallback;
        hitlGrid.insert(winner.box);
        el.classList.remove('tc-label-occluded');
        if (lblEl && winner.cls) lblEl.classList.add(winner.cls);
      } else {
        el.classList.add('tc-label-occluded');
      }
    });
    return;
  }

  // --- CAS 2 : Cartes « Tour de Contrôle » (main) et « Carte Plein Écran » (fullscreen) ---
  const dict = mapKey === 'fullscreen' ? (state.fsMarkers || {}) : (state.markers || {});
  const selectedUpper = mapKey === 'fullscreen'
    ? String(
        (typeof window !== 'undefined' && window.__tcFsSelectedUpper) ||
        activeFullscreenTruckId ||
        ''
      ).toUpperCase().trim()
    : String(activeDashTruckId || '').toUpperCase().trim();

  const fsProtectedSet = (mapKey === 'fullscreen' && typeof window !== 'undefined' && window.__tcFsProtectedAlertUpperSet instanceof Set)
    ? window.__tcFsProtectedAlertUpperSet
    : null;

  const pendingUpperSet = new Set();
  (state.pendingArbitrations || []).forEach((p) => {
    if (!p || p.hitl_resolved === true) return;
    const pid = String(p.truck_id || p.id || '').toUpperCase().trim();
    if (pid) pendingUpperSet.add(pid);
  });

  if (!_nominalClusterLayerGroups[mapKey] || !map.hasLayer(_nominalClusterLayerGroups[mapKey])) {
    _nominalClusterMarkersPool[mapKey].clear();
    _nominalClusterLayerGroups[mapKey] = L.layerGroup().addTo(map);
  }
  const clusterGroup = _nominalClusterLayerGroups[mapKey];
  const clusterPool = _nominalClusterMarkersPool[mapKey];

  const markerKeys = Object.keys(dict);
  const totalActiveFleet = markerKeys.length;
  const protectedInView = [];
  const nominalsInView = [];

  const dashMultiSet = (mapKey === 'main' && typeof window !== 'undefined' && window.__tcDashMultiSelectedUpperSet instanceof Set && window.__tcDashMultiSelectedUpperSet.size > 0)
    ? window.__tcDashMultiSelectedUpperSet
    : null;

  for (let i = 0; i < markerKeys.length; i++) {
    const id = markerKeys[i];
    const mk = dict[id];
    if (!mk) continue;
    const idUp = String(id).toUpperCase().trim();
    const isSel = Boolean((selectedUpper && idUp === selectedUpper) || (dashMultiSet && dashMultiSet.has(idUp)));
    const t = (state.FLEET_MAP && state.FLEET_MAP[id]) || null;
    if (!t || t.status === 'maintenance' || (dashMultiSet ? !dashMultiSet.has(idUp) : (!isSel && mk.__tcFilterAllowed === false))) {
      if (map.hasLayer(mk)) map.removeLayer(mk);
      continue;
    }
    const ll = mk.getLatLng();

    // 1. Viewport Culling : détacher du DOM tout véhicule hors de l'écran (hors sélection active)
    if (!isSel && !paddedBounds.contains(ll)) {
      if (map.hasLayer(mk)) map.removeLayer(mk);
      continue;
    }

    const { isCritical, isAutoAlert } = _isTruckActivelyAlerting(t, pendingUpperSet, fsProtectedSet);
    const pt = map.latLngToContainerPoint(ll);
    const sz = mk.options?.icon?.options?.iconSize || [31, 31];
    const entry = {
      id,
      idUp,
      mk,
      t,
      ll,
      pt,
      w: Number(sz[0]) || 31,
      h: Number(sz[1]) || 31,
      isSel,
      isCritical,
      isAutoAlert,
      priority: Number(t.priority) || 1,
      delay: Number(t.delay) || 0
    };

    if (isSel || isCritical || isAutoAlert) {
      protectedInView.push(entry);
    } else {
      nominalsInView.push(entry);
    }
  }

  // 2. Toujours monter individuellement au 1er plan les véhicules sélectionnés ou en alerte (« Alert-First »)
  const mountedIndividuals = [];
  for (let i = 0; i < protectedInView.length; i++) {
    const entry = protectedInView[i];
    if (!map.hasLayer(entry.mk)) {
      entry.mk.addTo(map);
      if (mapKey === 'fullscreen') _applySavedFullscreenDomState(entry.id, entry.mk);
    }
    mountedIndividuals.push(entry);
  }

  // 3. Clustering adaptatif réservé aux véhicules nominaux denses
  const cellPx = _computeAdaptiveClusterCellPx(zoom, totalActiveFleet, nominalsInView.length);
  const activeClusterKeys = new Set();
  const mountedClusterBoxes = [];

  if (cellPx <= 0 || nominalsInView.length <= 1) {
    for (let i = 0; i < nominalsInView.length; i++) {
      const entry = nominalsInView[i];
      if (!map.hasLayer(entry.mk)) {
        entry.mk.addTo(map);
        if (mapKey === 'fullscreen') _applySavedFullscreenDomState(entry.id, entry.mk);
      }
      mountedIndividuals.push(entry);
    }
  } else {
    const cellBuckets = new Map();
    for (let i = 0; i < nominalsInView.length; i++) {
      const entry = nominalsInView[i];
      const gx = Math.floor(entry.pt.x / cellPx);
      const gy = Math.floor(entry.pt.y / cellPx);
      const gk = `${zoom.toFixed(2)}_${gx}_${gy}`;
      let list = cellBuckets.get(gk);
      if (!list) {
        list = [];
        cellBuckets.set(gk, list);
      }
      list.push(entry);
    }

    const activeArch = resolveVehicleSilhouetteArchetype();
    const miniClusterSvg = buildDomainVehicleSvgString({ domain_key: activeArch }, {
      archetype: activeArch,
      colorMode: 'status',
      priority: 1,
      isCritical: false,
      isSelected: false,
      svgWidth: 24,
      svgHeight: 24
    });

    cellBuckets.forEach((group, cellKey) => {
      if (group.length === 1) {
        const single = group[0];
        if (!map.hasLayer(single.mk)) {
          single.mk.addTo(map);
          if (mapKey === 'fullscreen') _applySavedFullscreenDomState(single.id, single.mk);
        }
        mountedIndividuals.push(single);
        return;
      }

      // 2+ véhicules nominaux dans la même cellule dense -> détacher les pions individuels et afficher 1 capsule cluster
      let sumLat = 0;
      let sumLng = 0;
      const latLngs = [];
      for (let i = 0; i < group.length; i++) {
        const g = group[i];
        if (map.hasLayer(g.mk)) map.removeLayer(g.mk);
        sumLat += g.ll.lat;
        sumLng += g.ll.lng;
        latLngs.push(g.ll);
      }

      const avgLat = sumLat / group.length;
      const avgLng = sumLng / group.length;
      const centerLL = L.latLng(avgLat, avgLng);
      const cpt = map.latLngToContainerPoint(centerLL);
      const count = group.length;
      const countStr = count > 999 ? `${(count / 1000).toFixed(1).replace('.', ',')}k` : String(count);
      const pillW = Math.max(44, 30 + countStr.length * 6);
      const pillH = 26;

      mountedClusterBoxes.push({
        x0: cpt.x - pillW / 2 - 2,
        y0: cpt.y - pillH / 2 - 2,
        x1: cpt.x + pillW / 2 + 2,
        y1: cpt.y + pillH / 2 + 2,
        owner: `__CLUSTER_${cellKey}`
      });

      activeClusterKeys.add(cellKey);
      const sampleIds = group.slice(0, 5).map((x) => x.id);
      const moreCnt = Math.max(0, count - sampleIds.length);
      const tipHtml =
        `<div class="text-xs"><b class="text-emerald-700">${count} véhicules nominaux</b> <span class="text-[10px] text-slate-500">(à l'heure)</span>` +
        `<br/><span class="font-mono text-[10px] text-slate-600">${escapeHtml(sampleIds.join(', '))}${moreCnt > 0 ? ` +${moreCnt}` : ''}</span>` +
        `<br/><span class="text-[10px] text-cyan-700 font-semibold">Cliquez pour zoomer et séparer</span></div>`;
      const clusterSig = `${activeArch}|${countStr}`;
      const clusterHtml =
        `<div class="tc-nominal-cluster-pill" style="height:${pillH}px;">` +
        `<span class="tc-nominal-cluster-svg">${miniClusterSvg}</span>` +
        `<span class="tc-nominal-cluster-count">+${escapeHtml(countStr)}</span>` +
        `</div>`;

      let clMarker = clusterPool.get(cellKey);
      if (clMarker) {
        clMarker.setLatLng(centerLL);
        clMarker.__tcClusterLatLngs = latLngs;
        clMarker.__tcClusterSampleId = group[0].id;
        clMarker.__tcClusterMeta = { count, sampleIds, archetype: activeArch };
        clMarker.setTooltipContent(tipHtml);
        if (clMarker.__tcClusterSig !== clusterSig) {
          clMarker.__tcClusterSig = clusterSig;
          clMarker.setIcon(L.divIcon({
            className: 'tc-nominal-cluster-icon',
            html: clusterHtml,
            iconSize: [pillW, pillH],
            iconAnchor: [pillW / 2, pillH / 2]
          }));
        }
        if (!clusterGroup.hasLayer(clMarker)) clusterGroup.addLayer(clMarker);
      } else {
        clMarker = L.marker(centerLL, {
          icon: L.divIcon({
            className: 'tc-nominal-cluster-icon',
            html: clusterHtml,
            iconSize: [pillW, pillH],
            iconAnchor: [pillW / 2, pillH / 2]
          }),
          zIndexOffset: 120
        }).bindTooltip(tipHtml, { direction: 'top', offset: [0, -12] });
        clMarker.__tcClusterSig = clusterSig;
        clMarker.__tcClusterLatLngs = latLngs;
        clMarker.__tcClusterSampleId = group[0].id;
        clMarker.__tcClusterMeta = { count, sampleIds, archetype: activeArch };
        clMarker.on('click', (ev) => {
          if (ev?.originalEvent && L.DomEvent) {
            try { L.DomEvent.stopPropagation(ev.originalEvent); } catch (_e) {}
          }
          const pts = clMarker.__tcClusterLatLngs || [];
          if (pts.length >= 2) {
            const b = L.latLngBounds(pts);
            const spreadMeters = b.getNorthEast().distanceTo(b.getSouthWest());
            if (spreadMeters > 45) {
              map.flyToBounds(b.pad(0.30), {
                maxZoom: Math.min(14, Math.floor(Number(map.getZoom()) || 6) + 3),
                duration: 0.5
              });
              return;
            }
          }
          const nextZoom = Math.max(13, (Number(map.getZoom()) || 6) + 2);
          map.flyTo(clMarker.getLatLng(), Math.min(15, nextZoom), { duration: 0.5 });
        });
        clusterGroup.addLayer(clMarker);
        clusterPool.set(cellKey, clMarker);
      }
    });
  }

  // Nettoyer les anciennes capsules cluster qui ne sont plus actives
  Array.from(clusterPool.keys()).forEach((oldKey) => {
    if (!activeClusterKeys.has(oldKey)) {
      const oldMk = clusterPool.get(oldKey);
      if (oldMk) {
        try { clusterGroup.removeLayer(oldMk); } catch (_e) {}
        try { oldMk.remove(); } catch (_e) {}
      }
      clusterPool.delete(oldKey);
    }
  });

  // 4. Grille spatiale d'anti-collision des étiquettes véhicules (priorité stricte : Sélection -> HITL -> Auto -> P3 -> P2 -> P1)
  const spatialGrid = new _ScreenSpatialGrid(64);

  for (let i = 0; i < mountedClusterBoxes.length; i++) {
    spatialGrid.insert(mountedClusterBoxes[i]);
  }

  // Réserver l'empreinte de toutes les silhouettes véhicules montées afin qu'aucune étiquette voisine ne recouvre un autre camion
  for (let i = 0; i < mountedIndividuals.length; i++) {
    const it = mountedIndividuals[i];
    spatialGrid.insert({
      x0: it.pt.x - it.w / 2 + 3,
      y0: it.pt.y - it.h / 2 + 3,
      x1: it.pt.x + it.w / 2 - 3,
      y1: it.pt.y + it.h / 2 - 2,
      owner: it.idUp,
      isBody: true
    });
    // Sur Carte Plein Écran, réserver aussi le badge inférieur des halos/carrés actifs
    if (fsProtectedSet && fsProtectedSet.has(it.idUp)) {
      spatialGrid.insert({
        x0: it.pt.x - 30,
        y0: it.pt.y + 12,
        x1: it.pt.x + 30,
        y1: it.pt.y + 42,
        owner: it.idUp,
        isBody: false
      });
    }
  }

  mountedIndividuals.sort((a, b) => {
    const tierA = a.isSel ? 0 : (a.isCritical ? 1 : (a.isAutoAlert ? 2 : 3));
    const tierB = b.isSel ? 0 : (b.isCritical ? 1 : (b.isAutoAlert ? 2 : 3));
    if (tierA !== tierB) return tierA - tierB;
    if (a.priority !== b.priority) return b.priority - a.priority;
    if (a.delay !== b.delay) return b.delay - a.delay;
    return a.idUp.localeCompare(b.idUp, 'fr', { numeric: true });
  });

  // Sur flotte standard / vue régionale (<= 120 véhicules affichés à l'écran et zoom >= 4.8), conserver tous les noms visibles via placement multi-crans
  const keepAllVisible = zoom >= 4.8 && mountedIndividuals.length <= 120;

  for (let i = 0; i < mountedIndividuals.length; i++) {
    const it = mountedIndividuals[i];
    const el = typeof it.mk.getElement === 'function' ? it.mk.getElement() : null;
    if (!el) continue;
    const lblEl = el.querySelector('.tc-map-veh-label');
    if (lblEl) lblEl.classList.remove(..._ADAPTIVE_LABEL_POS_CLASSES);

    // Si le marqueur est déjà sous un halo/carré plein écran qui affiche son propre badge TRUCK-XX
    if (el.classList.contains('tc-fs-marker-has-halo-label')) {
      el.classList.remove('tc-label-occluded');
      continue;
    }

    if (!it.isSel && !it.isCritical && !it.isAutoAlert && zoom < 4.8) {
      // En vue Monde très dézoomée (< 4.8), masquer les labels nominaux (révélés au survol)
      el.classList.add('tc-label-occluded');
      continue;
    }

    const candidates = _buildCandidateLabelSlotsForVehicle(it, mountedIndividuals, i);
    let chosen = null;
    let bestFallback = candidates[0];
    let bestScore = Infinity;

    for (let c = 0; c < candidates.length; c++) {
      const cand = candidates[c];
      const sc = spatialGrid.overlapScore(cand.box, it.idUp);
      if (sc === 0) {
        chosen = cand;
        break;
      }
      if (sc < bestScore) {
        bestScore = sc;
        bestFallback = cand;
      }
    }

    if (chosen || it.isSel || it.isCritical || it.isAutoAlert || keepAllVisible) {
      const winner = chosen || bestFallback;
      spatialGrid.insert(winner.box);
      el.classList.remove('tc-label-occluded');
      if (lblEl && winner.cls) lblEl.classList.add(winner.cls);
    } else {
      el.classList.add('tc-label-occluded');
    }
  }
}

if (typeof window !== 'undefined') {
  window.syncSmartMapDensity = syncSmartMapDensity;
  window.scheduleSmartMapDensitySync = scheduleSmartMapDensitySync;
  window.getActiveNominalClustersSnapshot = getActiveNominalClustersSnapshot;
}

function buildMapPinLabelHtml(vehId, { priority = 1, isSelected = false, isCritical = false } = {}) {
  const safeId = escapeHtml(String(vehId || '').trim());
  if (!safeId) return '';
  const p = Number(priority) || 1;
  const prioCls = p >= 3 ? ' is-prio-p3' : (p === 2 ? ' is-prio-p2' : ' is-prio-p1');
  const stateCls = isSelected
    ? ' is-selected'
    : (isCritical ? ' is-crit' : prioCls);
  return `<span class="tc-map-veh-label${stateCls}">${safeId}</span>`;
}

export function updateTruckMarker(t) {
  if (!state.maps.main) return;
  const lat = !isNaN(Number(t.lat)) && Number(t.lat) !== 0 ? Number(t.lat) : 48.8584;
  const lng = !isNaN(Number(t.lng)) && Number(t.lng) !== 0 ? Number(t.lng) : 2.2945;
  t.lat = lat; t.lng = lng;

  const isCritical = t.status === "critical" || Boolean(t.requires_human);
  const delayMin = Number(t.delay) || 0;
  const commentClean = String(t.comment || '').trim();
  const hasNonNominalComment = Boolean(commentClean) && !/^(?:ras|nominal|trafic\s+nominal|aucun|en\s+transit|-+)$/i.test(commentClean);
  const hasActiveP2P3AutoAlert = !isCritical && !t.human_closed && Number(t.priority) >= 2 && (delayMin >= 15 || (delayMin > 0 && hasNonNominalComment));

  const cargoLabel = getActiveCargoLabel();
  const dashMultiSet = (typeof window !== 'undefined' && window.__tcDashMultiSelectedUpperSet instanceof Set && window.__tcDashMultiSelectedUpperSet.size > 0)
    ? window.__tcDashMultiSelectedUpperSet
    : null;
  const tIdUpper = String(t.id || '').toUpperCase().trim();
  const isSelected = Boolean(
    (activeDashTruckId && tIdUpper === String(activeDashTruckId).toUpperCase().trim()) ||
    (dashMultiSet && dashMultiSet.has(tIdUpper))
  );
  const dashOpacity = (isSelected || isCritical) ? 1.0 : 0.92;
  const pinDiameter = isSelected ? 40 : ((isCritical || hasActiveP2P3AutoAlert) ? 34 : 31);
  const w = pinDiameter;
  const h = pinDiameter;

  const svgHtml = buildDomainVehicleSvgString(t, {
    mapScope: 'm',
    priority: t.priority,
    isCritical,
    isAutoAlert: hasActiveP2P3AutoAlert,
    isSelected
  });
  const pinLabelHtml = buildMapPinLabelHtml(t.id, {
    priority: t.priority,
    isSelected,
    isCritical
  });
  const iconHtml = `<div style="position:relative;width:${w}px;height:${h}px;"><div class="tc-veh-svg-wrap">${svgHtml}</div>${pinLabelHtml}</div>`;

  const customIcon = L.divIcon({
    className: isSelected ? 'pin-active' : 'pin',
    html: iconHtml,
    iconSize: [w, h],
    iconAnchor: [w / 2, h / 2]
  });
  const statusTag = isCritical ? ' <span class="text-rose-600 font-bold">[Arbitrage]</span>' : (hasActiveP2P3AutoAlert ? ` <span class="text-amber-600 font-bold">[P${Number(t.priority) || 2} AUTO]</span>` : '');
  const tooltipText = `<div class="text-xs"><b class="text-cyan-700">${escapeHtml(t.id)}</b>${statusTag} <span class="text-[10px] text-slate-500 font-mono">(${escapeHtml(t.license_plate || "XX-000-XX")})</span><br/>${escapeHtml(cargoLabel)}: ${escapeHtml(t.cargo)}<br/>Retard: +${delayMin}m</div>`;
  const targetZ = isSelected ? 1200 : (isCritical ? 950 : (hasActiveP2P3AutoAlert ? 700 : 0));

  if (state.markers[t.id]) {
    const mk = state.markers[t.id];
    const prevEl = typeof mk.getElement === 'function' ? mk.getElement() : null;
    const wasOccluded = Boolean(prevEl && prevEl.classList.contains('tc-label-occluded'));
    const prevSlotCls = _copyAdaptiveLabelSlotClass(prevEl);
    mk.setLatLng([t.lat, t.lng]);
    mk.setIcon(customIcon);
    mk.setOpacity(dashOpacity);
    mk.setTooltipContent(tooltipText);
    mk.setZIndexOffset(targetZ);
    const nextEl = typeof mk.getElement === 'function' ? mk.getElement() : null;
    if (nextEl) {
      if (prevSlotCls) {
        nextEl.querySelector('.tc-map-veh-label')?.classList.add(prevSlotCls);
      }
      if (wasOccluded && !isSelected && !isCritical && !hasActiveP2P3AutoAlert) {
        nextEl.classList.add('tc-label-occluded');
      }
    }
  } else {
    const marker = L.marker([t.lat, t.lng], { icon: customIcon, opacity: dashOpacity }).bindTooltip(tooltipText, { direction: 'top', offset: [0, -10] });
    marker.__tcFilterAllowed = true;
    marker.on('click', () => {
      if (typeof window !== 'undefined' && typeof window.onDashMapMarkerClicked === 'function' && window.isDashMultiSelectionActive && window.isDashMultiSelectionActive()) {
        window.onDashMapMarkerClicked(t.id);
        return;
      }
      focusTruckOnMap(t.id);
    });
    state.markers[t.id] = marker;
    marker.setZIndexOffset(targetZ);
    if (isSelected || isCritical || hasActiveP2P3AutoAlert) {
      marker.addTo(state.maps.main);
    }
  }
  scheduleSmartMapDensitySync('main');
}

export function updateFullscreenTruckMarker(t) {
  if (!state.maps.fullscreen) return;
  const lat = !isNaN(Number(t.lat)) && Number(t.lat) !== 0 ? Number(t.lat) : 48.8584;
  const lng = !isNaN(Number(t.lng)) && Number(t.lng) !== 0 ? Number(t.lng) : 2.2945;

  const isCritical = t.status === "critical" || Boolean(t.requires_human);
  const fsDelayMin = Number(t.delay) || 0;
  const fsCommentClean = String(t.comment || '').trim();
  const fsHasNonNom = Boolean(fsCommentClean) && !/^(?:ras|nominal|trafic\s+nominal|aucun|en\s+transit|-+)$/i.test(fsCommentClean);
  const hasFsP2P3AutoAlert = !isCritical && !t.human_closed && Number(t.priority) >= 2 && (fsDelayMin >= 15 || (fsDelayMin > 0 && fsHasNonNom));

  const cargoLabel = getActiveCargoLabel();
  const isSelected = Boolean(
    activeFullscreenTruckId && String(t.id || '').toUpperCase() === String(activeFullscreenTruckId).toUpperCase()
  );
  const fsDiameter = isSelected ? 40 : (isCritical ? 35 : 32);
  const w = fsDiameter;
  const h = fsDiameter;

  const svgHtml = buildDomainVehicleSvgString(t, {
    mapScope: 'fs',
    priority: t.priority,
    isCritical,
    isAutoAlert: hasFsP2P3AutoAlert,
    isSelected
  });
  const fsPinLabelHtml = buildMapPinLabelHtml(t.id, {
    priority: t.priority,
    isSelected,
    isCritical
  });
  const iconHtml = `<div style="position:relative;width:${w}px;height:${h}px;"><div class="tc-veh-svg-wrap">${svgHtml}</div>${fsPinLabelHtml}</div>`;

  const customIcon = L.divIcon({
    className: isSelected ? 'pin-fs-active' : 'pin-fs',
    html: iconHtml,
    iconSize: [w, h],
    iconAnchor: [w / 2, h / 2]
  });
  const tooltipText = `<div class="text-xs"><b class="text-cyan-700">${escapeHtml(t.id)}</b> <span class="text-[10px] text-slate-500 font-mono">(${escapeHtml(t.license_plate || "XX-000-XX")})</span><br/>${escapeHtml(cargoLabel)}: ${escapeHtml(t.cargo)}<br/>Retard: +${Number(t.delay) || 0}m</div>`;

  if (state.fsMarkers[t.id]) {
    const mk = state.fsMarkers[t.id];
    const prevEl = typeof mk.getElement === 'function' ? mk.getElement() : null;
    const savedFlags = mk.__tcFsClassFlags || null;
    const hadAlertBright = prevEl ? prevEl.classList.contains('tc-fs-marker-alert') : Boolean(savedFlags?.alert);
    const hadHaloLabel = prevEl ? prevEl.classList.contains('tc-fs-marker-has-halo-label') : Boolean(savedFlags?.hasHaloLabel);
    const hadSecondaryAlert = prevEl ? prevEl.classList.contains('tc-fs-marker-secondary-alert') : Boolean(savedFlags?.secondary);
    const hadP2PinFixed = prevEl ? prevEl.classList.contains('tc-fs-p2-pin-fixed') : Boolean(savedFlags?.p2PinFixed);
    const wasOccluded = Boolean(prevEl && prevEl.classList.contains('tc-label-occluded'));
    const prevFsSlotCls = _copyAdaptiveLabelSlotClass(prevEl);
    const fsOpacity = (isSelected || hadAlertBright || hadP2PinFixed) ? 1.0 : (hadSecondaryAlert ? 0.94 : 0.90);

    mk.__tcFsDesiredOpacity = fsOpacity;
    mk.__tcFsClassFlags = {
      alert: Boolean(isSelected || hadAlertBright || hadP2PinFixed),
      hasHaloLabel: hadHaloLabel,
      p2PinFixed: hadP2PinFixed,
      secondary: Boolean(!isSelected && !hadAlertBright && !hadP2PinFixed && hadSecondaryAlert),
      dimmed: Boolean(!isSelected && !hadAlertBright && !hadP2PinFixed && !hadSecondaryAlert)
    };

    mk.setLatLng([lat, lng]);
    mk.setIcon(customIcon);
    mk.setOpacity(fsOpacity);
    mk.setTooltipContent(tooltipText);
    const newEl = typeof mk.getElement === 'function' ? mk.getElement() : null;
    if (newEl) {
      newEl.style.opacity = String(fsOpacity);
      newEl.classList.toggle('tc-fs-marker-alert', mk.__tcFsClassFlags.alert);
      newEl.classList.toggle('tc-fs-marker-has-halo-label', mk.__tcFsClassFlags.hasHaloLabel);
      newEl.classList.toggle('tc-fs-p2-pin-fixed', mk.__tcFsClassFlags.p2PinFixed);
      newEl.classList.toggle('tc-fs-marker-secondary-alert', mk.__tcFsClassFlags.secondary);
      newEl.classList.toggle('tc-fs-marker-dimmed', mk.__tcFsClassFlags.dimmed);
      if (prevFsSlotCls) {
        newEl.querySelector('.tc-map-veh-label')?.classList.add(prevFsSlotCls);
      }
      if (wasOccluded && !isSelected && !isCritical && !hasFsP2P3AutoAlert) {
        newEl.classList.add('tc-label-occluded');
      }
    }
    if (isSelected) mk.setZIndexOffset(1200);
    else if (isCritical) mk.setZIndexOffset(950);
    else mk.setZIndexOffset(0);
  } else {
    const fsInitOpacity = isSelected ? 1.0 : 0.90;
    const marker = L.marker([lat, lng], { icon: customIcon, opacity: fsInitOpacity }).bindTooltip(tooltipText, { direction: 'top', offset: [0, -10] });
    marker.__tcFilterAllowed = true;
    marker.__tcFsDesiredOpacity = fsInitOpacity;
    marker.on('click', () => {
      const sel = document.getElementById('fs-truck-select');
      if (sel) { sel.value = t.id; sel.dispatchEvent(new Event('change')); }
    });
    state.fsMarkers[t.id] = marker;
    if (isSelected) marker.setZIndexOffset(1200);
    if (isSelected || isCritical || hasFsP2P3AutoAlert) {
      marker.addTo(state.maps.fullscreen);
    }
  }
  scheduleSmartMapDensitySync('fullscreen');
}

export function updateHitlTruckMarker(t) {
  if (!state.maps.hitl) return;
  const truckId = t.truck_id || t.id;
  const fleetRef = state.FLEET_MAP[truckId] || {};
  const lat = Number(t.lat || t.latitude || fleetRef.lat || 48.8584);
  const lng = Number(t.lng || t.longitude || fleetRef.lng || 2.2945);

  const isSelected = Boolean(
    activeHitlTruckId && String(truckId || '').toUpperCase() === String(activeHitlTruckId).toUpperCase()
  );
  const hitlOpacity = isSelected ? 1.0 : 0.92;
  const hitlDiameter = isSelected ? 42 : 34;
  const w = hitlDiameter;
  const h = hitlDiameter;

  const hitlPrio = t.priority ?? fleetRef.priority ?? 3;
  const svgHtml = buildDomainVehicleSvgString({ ...fleetRef, ...t, id: truckId }, {
    mapScope: 'hitl',
    priority: hitlPrio,
    isCritical: true,
    isAutoAlert: false,
    isSelected
  });
  const hitlPinLabelHtml = buildMapPinLabelHtml(truckId, {
    priority: hitlPrio,
    isSelected,
    isCritical: true
  });
  const pulseStyle = isSelected ? 'animation:pulse 1.6s infinite;' : '';
  const iconHtml = `<div style="position:relative;width:${w}px;height:${h}px;"><div class="tc-veh-svg-wrap" style="${pulseStyle}">${svgHtml}</div>${hitlPinLabelHtml}</div>`;

  const customIcon = L.divIcon({
    className: isSelected ? 'pin-hitl-active' : 'pin-hitl',
    html: iconHtml,
    iconSize: [w, h],
    iconAnchor: [w / 2, h / 2]
  });
  const resolvedCost = Number(t.cost ?? t.cost_eur ?? t.effective_cost_eur ?? fleetRef.cost) || 0;
  const tooltipText = `<div class="text-xs font-sans"><b class="text-rose-700 font-bold">${escapeHtml(truckId)}</b> (${escapeHtml(t.license_plate || 'XX-000-XX')})<br/>Retard: +${Number(t.delay || t.delay_minutes) || 0}m<br/>Coût: ${resolvedCost} €</div>`;

  if (state.hitlMarkers[truckId]) {
    state.hitlMarkers[truckId].setLatLng([lat, lng]);
    state.hitlMarkers[truckId].setIcon(customIcon);
    state.hitlMarkers[truckId].setOpacity(hitlOpacity);
    state.hitlMarkers[truckId].setTooltipContent(tooltipText);
    if (isSelected) state.hitlMarkers[truckId].setZIndexOffset(1000);
    else state.hitlMarkers[truckId].setZIndexOffset(0);
  } else {
    const marker = L.marker([lat, lng], { icon: customIcon, opacity: hitlOpacity }).bindTooltip(tooltipText, { direction: 'top', offset: [0, -10] }).addTo(state.maps.hitl);
    marker.on('click', (ev) => {
      if (ev?.originalEvent && typeof L !== 'undefined' && L.DomEvent) {
        try { L.DomEvent.stopPropagation(ev.originalEvent); } catch (_e) {}
      }
      if (typeof window !== 'undefined' && typeof window.onHitlMapMarkerClicked === 'function') {
        window.onHitlMapMarkerClicked(truckId);
      } else {
        focusTruckOnHitlMap(truckId);
      }
    });
    state.hitlMarkers[truckId] = marker;
    if (isSelected) marker.setZIndexOffset(1000);
  }
  scheduleSmartMapDensitySync('hitl');
}

export function removeHitlTruckMarker(truckId) {
  if (!truckId || !state.hitlMarkers) return;
  const targetUpper = String(truckId).toUpperCase();
  if (activeHitlTruckId && String(activeHitlTruckId).toUpperCase() === targetUpper) {
    activeHitlTruckId = null;
  }
  Object.keys(state.hitlMarkers).forEach((key) => {
    if (String(key).toUpperCase() === targetUpper) {
      if (state.maps.hitl && state.hitlMarkers[key]) {
        try { state.maps.hitl.removeLayer(state.hitlMarkers[key]); } catch (e) {}
      }
      delete state.hitlMarkers[key];
    }
  });
}

export function showHitlTruckCard(t) {
  const card = document.getElementById('hitl-truck-card'); if (!card) return;
  const truckId = t.truck_id || t.id;
  
  document.getElementById('hitl-card-id').innerText = truckId;
  document.getElementById('hitl-card-plate').innerText = t.license_plate || "XX-000-XX";
  document.getElementById('hitl-card-driver').innerText = t.driver_token || "Chauffeur";
  document.getElementById('hitl-card-axis').innerText = t.axis || "--";
  document.getElementById('hitl-card-cargo').innerText = t.cargo_type || t.cargo || getActiveCargoLabel();
  
  const delayMin = t.delay || t.delay_minutes || 0;
  document.getElementById('hitl-card-delay').innerText = delayMin ? `+${delayMin} min` : "Nominal";
  const cardCostVal = Number(t.cost ?? t.cost_eur ?? t.effective_cost_eur) || 0;
  document.getElementById('hitl-card-cost').innerText = cardCostVal ? `${cardCostVal} €` : "0 €";
  card.classList.remove('hidden');

  const infoContainer = document.getElementById('hitl-selected-info');
  const defaultTitle = document.getElementById('hitl-map-default-title');
  
  if (infoContainer) {
    const displayDateFormatted = formatDisplayDateTime(t.timestamp || t.created_at || t.iso_time);
    const prioColor = t.priority == 3 ? "text-indigo-700 bg-indigo-50 border-indigo-200" : (t.priority == 2 ? "text-amber-700 bg-amber-50 border-amber-200" : "text-slate-600 bg-slate-100 border-slate-200");
    const prioText = t.priority == 3 ? "P3" : (t.priority == 2 ? "P2" : "P1");

    infoContainer.innerHTML = `
      <span class="font-mono text-rose-700 font-bold bg-rose-50 px-2 py-0.5 rounded border border-rose-200">${escapeHtml(truckId)}</span>
      <span class="font-mono text-amber-700 font-bold bg-amber-50 px-2 py-0.5 rounded border border-amber-200">+${Number(delayMin) || 0} min</span>
      <span class="font-bold text-[10px] px-2 py-0.5 rounded border ${prioColor}">${escapeHtml(prioText)}</span>
      <span class="font-mono text-[10px] text-slate-600 bg-slate-100 px-2 py-0.5 rounded border border-slate-200"><i class="fa-regular fa-clock text-slate-400 mr-1"></i>${escapeHtml(displayDateFormatted)}</span>
    `;
    
    infoContainer.classList.remove('hidden');
    if (defaultTitle) defaultTitle.classList.add('hidden');
  }
}

export function closeHitlCard() {
  document.getElementById('hitl-truck-card')?.classList.add('hidden');
  
  const infoContainer = document.getElementById('hitl-selected-info');
  const defaultTitle = document.getElementById('hitl-map-default-title');
  if (infoContainer) infoContainer.classList.add('hidden');
  if (defaultTitle) defaultTitle.classList.remove('hidden');
  
  setHighlightHitlTruck(null);
}

export function showFullscreenTruckCard(t) {
  const card = document.getElementById('fs-truck-card'); if (!card) return;
  document.getElementById('fs-card-id').innerText = t.id;
  document.getElementById('fs-card-plate').innerText = t.license_plate || "XX-000-XX";
  document.getElementById('fs-card-driver').innerText = t.driver_token;
  document.getElementById('fs-card-axis').innerText = t.axis;
  document.getElementById('fs-card-cargo').innerText = t.cargo || getActiveCargoLabel();
  document.getElementById('fs-card-delay').innerText = t.delay ? `+${t.delay} min` : "Nominal";
  document.getElementById('fs-card-cost').innerText = t.cost ? `${t.cost} €` : "0 €";
  card.classList.remove('hidden');
}

export function closeFullscreenCard() { 
  document.getElementById('fs-truck-card')?.classList.add('hidden'); 
  setHighlightFullscreenTruck(null);
}