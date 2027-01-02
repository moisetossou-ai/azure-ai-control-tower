// js/domain.js
import { state } from './state.js?v=20261224ui107';
import { escapeHtml, sanitizeIconClass, showNotification } from './utils.js?v=20261224ui107';
import { getAuthToken } from './auth.js?v=20261224ui107';
import {
  clearAllMapLayers,
  fitMapToActiveDomain,
  updateTruckMarker,
  updateFullscreenTruckMarker,
  updateHitlTruckMarker
} from './map.js?v=20261224ui107';

export const DOMAIN_PRESETS = {
  FRET: {
    domain_key: "FRET",
    brand_name: "Tour de Contrôle",
    vehicle_singular: "Camion",
    vehicle_plural: "Camions",
    vehicle_prefix: "TRUCK",
    vehicle_icon: "fa-truck",
    travel_mode: "truck",
    cargo_label: "Fret",
    hub_label: "Entrepôt / Quai",
    driver_label: "Conducteur",
    sla_matrix: {
      "3": { tolerance: 0, per_min: 15.0, fixed: 500.0, desc: "Ex: Flux tendu, Médical, Aéronautique" },
      "2": { tolerance: 30, per_min: 5.0, fixed: 150.0, desc: "Ex: Périssable, Retail, Grande Distri." },
      "1": { tolerance: 120, per_min: 1.5, fixed: 50.0, desc: "Ex: Matériaux, Messagerie classique" }
    },
    extra_fee: {
      threshold_min: 120,
      amount: 250.0,
      label: "Refus de quai & frais de découché"
    },
    cost_pillars: [
      {
        title: "Pénalités de retard contractuelles (per_min)",
        desc: "Indemnités facturées à la minute par le donneur d'ordre dès que le retard dépasse la franchise autorisée (0 min en flux tendu P3, 30 min en distribution P2, 120 min en messagerie P1)."
      },
      {
        title: "Forfait de réacheminement & replanification (fixed)",
        desc: "Coût administratif et opérationnel de réouverture d'un créneau de réception ou de délestage de la cargaison sur un entrepôt secondaire."
      },
      {
        title: "Rupture de chaîne du froid / arrêt de chaîne (P3 Critique)",
        desc: "En transport pharmaceutique, frigorifique ou aéronautique (Just-in-Time), tout dépassement déclenche une escalade humaine immédiate pour sauvegarder la marchandise."
      },
      {
        title: "Refus de quai & frais de découché (extra_fee à +120 min)",
        desc: "Au-delà de 2 heures de retard cumulé (trafic Azure Maps + coupure légale RSE de 45 min), l'entrepôt ferme ses quais et l'exploitant supporte un forfait d'immobilisation nuit (+250,00 €)."
      }
    ],
    worked_example: {
      title: "Exemple chiffré : TRUCK-01 — Vaccins & Produits Frais (P3) avec +50 min de retard",
      steps: [
        "Minutes facturables : 50 min − 0 min (franchise P3) = 50 min",
        "Pénalité proportionnelle : 50 min × 15,00 €/min = 750,00 €",
        "Forfait de réacheminement d'urgence : + 500,00 €"
      ],
      total: "Total calculé : 1 250,00 € (> 300,00 € seuil HITL → Escalade immédiate à l'exploitant)."
    },
    cargo_types: [
      "Produits Pharmaceutiques (Frigo)",
      "Pièces Aéronautiques (Flux Tendu)",
      "Palettes Standard B2B",
      "Denrées Périssables"
    ],
    depots: [
      { id: "JIT_FACTORY", name: "Usine d'Assemblage (JIT)", lat: 50.6292, lng: 3.0573, priority: 3, tolerance: 0, per_min: 50.0, tolerance_min: 0, penalty_per_min: 50.0, fixed_penalty: 500.0 },
      { id: "PORT_EXPORT", name: "Terminal Portuaire Export", lat: 49.4944, lng: 0.1079, priority: 3, tolerance: 15, per_min: 25.0, tolerance_min: 15, penalty_per_min: 25.0, fixed_penalty: 500.0 },
      { id: "ECOMMERCE_HUB", name: "Hub Logistique E-commerce", lat: 45.7640, lng: 4.8357, priority: 2, tolerance: 30, per_min: 5.0, tolerance_min: 30, penalty_per_min: 5.0, fixed_penalty: 150.0 },
      { id: "STANDARD_WH", name: "Entrepôt Régional Sud-Ouest (B2B)", lat: 44.8378, lng: -0.5792, priority: 1, tolerance: 120, per_min: 1.5, tolerance_min: 120, penalty_per_min: 1.5, fixed_penalty: 50.0 }
    ],
    llm_system_prompt: "Tu es le Superviseur IA d'une Tour de Contrôle Fret. Analyse le retard, le trafic Azure Maps, la conformité RSE (KQL) et les pénalités contractuelles SLA. Ne cite jamais le nom du conducteur (DriverToken uniquement)."
  },

  TAXITOUR: {
    domain_key: "TAXITOUR",
    brand_name: "TaxiTour — Régulation Flotte",
    vehicle_singular: "Voiture",
    vehicle_plural: "Voitures",
    vehicle_prefix: "TAXI",
    vehicle_icon: "fa-taxi",
    travel_mode: "car",
    cargo_label: "Course / Gamme",
    hub_label: "Station / Hub",
    driver_label: "Chauffeur",
    sla_matrix: {
      "3": { tolerance: 0, per_min: 5.0, fixed: 80.0, desc: "Ex: Transfert VIP Aéroport CDG/Orly, Gare TGV" },
      "2": { tolerance: 10, per_min: 2.5, fixed: 30.0, desc: "Ex: Berline Affaires, Navette Gare" },
      "1": { tolerance: 15, per_min: 1.0, fixed: 15.0, desc: "Ex: Course urbaine immédiate" }
    },
    extra_fee: {
      threshold_min: 60,
      amount: 60.0,
      label: "Affrètement d'un véhicule partenaire de relais"
    },
    cost_pillars: [
      {
        title: "Perte de correspondance Avion / Train TGV (P3 Sensible)",
        desc: "Sur un transfert vers Roissy-CDG, Orly ou une gare TGV, le créneau d'embarquement est incompressible. Dépasser la tolérance expose la centrale à des frais de dédommagement contractuel auprès des entreprises, hôtels partenaires ou conciergeries VIP."
      },
      {
        title: "Frais de réallocation & approche à vide (fixed)",
        desc: "Lorsqu'un véhicule est immobilisé dans un bouchon (périphérique, travaux voirie), le régulateur doit réaffecter la course en urgence à une autre voiture libre à proximité, entraînant la perte de la course initiale et le coût d'approche à vide du second chauffeur."
      },
      {
        title: "Geste commercial & pénalité d'attente client (per_min)",
        desc: "Au-delà de la franchise d'approche (0 min en VIP, 10 min en Affaires, 15 min en Urbain), chaque minute de retard supplémentaire déclenche une remise tarifaire proportionnelle facturée à l'exploitant."
      },
      {
        title: "Affrètement d'un véhicule partenaire de relais (extra_fee à +60 min)",
        desc: "Si une crevaison, une panne mécanique ou un blocage majeur dépasse 60 minutes, la centrale doit sous-traiter la prise en charge à un partenaire externe au tarif d'urgence (+60,00 €)."
      }
    ],
    worked_example: {
      title: "Exemple chiffré : TAXI-01 — Transfert VIP Aéroport Paris-CDG (P3) avec +50 min de retard",
      steps: [
        "Minutes facturables : 50 min − 0 min (franchise P3) = 50 min",
        "Pénalité proportionnelle : 50 min × 5,00 €/min = 250,00 €",
        "Forfait de réallocation d'urgence : + 80,00 €"
      ],
      total: "Total calculé : 330,00 € (> 300,00 € seuil HITL → Escalade au régulateur pour valider l'envoi d'une berline VIP de relais)."
    },
    cargo_types: [
      "Transfert VIP Aéroport",
      "Berline Affaires",
      "Voiture PMR (Mobilité Réduite)",
      "Course Urbaine Immédiate",
      "Navette Gare TGV"
    ],
    depots: [
      { id: "HUB_CDG", name: "Paris — Aéroport CDG (Terminal 2E / VIP)", lat: 49.0097, lng: 2.5479, priority: 3, tolerance: 0, per_min: 12.0, tolerance_min: 0, penalty_per_min: 12.0, fixed_penalty: 250.0 },
      { id: "HUB_ORLY", name: "Paris — Aéroport Orly (Orly 4)", lat: 48.7262, lng: 2.3652, priority: 3, tolerance: 5, per_min: 10.0, tolerance_min: 5, penalty_per_min: 10.0, fixed_penalty: 200.0 },
      { id: "HUB_LYON", name: "Lyon — Gare Part-Dieu & Saint-Exupéry", lat: 45.7256, lng: 5.0811, priority: 3, tolerance: 5, per_min: 10.0, tolerance_min: 5, penalty_per_min: 10.0, fixed_penalty: 200.0 },
      { id: "HUB_MARSEILLE", name: "Marseille — Saint-Charles & Marignane", lat: 43.4393, lng: 5.2214, priority: 2, tolerance: 15, per_min: 4.0, tolerance_min: 15, penalty_per_min: 4.0, fixed_penalty: 80.0 },
      { id: "HUB_BORDEAUX", name: "Bordeaux — Gare Saint-Jean & Mérignac", lat: 44.8283, lng: -0.7156, priority: 2, tolerance: 15, per_min: 4.0, tolerance_min: 15, penalty_per_min: 4.0, fixed_penalty: 80.0 },
      { id: "HUB_NICE", name: "Nice — Promenade des Anglais & NCE T2", lat: 43.6584, lng: 7.2159, priority: 3, tolerance: 0, per_min: 12.0, tolerance_min: 0, penalty_per_min: 12.0, fixed_penalty: 250.0 },
      { id: "GARE_LYON", name: "Paris — Gare de Lyon / La Défense", lat: 48.8443, lng: 2.3744, priority: 1, tolerance: 30, per_min: 1.0, tolerance_min: 30, penalty_per_min: 1.0, fixed_penalty: 25.0 }
    ],
    llm_system_prompt: "Tu es le Régulateur IA de TaxiTour. Analyse le retard d'approche client, l'état du trafic urbain Azure Maps, le temps de conduite légal du chauffeur et les pénalités de prise en charge. Ne cite jamais le nom réel du chauffeur (DriverToken uniquement). Propose la réallocation à une voiture proche ou le maintien de la course."
  },

  CARVISITE: {
    domain_key: "CARVISITE",
    brand_name: "CarVisite — Circuits France",
    vehicle_singular: "Car",
    vehicle_plural: "Cars",
    vehicle_prefix: "BUS",
    vehicle_icon: "fa-bus",
    travel_mode: "bus",
    cargo_label: "Circuit Touristique",
    hub_label: "Escale / Monument",
    driver_label: "Chauffeur-Guide",
    sla_matrix: {
      "3": { tolerance: 5, per_min: 8.0, fixed: 120.0, desc: "Ex: Monuments horodatés (Tour Eiffel, Louvre)" },
      "2": { tolerance: 15, per_min: 4.0, fixed: 60.0, desc: "Ex: Excursion avec guide-conférencier" },
      "1": { tolerance: 30, per_min: 2.0, fixed: 30.0, desc: "Ex: Circuit panoramique urbain (Hop-On / Hop-Off)" }
    },
    extra_fee: {
      threshold_min: 90,
      amount: 180.0,
      label: "Mobilisation d'un autocar de relais"
    },
    cost_pillars: [
      {
        title: "Perte de créneau horodaté monument / musée (P3 Sensible)",
        desc: "Une entrée de groupe réservée (Tour Eiffel, Musée du Louvre, Cité du Vin, Mucem) a une fenêtre stricte. Dépasser cette tolérance oblige à racheter des billets ou à payer des frais de replanification."
      },
      {
        title: "Dépassement de forfait stationnement autocar (PASS Autocar / FPS)",
        desc: "Les emplacements de dépose/reprise en zone centrale (arrondissements 1 à 11 et Étoile à Paris) sont limités dans le temps, avec un Forfait de Post-Stationnement (FPS « car ») pouvant atteindre 297 € en cas de dépassement non couvert."
      },
      {
        title: "Dédommagement commercial passagers (B2C / Tour-Opérateur)",
        desc: "Remboursement partiel des billets (15 % à 30 %) ou émission de bons d'achat lorsqu'une escale majeure du circuit est annulée ou fortement écourtée."
      },
      {
        title: "Mobilisation d'un autocar de relais (extra_fee à +90 min)",
        desc: "Si une panne, une climatisation HS ou la coupure légale RSE de 45 min bloque le car au-delà du seuil critique (90 min), l'exploitant doit envoyer un autocar de remplacement (+180,00 €)."
      }
    ],
    worked_example: {
      title: "Exemple chiffré : BUS-01 — Paris Circuit Royal / Tour Eiffel (P3) avec +35 min de retard",
      steps: [
        "Minutes facturables : 35 min − 5 min (franchise P3) = 30 min",
        "Pénalité proportionnelle : 30 min × 8,00 €/min = 240,00 €",
        "Forfait de réorganisation d'escale / rebooking : + 120,00 €"
      ],
      total: "Total calculé : 360,00 € (> 300,00 € seuil HITL → Escalade au régulateur pour arbitrer le shunt d'une escale ou le remboursement passagers)."
    },
    cargo_types: [
      "Paris Grand Tour (Opéra - Louvre - Champs-Élysées - Eiffel)",
      "Paris Rive Gauche & Montmartre (Notre-Dame - Sacré-Cœur)",
      "Lyon Patrimoine (Bellecour - Tête d'Or - Confluences)",
      "Marseille Littoral (Vieux-Port - Corniche - Mucem)",
      "Bordeaux Grand Tour (Quinconces - Miroir d'Eau - Cité du Vin)",
      "Nice Côte d'Azur (Promenade des Anglais - Masséna - Port)"
    ],
    depots: [
      { id: "ESCALE_EIFFEL", name: "Paris — Trocadéro / Tour Eiffel", lat: 48.8584, lng: 2.2945, priority: 3, tolerance: 5, per_min: 8.0, tolerance_min: 5, penalty_per_min: 8.0, fixed_penalty: 120.0 },
      { id: "ESCALE_LOUVRE", name: "Paris — Musée du Louvre / Rivoli", lat: 48.8606, lng: 2.3376, priority: 3, tolerance: 10, per_min: 6.0, tolerance_min: 10, penalty_per_min: 6.0, fixed_penalty: 90.0 },
      { id: "ESCALE_LYON", name: "Lyon — Place Bellecour / Confluences", lat: 45.7578, lng: 4.8320, priority: 2, tolerance: 15, per_min: 4.0, tolerance_min: 15, penalty_per_min: 4.0, fixed_penalty: 60.0 },
      { id: "ESCALE_MARSEILLE", name: "Marseille — Vieux-Port / Mucem", lat: 43.2951, lng: 5.3744, priority: 2, tolerance: 15, per_min: 4.0, tolerance_min: 15, penalty_per_min: 4.0, fixed_penalty: 60.0 },
      { id: "ESCALE_BORDEAUX", name: "Bordeaux — Quinconces / Cité du Vin", lat: 44.8412, lng: -0.5700, priority: 1, tolerance: 15, per_min: 3.5, tolerance_min: 15, penalty_per_min: 3.5, fixed_penalty: 50.0 },
      { id: "ESCALE_NICE", name: "Nice — Promenade des Anglais / Port", lat: 43.6952, lng: 7.2653, priority: 2, tolerance: 15, per_min: 4.0, tolerance_min: 15, penalty_per_min: 4.0, fixed_penalty: 60.0 }
    ],
    llm_system_prompt: "Tu es le Coordinateur IA de CarVisite (circuits touristiques en autocar dans les grandes villes de France). Analyse les retards aux escales monuments, les créneaux de dépose autocar, le trafic Azure Maps et le temps de conduite RSE du chauffeur. Ne cite jamais de données nominatives (DriverToken uniquement)."
  }
};

let activeTerms = {
  singular: "Camion",
  plural: "Camions",
  prefix: "TRUCK",
  cargo: "Fret",
  hub: "Entrepôt / Quai"
};

function escapeRegExp(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

export function readCurrentSlaMatrixFromUI() {
  const readNum = (id, fallback) => {
    const el = document.getElementById(id);
    if (!el) return fallback;
    const val = parseFloat(el.value);
    return Number.isFinite(val) ? val : fallback;
  };
  return {
    "3": {
      tolerance: readNum('rule-tol-p3', 0),
      per_min: readNum('rule-min-p3', 15.0),
      fixed: readNum('rule-fix-p3', 500.0),
      desc: document.getElementById('rule-desc-p3')?.innerText || ""
    },
    "2": {
      tolerance: readNum('rule-tol-p2', 30),
      per_min: readNum('rule-min-p2', 5.0),
      fixed: readNum('rule-fix-p2', 150.0),
      desc: document.getElementById('rule-desc-p2')?.innerText || ""
    },
    "1": {
      tolerance: readNum('rule-tol-p1', 120),
      per_min: readNum('rule-min-p1', 1.5),
      fixed: readNum('rule-fix-p1', 50.0),
      desc: document.getElementById('rule-desc-p1')?.innerText || ""
    }
  };
}

function renderDomainSlaExplanation(preset) {
  const card = document.getElementById('domain-sla-explanation-card');
  if (!card || !preset) return;

  const pillars = Array.isArray(preset.cost_pillars) ? preset.cost_pillars : [];
  const example = preset.worked_example || null;
  const extra = preset.extra_fee || { threshold_min: 120, amount: 250, label: "Surcoût critique" };
  const safeIcon = sanitizeIconClass(preset.vehicle_icon, 'fa-scale-balanced');
  const safeExtraAmount = Number.isFinite(Number(extra.amount)) ? Number(extra.amount).toFixed(0) : '0';
  const safeExtraMin = Number.isFinite(Number(extra.threshold_min)) ? Number(extra.threshold_min) : 0;
  const safeSteps = example && Array.isArray(example.steps) ? example.steps : [];

  card.innerHTML = `
    <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-2 border-b border-indigo-100 pb-3">
      <div class="flex items-center gap-3">
        <div class="w-9 h-9 rounded-xl bg-indigo-50 border border-indigo-200 flex items-center justify-center text-indigo-700 shrink-0">
          <i class="fa-solid ${safeIcon}"></i>
        </div>
        <div>
          <h3 class="font-bold text-slate-900 text-sm">Règles Métier &amp; Méthode de Calcul des Pénalités (${escapeHtml(preset.brand_name)})</h3>
          <p class="text-[11px] text-slate-500">Comprendre comment l'Agent FinOps chiffre chaque retard et déclenche l'arbitrage humain (HITL).</p>
        </div>
      </div>
      <span class="px-3 py-1 rounded-full bg-indigo-50 text-indigo-800 border border-indigo-200 font-mono font-bold text-[10px] shrink-0">
        Surcoût critique : +${safeExtraAmount} € dès +${safeExtraMin} min
      </span>
    </div>

    <div class="p-3 rounded-xl bg-slate-900 text-cyan-200 font-mono text-xs flex flex-wrap items-center justify-between gap-2">
      <span><strong class="text-white">Formule SLA :</strong> Coût = max(0, Retard_Total − Franchise) × Tarif_Minute + Forfait + Surcoût_Critique</span>
      <span class="text-[10px] text-amber-300">Escalade HITL si Coût &gt; Seuil HITL (300 €)</span>
    </div>

    <div class="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs">
      ${pillars.map((p, idx) => `
        <div class="p-3.5 rounded-xl bg-slate-50 border border-slate-200/90 space-y-1">
          <div class="font-bold text-slate-900 flex items-center gap-2">
            <span class="w-5 h-5 rounded-full bg-indigo-600 text-white font-mono text-[10px] flex items-center justify-center shrink-0">${idx + 1}</span>
            <span>${escapeHtml(p.title)}</span>
          </div>
          <p class="text-slate-600 leading-relaxed pl-7">${escapeHtml(p.desc)}</p>
        </div>
      `).join('')}
    </div>

    ${example ? `
      <div class="p-4 rounded-xl bg-amber-50/70 border border-amber-200 space-y-2 text-xs">
        <div class="font-bold text-amber-950 flex items-center gap-2">
          <i class="fa-solid fa-calculator text-amber-600"></i>
          <span>${escapeHtml(example.title)}</span>
        </div>
        <ol class="list-decimal list-inside space-y-1 text-slate-700 font-mono text-[11px] pl-1">
          ${safeSteps.map(s => `<li>${escapeHtml(s)}</li>`).join('')}
        </ol>
        <div class="pt-1 border-t border-amber-200/80 font-bold text-rose-700">
          ${escapeHtml(example.total)}
        </div>
      </div>
    ` : ''}
  `;
}

function resetLocalOperationalState() {
  state.FLEET_MAP = {};
  state.pendingArbitrations = [];
  state.resolvedHistory = [];
  state.usageHistory = [];
  state.filteredUsageTotals = { prompt: 0, completion: 0, total: 0 };
  if (state.selectedUsageIds && typeof state.selectedUsageIds.clear === 'function') {
    state.selectedUsageIds.clear();
  }

  clearAllMapLayers();

  const logsContainer = document.getElementById('logs-container');
  if (logsContainer) logsContainer.innerHTML = '';

  const activeCard = document.getElementById('active-event-card');
  if (activeCard) {
    activeCard.className = "p-4 rounded-xl bg-slate-50 border border-slate-200 text-xs text-slate-500 italic";
    activeCard.innerText = "Base réinitialisée — En attente des signaux du nouveau métier...";
  }

  ['total-events-count', 'auto-resolved-count', 'human-arbitrage-count', 'kpi-total-tokens', 'nav-hitl-badge', 'nav-history-badge', 'nav-fleet-count'].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.innerText = "0";
  });

  document.dispatchEvent(new CustomEvent('domainDataPurged'));
}

function updateActiveDomainIndicators(domainKey, preset) {
  const key = String(domainKey || "FRET").toUpperCase();
  const icon = sanitizeIconClass(preset && preset.vehicle_icon, "fa-truck");

  const pluralUpper = String((preset && preset.vehicle_plural) || "CAMIONS").toUpperCase();
  const themes = {
    FRET: {
      shortLabel: "FRET",
      fullLabel: "MÉTIER : FRET (CAMIONS)",
      badgeClass: "bg-cyan-50 text-cyan-800 border-cyan-200",
      topClass: "bg-cyan-50 border-cyan-200 text-cyan-900",
      activeBtnId: "btn-preset-domain-fret",
      activeBtnClass: "px-3 py-1.5 rounded-xl bg-cyan-600 text-white border-2 border-cyan-700 font-extrabold shadow-md ring-2 ring-cyan-200 transition cursor-pointer flex items-center gap-1.5"
    },
    TAXITOUR: {
      shortLabel: "TAXITOUR",
      fullLabel: "MÉTIER : TAXITOUR (VOITURES)",
      badgeClass: "bg-amber-50 text-amber-800 border-amber-300",
      topClass: "bg-amber-50 border-amber-300 text-amber-950",
      activeBtnId: "btn-preset-domain-taxitour",
      activeBtnClass: "px-3 py-1.5 rounded-xl bg-amber-500 text-white border-2 border-amber-600 font-extrabold shadow-md ring-2 ring-amber-200 transition cursor-pointer flex items-center gap-1.5"
    },
    CARVISITE: {
      shortLabel: "CARVISITE",
      fullLabel: "MÉTIER : CARVISITE (CARS)",
      badgeClass: "bg-indigo-50 text-indigo-800 border-indigo-300",
      topClass: "bg-indigo-50 border-indigo-300 text-indigo-950",
      activeBtnId: "btn-preset-domain-carvisite",
      activeBtnClass: "px-3 py-1.5 rounded-xl bg-indigo-600 text-white border-2 border-indigo-700 font-extrabold shadow-md ring-2 ring-indigo-200 transition cursor-pointer flex items-center gap-1.5"
    },
    HELICO: {
      shortLabel: "HÉLICO VIP",
      fullLabel: `MÉTIER : HÉLICO VIP (${pluralUpper})`,
      badgeClass: "bg-sky-50 text-sky-800 border-sky-300",
      topClass: "bg-sky-50 border-sky-300 text-sky-950",
      activeBtnId: "btn-preset-domain-helico",
      activeBtnClass: "px-3 py-1.5 rounded-xl bg-sky-600 text-white border-2 border-sky-700 font-extrabold shadow-md ring-2 ring-sky-200 transition cursor-pointer flex items-center gap-1.5"
    },
    MEDICAL: {
      shortLabel: "SANTÉ",
      fullLabel: `MÉTIER : SANTÉ (${pluralUpper})`,
      badgeClass: "bg-emerald-50 text-emerald-800 border-emerald-300",
      topClass: "bg-emerald-50 border-emerald-300 text-emerald-950",
      activeBtnId: "",
      activeBtnClass: ""
    },
    ASCENSEUR: {
      shortLabel: "SAV / ASTREINTE",
      fullLabel: `MÉTIER : SAV (${pluralUpper})`,
      badgeClass: "bg-purple-50 text-purple-800 border-purple-300",
      topClass: "bg-purple-50 border-purple-300 text-purple-950",
      activeBtnId: "",
      activeBtnClass: ""
    },
    MARITIME: {
      shortLabel: "MARITIME",
      fullLabel: `MÉTIER : MARITIME (${pluralUpper})`,
      badgeClass: "bg-blue-50 text-blue-800 border-blue-300",
      topClass: "bg-blue-50 border-blue-300 text-blue-950",
      activeBtnId: "",
      activeBtnClass: ""
    }
  };

  const cfg = themes[key] || {
    shortLabel: key,
    fullLabel: `MÉTIER : ${key} (${pluralUpper})`,
    badgeClass: "bg-cyan-50 text-cyan-800 border-cyan-200",
    topClass: "bg-cyan-50 border-cyan-200 text-cyan-900",
    activeBtnId: "",
    activeBtnClass: ""
  };

  const sideBadge = document.getElementById("sidebar-active-domain-badge");
  if (sideBadge) {
    sideBadge.innerText = cfg.shortLabel;
    sideBadge.className = `inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-[10px] font-mono font-bold border ${cfg.badgeClass}`;
  }

  const topBadge = document.getElementById("topbar-active-domain-badge");
  const topIcon = document.getElementById("topbar-active-domain-icon");
  const topLabel = document.getElementById("topbar-active-domain-label");
  if (topBadge) topBadge.className = `inline-flex items-center gap-2 px-3 py-1 rounded-xl border font-mono font-bold text-[11px] shrink-0 ${cfg.topClass}`;
  if (topIcon) topIcon.className = `fa-solid ${icon}`;
  if (topLabel) topLabel.innerText = cfg.fullLabel;

  const buttonsMeta = [
    { id: "btn-preset-domain-fret", icon: "fa-truck tpl-fixed-truck", iconColor: "text-cyan-700", label: "Mode Fret (Camions)", inactive: "px-3 py-1.5 rounded-xl bg-slate-100 hover:bg-slate-200 text-slate-700 border border-slate-300 font-bold transition cursor-pointer flex items-center gap-1.5 opacity-75 hover:opacity-100" },
    { id: "btn-preset-domain-taxitour", icon: "fa-taxi tpl-fixed-taxi", iconColor: "text-amber-600", label: "Mode TaxiTour (Voitures)", inactive: "px-3 py-1.5 rounded-xl bg-amber-50 hover:bg-amber-100 text-amber-900 border border-amber-300 font-bold transition cursor-pointer flex items-center gap-1.5 opacity-75 hover:opacity-100" },
    { id: "btn-preset-domain-carvisite", icon: "fa-bus tpl-fixed-bus", iconColor: "text-indigo-600", label: "Mode CarVisite (Tours Villes)", inactive: "px-3 py-1.5 rounded-xl bg-indigo-50 hover:bg-indigo-100 text-indigo-900 border border-indigo-300 font-bold transition cursor-pointer flex items-center gap-1.5 opacity-75 hover:opacity-100" },
    { id: "btn-preset-domain-helico", icon: "fa-helicopter tpl-fixed-helico", iconColor: "text-sky-600", label: "Mode Hélico VIP (Hélicoptères)", inactive: "px-3 py-1.5 rounded-xl bg-sky-50 hover:bg-sky-100 text-sky-900 border border-sky-300 font-bold transition cursor-pointer flex items-center gap-1.5 opacity-75 hover:opacity-100" }
  ];

  buttonsMeta.forEach((b) => {
    const btn = document.getElementById(b.id);
    if (!btn) return;
    if (b.id === cfg.activeBtnId) {
      btn.className = cfg.activeBtnClass;
      btn.innerHTML = `<i data-no-domain-replace="true" class="fa-solid ${b.icon}"></i> <span>${b.label}</span> <span class="ml-1 px-1.5 py-0.2 rounded bg-white/25 text-[10px]">✓ Actif</span>`;
    } else {
      btn.className = b.inactive;
      btn.innerHTML = `<i data-no-domain-replace="true" class="fa-solid ${b.icon} ${b.iconColor}"></i> <span>${b.label}</span>`;
    }
  });
}

export function applyDomainProfileToUI(profile) {
  if (!profile) return;
  const domainKey = String(profile.domain_key || "FRET").toUpperCase();
  const basePreset = DOMAIN_PRESETS[domainKey] || DOMAIN_PRESETS.FRET;
  const enrichedProfile = {
    ...basePreset,
    ...profile,
    depots: (Array.isArray(profile.depots) && profile.depots.length > 0)
      ? profile.depots
      : (basePreset.depots || []),
    sla_matrix: (profile.sla_matrix && Object.keys(profile.sla_matrix).length > 0)
      ? profile.sla_matrix
      : basePreset.sla_matrix,
    cost_pillars: (Array.isArray(profile.cost_pillars) && profile.cost_pillars.length > 0)
      ? profile.cost_pillars
      : basePreset.cost_pillars,
    worked_example: profile.worked_example || basePreset.worked_example,
    extra_fee: profile.extra_fee || basePreset.extra_fee
  };
  state.domainProfile = enrichedProfile;

  const nextSing = (enrichedProfile.vehicle_singular || "Camion").trim();
  const nextPlur = (enrichedProfile.vehicle_plural || "Camions").trim();
  const nextPrefix = (enrichedProfile.vehicle_prefix || "TRUCK").trim().toUpperCase();
  const nextIcon = enrichedProfile.vehicle_icon || "fa-truck";
  const nextCargo = (enrichedProfile.cargo_label || "Fret").trim();
  const nextHub = (enrichedProfile.hub_label || "Entrepôt / Quai").trim();

  // 1. Titre principal & formulaire
  const titleEl = document.getElementById('company-title');
  if (titleEl && enrichedProfile.brand_name) {
    titleEl.innerText = enrichedProfile.brand_name;
    document.title = `${enrichedProfile.brand_name} - Supervision Temps Réel`;
  }

  const brandInput = document.getElementById('domain-brand-name');
  if (brandInput && enrichedProfile.brand_name) brandInput.value = enrichedProfile.brand_name;
  const singInput = document.getElementById('domain-vehicle-singular');
  if (singInput) singInput.value = nextSing;
  const plurInput = document.getElementById('domain-vehicle-plural');
  if (plurInput) plurInput.value = nextPlur;
  const prefInput = document.getElementById('domain-vehicle-prefix');
  if (prefInput) prefInput.value = nextPrefix;
  const iconSelect = document.getElementById('domain-vehicle-icon');
  if (iconSelect) iconSelect.value = nextIcon;
  const cargoInput = document.getElementById('domain-cargo-label');
  if (cargoInput) cargoInput.value = nextCargo;
  const hubInput = document.getElementById('domain-hub-label');
  if (hubInput) hubInput.value = nextHub;
  const promptInput = document.getElementById('domain-llm-prompt');
  if (promptInput && enrichedProfile.llm_system_prompt) promptInput.value = enrichedProfile.llm_system_prompt;

  // 2. Mise à jour des champs de la Matrice de Pénalités SLA (P3, P2, P1) & fiche explicative
  const sla = enrichedProfile.sla_matrix || {};
  ["3", "2", "1"].forEach((prio) => {
    const row = sla[prio] || basePreset.sla_matrix[prio];
    if (!row) return;
    const tolEl = document.getElementById(`rule-tol-p${prio}`);
    const minEl = document.getElementById(`rule-min-p${prio}`);
    const fixEl = document.getElementById(`rule-fix-p${prio}`);
    const descEl = document.getElementById(`rule-desc-p${prio}`);
    if (tolEl && row.tolerance !== undefined) tolEl.value = row.tolerance;
    if (minEl && row.per_min !== undefined) minEl.value = Number(row.per_min).toFixed(2);
    if (fixEl && row.fixed !== undefined) fixEl.value = Number(row.fixed).toFixed(2);
    if (descEl && (row.desc || basePreset.sla_matrix[prio]?.desc)) {
      descEl.innerText = row.desc || basePreset.sla_matrix[prio].desc;
    }
  });

  if (!window.__MAIN_HANDLES_DOMAIN_BOOT__) {
    renderDomainSlaExplanation(enrichedProfile);
  }
  updateActiveDomainIndicators(domainKey, enrichedProfile);

  // 3. Mise à jour des icônes véhicules dynamiques dans le DOM (sans écraser les cartes de modèles ni les sélecteurs)
  const vehicleIconClasses = [
    'fa-truck',
    'fa-taxi',
    'fa-bus',
    'fa-helicopter',
    'fa-truck-medical',
    'fa-van-shuttle',
    'fa-ship',
    'fa-truck-moving',
    'fa-bolt',
    'fa-shield-halved',
    'fa-truck-fast',
    'fa-car-burst',
    'fa-train'
  ];
  const safeNextIcon = sanitizeIconClass ? sanitizeIconClass(nextIcon) : nextIcon;
  document.querySelectorAll(vehicleIconClasses.map((c) => `i.${c}`).join(', ')).forEach((el) => {
    if (
      el.hasAttribute('data-no-domain-replace') ||
      el.closest('[data-no-domain-replace], #wizard-card-1, .wizard-tpl-card, #modal-domain-switch, #domain-sla-explanation-card')
    ) {
      return;
    }
    el.classList.remove(...vehicleIconClasses);
    el.classList.add(safeNextIcon);
  });

  // 4. Remplacement bidirectionnel basé sur les termes actifs précédents
  const rules = [
    [new RegExp(`\\bSimuler Mon ${escapeRegExp(activeTerms.singular)}\\b`, 'g'), `Simuler ${nextSing === 'Voiture' ? 'Ma' : 'Mon'} ${nextSing}`],
    [new RegExp(`\\bSimuler Ma ${escapeRegExp(activeTerms.singular)}\\b`, 'g'), `Simuler ${nextSing === 'Voiture' ? 'Ma' : 'Mon'} ${nextSing}`],
    [new RegExp(`\\b${escapeRegExp(activeTerms.plural)}\\b`, 'g'), nextPlur],
    [new RegExp(`\\b${escapeRegExp(activeTerms.plural.toLowerCase())}\\b`, 'g'), nextPlur.toLowerCase()],
    [new RegExp(`\\b${escapeRegExp(activeTerms.singular)}\\b`, 'g'), nextSing],
    [new RegExp(`\\b${escapeRegExp(activeTerms.singular.toLowerCase())}\\b`, 'g'), nextSing.toLowerCase()],
    [new RegExp(`\\b${escapeRegExp(activeTerms.prefix)}-`, 'g'), `${nextPrefix}-`],
    [new RegExp(escapeRegExp(activeTerms.hub), 'g'), nextHub],
    [new RegExp(`\\b${escapeRegExp(activeTerms.cargo)}\\b`, 'g'), nextCargo]
  ];

  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  let node;
  while ((node = walker.nextNode())) {
    const parentTag = node.parentElement ? node.parentElement.tagName : '';
    if (parentTag === 'SCRIPT' || parentTag === 'STYLE' || parentTag === 'TEXTAREA') continue;
    if (node.parentElement && (node.parentElement.closest('#domain-sla-explanation-card') || node.parentElement.closest('#modal-domain-switch') || node.parentElement.closest('[data-no-domain-replace]'))) continue;
    if (!node.nodeValue || !node.nodeValue.trim()) continue;
    let updated = node.nodeValue;
    rules.forEach(([regex, replacement]) => {
      updated = updated.replace(regex, replacement);
    });
    if (updated !== node.nodeValue) node.nodeValue = updated;
  }

  document.querySelectorAll('input[placeholder]').forEach((inp) => {
    let ph = inp.getAttribute('placeholder');
    rules.forEach(([regex, replacement]) => {
      ph = ph.replace(regex, replacement);
    });
    inp.setAttribute('placeholder', ph);
  });

  // 5. Le tableau #depot-table-body (7 colonnes avec Coords GPS) et #sim-destination
  //    sont pilotés exclusivement par syncDepotsTableToDomain() dans js/main.js.

  // 6. Redessiner immédiatement les marqueurs GPS sur les 3 cartes avec la nouvelle icône
  if (state.FLEET_MAP) {
    Object.values(state.FLEET_MAP).forEach((t) => {
      if (t.status !== 'maintenance') {
        updateTruckMarker(t);
        updateFullscreenTruckMarker(t);
      }
    });
  }
  if (Array.isArray(state.pendingArbitrations)) {
    state.pendingArbitrations.forEach((item) => updateHitlTruckMarker(item));
  }

  activeTerms = {
    singular: nextSing,
    plural: nextPlur,
    prefix: nextPrefix,
    cargo: nextCargo,
    hub: nextHub
  };
}

function openDomainSwitchModal(profileObj, counts) {
  return new Promise((resolve) => {
    const modal = document.getElementById('modal-domain-switch');
    if (!modal) {
      resolve('purge');
      return;
    }

    const titleEl = document.getElementById('modal-domain-title');
    const iconEl = document.getElementById('modal-domain-icon');
    const fleetEl = document.getElementById('modal-domain-count-fleet');
    const hitlEl = document.getElementById('modal-domain-count-hitl');
    const histEl = document.getElementById('modal-domain-count-hist');

    if (titleEl) titleEl.innerText = profileObj.brand_name || 'Nouveau Profil';
    if (iconEl) iconEl.className = `fa-solid ${profileObj.vehicle_icon || 'fa-truck'}`;
    if (fleetEl) fleetEl.innerText = String(counts.fleet);
    if (hitlEl) hitlEl.innerText = String(counts.hitl);
    if (histEl) histEl.innerText = String(counts.history);

    const btnPurge = document.getElementById('btn-domain-modal-purge');
    const btnKeep = document.getElementById('btn-domain-modal-keep');
    const btnCancel = document.getElementById('btn-domain-modal-cancel');
    const btnClose = document.getElementById('btn-domain-modal-close');

    const cleanup = (choice) => {
      modal.classList.add('hidden');
      btnPurge?.removeEventListener('click', onPurge);
      btnKeep?.removeEventListener('click', onKeep);
      btnCancel?.removeEventListener('click', onCancel);
      btnClose?.removeEventListener('click', onCancel);
      modal.removeEventListener('click', onBackdrop);
      document.removeEventListener('keydown', onKeydown);
      resolve(choice);
    };

    const onPurge = () => cleanup('purge');
    const onKeep = () => cleanup('keep');
    const onCancel = () => cleanup('cancel');
    const onBackdrop = (e) => { if (e.target === modal) cleanup('cancel'); };
    const onKeydown = (e) => { if (e.key === 'Escape') cleanup('cancel'); };

    btnPurge?.addEventListener('click', onPurge);
    btnKeep?.addEventListener('click', onKeep);
    btnCancel?.addEventListener('click', onCancel);
    btnClose?.addEventListener('click', onCancel);
    modal.addEventListener('click', onBackdrop);
    document.addEventListener('keydown', onKeydown);

    modal.classList.remove('hidden');
  });
}

export async function saveDomainProfileToApi(
  profileObj,
  askPurgeConfirmation = true,
  explicitPurgeChoice = null
) {
  let purgeRequested = false;

  if (explicitPurgeChoice !== null && explicitPurgeChoice !== undefined) {
    purgeRequested = Boolean(explicitPurgeChoice);
  } else if (askPurgeConfirmation) {
    const fleetCount = Object.keys(state.FLEET_MAP || {}).length;
    const hitlCount = (state.pendingArbitrations || []).length;
    const historyCount = (state.resolvedHistory || []).length + (state.usageHistory || []).length;

    if (fleetCount + hitlCount + historyCount > 0) {
      const userChoice = await openDomainSwitchModal(profileObj, {
        fleet: fleetCount,
        hitl: hitlCount,
        history: historyCount
      });
      if (userChoice === 'cancel') return false;
      purgeRequested = (userChoice === 'purge');
    }
  }

  try {
    const token = await getAuthToken().catch(() => null);
    const headers = { 'Content-Type': 'application/json' };
    if (token) headers['Authorization'] = `Bearer ${token}`;

    const res = await fetch('/api/settings/domain', {
      method: 'POST',
      headers,
      body: JSON.stringify({ ...profileObj, purge_previous_data: purgeRequested })
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();

    if (purgeRequested) {
      resetLocalOperationalState();
    }

    applyDomainProfileToUI(data.profile || profileObj);
    fitMapToActiveDomain();

    if (purgeRequested) {
      showNotification(
        `Profil '${profileObj.brand_name}' activé — ancienne flotte purgée (${data.deleted_count || 0} doc.) et 30 unités positionnées sur les corridors.`,
        "success"
      );
    } else {
      showNotification(`Profil '${profileObj.brand_name}' activé à chaud sur toute la plateforme.`, "success");
    }
    return true;
  } catch (err) {
    if (purgeRequested) {
      resetLocalOperationalState();
    }
    applyDomainProfileToUI(profileObj);
    fitMapToActiveDomain();
    showNotification(`Profil appliqué localement (API: ${err.message}).`, "warn");
    return false;
  }
}

export async function initDomainController() {
  if (!window.__MAIN_HANDLES_DOMAIN_BOOT__) {
    renderDomainSlaExplanation(DOMAIN_PRESETS.FRET);
  }

  const readDepotsSnapshotFromDom = () => {
    const tbody = document.getElementById('depot-table-body');
    if (!tbody) return null;
    const rows = Array.from(tbody.querySelectorAll('tr')).map((tr) => {
      const id = (tr.querySelector('[data-depot-field="id"]')?.value || '').trim().toUpperCase();
      if (!id) return null;
      const name = (tr.querySelector('[data-depot-field="name"]')?.value || '').trim();
      const coordsRaw = (tr.querySelector('[data-depot-field="coords"]')?.value || '').trim();
      const parts = coordsRaw.split(/[;,]/).map((s) => parseFloat(s.trim()));
      const hasValidCoords =
        parts.length >= 2 &&
        Number.isFinite(parts[0]) &&
        Number.isFinite(parts[1]) &&
        Math.abs(parts[0]) <= 90 &&
        Math.abs(parts[1]) <= 180;
      const prevDepot = (state.domainProfile?.depots || []).find(
        (d) => String(d?.id || '').toUpperCase() === id
      );
      const lat = hasValidCoords ? Number(parts[0].toFixed(6)) : Number(prevDepot?.lat ?? 48.8566);
      const lng = hasValidCoords ? Number(parts[1].toFixed(6)) : Number(prevDepot?.lng ?? 2.3522);
      const priority = parseInt(tr.querySelector('[data-depot-field="priority"]')?.value || '1', 10) || 1;
      const tolerance = parseFloat(tr.querySelector('[data-depot-field="tolerance"]')?.value || '0') || 0;
      const perMin = parseFloat(tr.querySelector('[data-depot-field="per_min"]')?.value || '0') || 0;
      return {
        id,
        name,
        lat,
        lng,
        priority,
        tolerance,
        per_min: perMin,
        tolerance_min: tolerance,
        penalty_per_min: perMin,
        fixed_penalty: prevDepot?.fixed_penalty ?? (priority === 3 ? 500.0 : priority === 2 ? 150.0 : 50.0)
      };
    }).filter(Boolean);
    return rows.length > 0 ? rows : null;
  };

  document.getElementById('btn-apply-domain-profile')?.addEventListener('click', async () => {
    const iconVal = document.getElementById('domain-vehicle-icon')?.value || "fa-truck";
    const iconModeMap = {
      "fa-truck": { travelMode: "truck", domainKey: "FRET" },
      "fa-taxi": { travelMode: "car", domainKey: "TAXITOUR" },
      "fa-bus": { travelMode: "bus", domainKey: "CARVISITE" },
      "fa-helicopter": { travelMode: "air", domainKey: "HELICO" },
      "fa-ship": { travelMode: "maritime", domainKey: "MARITIME" },
      "fa-truck-medical": { travelMode: "car", domainKey: "MEDICAL" },
      "fa-van-shuttle": { travelMode: "car", domainKey: "ASCENSEUR" },
      "fa-truck-moving": { travelMode: "truck", domainKey: "BTP" },
      "fa-bolt": { travelMode: "car", domainKey: "ENERGIE" },
      "fa-shield-halved": { travelMode: "car", domainKey: "SECURITE" },
      "fa-truck-fast": { travelMode: "car", domainKey: "DERNIERKM" },
      "fa-car-burst": { travelMode: "truck", domainKey: "ASSISTANCE" },
      "fa-train": { travelMode: "rail", domainKey: "INTERSITE" }
    };
    const mapped = iconModeMap[iconVal] || iconModeMap["fa-truck"];
    const currentKey = String(state.domainProfile?.domain_key || "").toUpperCase().trim();
    const currentIcon = String(state.domainProfile?.vehicle_icon || "").trim();
    const domainKey = (currentKey && currentIcon === iconVal) ? currentKey : mapped.domainKey;
    const travelMode = (currentKey && currentIcon === iconVal && state.domainProfile?.travel_mode)
      ? state.domainProfile.travel_mode
      : mapped.travelMode;
    const basePreset = DOMAIN_PRESETS[domainKey] || DOMAIN_PRESETS.FRET;
    const uiDepots = readDepotsSnapshotFromDom();
    const customProfile = {
      ...(state.domainProfile || basePreset),
      domain_key: domainKey,
      brand_name: document.getElementById('domain-brand-name')?.value.trim() || "Tour de Contrôle",
      vehicle_singular: document.getElementById('domain-vehicle-singular')?.value.trim() || "Camion",
      vehicle_plural: document.getElementById('domain-vehicle-plural')?.value.trim() || "Camions",
      vehicle_prefix: (document.getElementById('domain-vehicle-prefix')?.value.trim() || "TRUCK").toUpperCase(),
      vehicle_icon: iconVal,
      travel_mode: travelMode,
      cargo_label: document.getElementById('domain-cargo-label')?.value.trim() || "Fret",
      hub_label: document.getElementById('domain-hub-label')?.value.trim() || "Entrepôt / Quai",
      sla_matrix: readCurrentSlaMatrixFromUI(),
      depots: uiDepots || state.domainProfile?.depots || basePreset.depots || [],
      llm_system_prompt: document.getElementById('domain-llm-prompt')?.value.trim() || ""
    };
    if (typeof window.openDomainProfileConfirmModal === 'function') {
      const confirmRes = await window.openDomainProfileConfirmModal(customProfile, { context: 'rules_direct' });
      if (!confirmRes) return;
      const shouldPurge = Boolean(typeof confirmRes === 'object' && confirmRes.purgePreviousData);
      await saveDomainProfileToApi(customProfile, false, shouldPurge);
      document.dispatchEvent(new CustomEvent('domainProfileUpdated', { detail: { ...customProfile, _purgedPreviousData: shouldPurge } }));
    } else {
      await saveDomainProfileToApi(customProfile, true);
    }
  });

  if (!window.__MAIN_HANDLES_DOMAIN_BOOT__) {
    try {
      const res = await fetch('/api/settings/domain');
      if (res.ok) {
        const remoteProfile = await res.json();
        applyDomainProfileToUI(remoteProfile);
      }
    } catch (e) {}
  }
}