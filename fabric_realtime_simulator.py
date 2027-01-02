from __future__ import annotations

"""
fabric_realtime_simulator.py - SIMULATEUR TÉLÉMÉTRIQUE MULTI-MÉTIERS TEMPS RÉEL
================================================================================
Lit dynamiquement DOMAIN_PROFILE (FRET, TAXITOUR, CARVISITE, HELICO, MEDICAL,
ASCENSEUR, MARITIME ou tout profil personnalisé du Studio), SYSTEM_HEARTBEAT,
SYSTEM_GOVERNANCE et FINOPS_GLOBAL_CHOICE depuis Azure Cosmos DB, puis publie :
- des trames GPS nominales continues (0 token IA),
- des actions automatiques IA cadencées dynamiquement (120 s par défaut, pilotables à chaud via DOMAIN_PROFILE),
- des arbitrages humains HITL cadencés dynamiquement (120 s par défaut, pilotables à chaud via DOMAIN_PROFILE),
vers Microsoft Fabric Eventstream ou directement vers Azure Event Hubs (mode
FABRIC 0 €/H • IA ON), afin de solliciter Azure Maps et LangGraph en continu.
================================================================================
"""

import asyncio
import datetime as _dt
import json
import math
import os
import random
import re
import time
from datetime import datetime, timedelta
from typing import Any

from azure.cosmos import CosmosClient
from azure.cosmos.exceptions import CosmosResourceNotFoundError
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from dotenv import load_dotenv

UTC = getattr(_dt, "UTC", None) or _dt.timezone(timedelta(0))

# Charger .env sans écraser les variables injectées par Azure Container Apps
load_dotenv(override=False)

# =============================================================================
# CONFIGURATIONS ENVIRONNEMENT & CADENCEUR DYNAMIQUE COSMOS DB (120s PAR DÉFAUT)
# =============================================================================
FABRIC_EVENTSTREAM_CONN_STR = (
    os.getenv("FABRIC_EVENTSTREAM_CONNECTION_STRING") or ""
).strip()
DIRECT_EVENTHUB_CONN_STR = (
    os.getenv("EVENTHUB_CONNECTION_STRING")
    or os.getenv("FABRIC_CONSUMER_CONNECTION_STRING")
    or ""
).strip()
EVENTSTREAM_CONN_STR = FABRIC_EVENTSTREAM_CONN_STR or DIRECT_EVENTHUB_CONN_STR

FABRIC_EVENTSTREAM_HUB_NAME = (os.getenv("FABRIC_EVENTSTREAM_NAME") or "").strip()
DIRECT_EVENTHUB_NAME = (
    os.getenv("EVENTHUB_NAME")
    or os.getenv("FABRIC_CONSUMER_EVENTHUB_NAME")
    or "fleet-telemetry"
).strip()
EVENTHUB_NAMESPACE_FQDN = (
    os.getenv("EVENTHUB_FQDN") or os.getenv("EVENTHUB_NAMESPACE") or ""
).strip()
if EVENTHUB_NAMESPACE_FQDN and "." not in EVENTHUB_NAMESPACE_FQDN:
    EVENTHUB_NAMESPACE_FQDN = f"{EVENTHUB_NAMESPACE_FQDN}.servicebus.windows.net"

EVENTHUB_NAME = FABRIC_EVENTSTREAM_HUB_NAME or DIRECT_EVENTHUB_NAME

COSMOS_ENDPOINT = (os.getenv("COSMOS_ENDPOINT") or "").strip()
COSMOS_KEY = (os.getenv("COSMOS_KEY") or os.getenv("AZURE_COSMOS_KEY") or "").strip()
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "TourDeControleDB")
COSMOS_CONTAINER = os.getenv("COSMOS_CONTAINER", "production_state")

# Cadence télémétrique nominale + Minuteurs dynamiques par défaut (surchargés à chaud par DOMAIN_PROFILE) :
# - 1 action automatique IA toutes les 120 s par défaut (SIM_AUTO_ACTION_INTERVAL_SECONDS)
# - 1 action avec arbitrage humain HITL toutes les 120 s par défaut (SIM_HITL_ACTION_INTERVAL_SECONDS)
SIM_INTERVAL_SECONDS = float(os.getenv("SIM_INTERVAL_SECONDS", "20.0"))
AUTO_ACTION_INTERVAL_SECONDS = float(
    os.getenv("SIM_AUTO_ACTION_INTERVAL_SECONDS", "120.0")
)
HITL_ACTION_INTERVAL_SECONDS = float(
    os.getenv("SIM_HITL_ACTION_INTERVAL_SECONDS", "120.0")
)
POST_HITL_RESOLVE_COOLDOWN_SECONDS = float(
    os.getenv("SIM_POST_HITL_COOLDOWN_SECONDS", "180.0")
)
MAX_OPEN_HITL_DEFAULT = max(0, int(os.getenv("ENFORCE_HITL_MAX_OPEN", "0")))
INCIDENT_RATE = float(os.getenv("SIM_INCIDENT_RATE", "0.0"))
STARTUP_SHOWCASE_COUNT = max(0, int(os.getenv("SIM_STARTUP_SHOWCASE_COUNT", "1")))
CLOUD_HEADLESS_MODE = os.getenv("CLOUD_HEADLESS_MODE", "false").lower() == "true"
SIM_BOOT_CONSUMER_GRACE_SECONDS = float(
    os.getenv("SIM_BOOT_CONSUMER_GRACE_SECONDS", "6.0")
)
SOFT_MAX_OPEN_HITL_CAP = max(1, int(os.getenv("SIM_SOFT_MAX_OPEN_HITL_CAP", "24")))
RESOLVED_HITL_STATUSES = {
    "RESOLVED",
    "RESOLVED_BY_HUMAN",
    "HUMAN_APPROVED",
    "HUMAN_POSTPONED",
    "SUPERSEDED",
    "NOMINAL",
}

# =============================================================================
# RÉFÉRENTIELS PAR MÉTIER (SCÉNARIOS MULTI-FACTEURS > 30 MIN POUR AZURE MAPS & IA)
# =============================================================================
DOMAIN_FLEET_SPECS: dict[str, dict[str, Any]] = {
    "FRET": {
        "prefix": "TRUCK",
        "plate_prefix": "FR",
        "driver_prefix": "DRV",
        "urban_scatter": False,
        "lat_jitter": 0.01,
        "lng_jitter": 0.014,
        "routes": [
            {
                "axis": "A1 - Paris-Lille",
                "warehouse_id": "WH-LIL",
                "waypoints": [
                    (48.96, 2.46),
                    (49.42, 2.8),
                    (49.89, 2.85),
                    (50.29, 2.78),
                    (50.6292, 3.0573),
                ],
                "end": (50.6292, 3.0573),
                "cargos": [
                    ("Vaccins Thermosensibles (Frigo)", 3),
                    ("Pièces Aéronautiques (Flux Tendu)", 3),
                    ("Produits Frais Retail", 2),
                    ("Palettes Marchandise Générale", 1),
                ],
            },
            {
                "axis": "A6 - Paris-Lyon",
                "warehouse_id": "WH-LYO",
                "waypoints": [
                    (48.72, 2.38),
                    (48.2, 2.95),
                    (47.8, 3.57),
                    (47.02, 4.84),
                    (46.31, 4.83),
                    (45.764, 4.8357),
                ],
                "end": (45.764, 4.8357),
                "cargos": [
                    ("Sérums & Matériel Médical", 3),
                    ("Denrées Périssables Grande Distri.", 2),
                    ("Colis E-commerce Prime", 2),
                    ("Messagerie Industrielle", 1),
                ],
            },
            {
                "axis": "A7 - Lyon-Marseille",
                "warehouse_id": "WH-MRS",
                "waypoints": [
                    (45.65, 4.85),
                    (44.93, 4.89),
                    (44.13, 4.81),
                    (43.64, 5.09),
                    (43.3565, 5.392),
                ],
                "end": (43.3565, 5.392),
                "cargos": [
                    ("Conteneur Frigorifique Export", 3),
                    ("Composants Électroniques", 2),
                    ("Matériaux BTP Palettisés", 1),
                ],
            },
            {
                "axis": "A10 - Tours-Bordeaux",
                "warehouse_id": "WH-BDX",
                "waypoints": [
                    (47.39, 0.69),
                    (46.58, 0.34),
                    (46.32, -0.46),
                    (45.75, -0.63),
                    (44.8378, -0.5792),
                ],
                "end": (44.8378, -0.5792),
                "cargos": [
                    ("Produits Pharmaceutiques", 3),
                    ("Vins & Spiritueux Export", 2),
                    ("Fret Sec Agroalimentaire", 1),
                ],
            },
            {
                "axis": "A4 - Paris-Strasbourg",
                "warehouse_id": "WH-STR",
                "waypoints": [
                    (48.86, 2.65),
                    (49.25, 4.03),
                    (49.12, 6.17),
                    (48.74, 7.06),
                    (48.5734, 7.7521),
                ],
                "end": (48.5734, 7.7521),
                "cargos": [
                    ("Équipements Industriels Critiques", 3),
                    ("Pièces Détachées Auto", 2),
                    ("Emballages & Papier", 1),
                ],
            },
            {
                "axis": "A13 - Paris-Rouen-Le Havre",
                "warehouse_id": "PORT_EXPORT",
                "waypoints": [
                    (48.92, 2.15),
                    (49.15, 1.48),
                    (49.46, 1.1),
                    (49.545, 0.52),
                    (49.505, 0.175),
                ],
                "end": (49.505, 0.175),
                "cargos": [
                    ("Conteneur Frigorifique Export", 3),
                    ("Fret Maritime Conteneurisé", 2),
                    ("Palettes Marchandise Générale", 1),
                ],
            },
            {
                "axis": "A11 - Paris-Le Mans-Nantes",
                "warehouse_id": "WH-NTE",
                "waypoints": [
                    (48.75, 2.1),
                    (48.44, 1.49),
                    (48.01, 0.2),
                    (47.47, -0.56),
                    (47.2184, -1.5536),
                ],
                "end": (47.2184, -1.5536),
                "cargos": [
                    ("Composants Aéronautiques", 3),
                    ("Produits Frais Agroalimentaires", 2),
                    ("Colis E-commerce Prime", 1),
                ],
            },
            {
                "axis": "A20 - Vierzon-Limoges-Toulouse",
                "warehouse_id": "WH-TLS",
                "waypoints": [
                    (47.22, 2.07),
                    (46.81, 1.69),
                    (45.83, 1.26),
                    (44.45, 1.44),
                    (43.6047, 1.4442),
                ],
                "end": (43.6047, 1.4442),
                "cargos": [
                    ("Pièces Aéronautiques (Flux Tendu)", 3),
                    ("Matériel Médical", 2),
                    ("Fret Sec Régional", 1),
                ],
            },
            {
                "axis": "A89 - Lyon-Clermont",
                "warehouse_id": "WH-CLE",
                "waypoints": [
                    (45.76, 4.83),
                    (45.88, 4.35),
                    (45.85, 3.55),
                    (45.7772, 3.087),
                ],
                "end": (45.7772, 3.087),
                "cargos": [
                    ("Pneumatiques & Équipements Auto", 2),
                    ("Produits Pharmaceutiques", 3),
                    ("Messagerie Industrielle", 1),
                ],
            },
            {
                "axis": "A9 - Orange-Nîmes-Montpellier",
                "warehouse_id": "WH-MPL",
                "waypoints": [
                    (44.13, 4.81),
                    (43.95, 4.55),
                    (43.84, 4.36),
                    (43.6108, 3.8767),
                ],
                "end": (43.6108, 3.8767),
                "cargos": [
                    ("Fruits & Primeurs Sous Froid", 3),
                    ("Boissons & Retail", 2),
                    ("Palettes Standard", 1),
                ],
            },
            {
                "axis": "A8 - Aix-Brignoles-Nice",
                "warehouse_id": "WH-NCE",
                "waypoints": [
                    (43.53, 5.45),
                    (43.44, 6.06),
                    (43.53, 6.72),
                    (43.715, 7.085),
                    (43.728, 7.218),
                ],
                "end": (43.728, 7.218),
                "cargos": [
                    ("Produits Cosmétiques & Luxe", 3),
                    ("Produits Frais Retail", 2),
                    ("Fret Commercial", 1),
                ],
            },
            {
                "axis": "A31 - Dijon-Nancy-Metz",
                "warehouse_id": "WH-MET",
                "waypoints": [
                    (47.32, 5.04),
                    (48.05, 5.45),
                    (48.69, 6.18),
                    (49.1193, 6.1757),
                ],
                "end": (49.1193, 6.1757),
                "cargos": [
                    ("Acier & Pièces Industrielles", 2),
                    ("Vins de Bourgogne Export", 2),
                    ("Messagerie Régionale", 1),
                ],
            },
            {
                "axis": "A81 - Le Mans-Laval-Rennes",
                "warehouse_id": "WH-RNS",
                "waypoints": [
                    (48.01, 0.2),
                    (48.05, -0.35),
                    (48.07, -0.77),
                    (48.1173, -1.6778),
                ],
                "end": (48.1173, -1.6778),
                "cargos": [
                    ("Produits Laitiers & Surgelés", 3),
                    ("Agroalimentaire Bretagne", 2),
                    ("Palettes Standard", 1),
                ],
            },
            {
                "axis": "A62 - Bordeaux-Agen-Toulouse",
                "warehouse_id": "WH-TLS",
                "waypoints": [
                    (44.84, -0.58),
                    (44.41, 0.17),
                    (44.2, 0.62),
                    (43.92, 1.15),
                    (43.6047, 1.4442),
                ],
                "end": (43.6047, 1.4442),
                "cargos": [
                    ("Pièces Aéronautiques", 3),
                    ("Fruits & Produits Frais", 2),
                    ("Fret Sec", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                36,
                "Fermeture bretelle autoroutière & déviation poids lourds",
                "Régie, l'échangeur principal est fermé pour travaux d'urgence, je bascule sur la nationale avec 36 minutes de détour.",
                "Quai B4 maintenu en attente, vérifier la franchise contractuelle.",
            ),
            (
                42,
                "Saturation quai de déchargement & file d'attente camions",
                "Sept poids lourds devant moi au poste de garde, le chef de quai annonce 40 minutes d'attente avant mise à quai.",
                "Possibilité de basculer sur le quai auxiliaire C2 sans surcoût majeur.",
            ),
            (
                48,
                "Contrôle douanier mobile + temps maximal de conduite proche",
                "Contrôle des documents sur aire autoroutière. Il me reste 18 minutes de conduite continue avant ma pause légale de 45 min.",
                "Créneau cross-docking tendu : arbitrer entre itinéraire bis et report.",
            ),
            (
                38,
                "Accident voie de droite — filtrage sur 12 km",
                "Trafic accordéon suite à un accrochage poids lourd, vitesse tombée à 25 km/h sur 12 kilomètres.",
                "Réceptionnaire prévenu, tolérance horaire dépassée de 8 minutes.",
            ),
            (
                45,
                "Intempéries sévères & limitation vitesse poids lourds (70 km/h)",
                "Alerte préfectorale vent violent et pluie verglaçante, interdiction de dépasser et vitesse bridée sur tout le secteur.",
                "Sécurité prioritaire, recalculer l'ETA routier exact via Azure Maps.",
            ),
        ],
        "severe_incidents": [
            (
                85,
                "Dérive thermique groupe froid (+7,4°C) + bouchon majeur",
                "Urgence régie ! Le compresseur frigo oscille à +7,4°C alors que je suis coincé dans un bouchon à 80 km de l'entrepôt.",
                "Quai réfrigéré #1 requis en priorité absolue ou délestage plateforme proche.",
            ),
            (
                110,
                "Crevaison pneu arrière + pause repos obligatoire du conducteur (+45 min)",
                "Éclatement pneu arrière droit sur la bande d'arrêt d'urgence. Dépanneuse à 50 min et mon chronotachygraphe impose 45 min de repos.",
                "Risque d'arrêt de chaîne d'assemblage Just-in-Time (> 800 € de pénalité).",
            ),
            (
                75,
                "Cut-off portuaire export menacé — fermeture portique à H+90m",
                "Barrage filtrant à l'entrée de la zone portuaire, le terminal ferme l'embarquement navire dans 1h30.",
                "Forfait immobilisation conteneur et perte de slot maritime si hors délai.",
            ),
            (
                95,
                "Panne vanne EGR / perte puissance moteur en côte",
                "Le camion s'est mis en mode dégradé 40 km/h sur l'autoroute avec une cargaison pharmaceutique P3.",
                "Tracteur de relève disponible à 35 km : arbitrage humain requis pour transbordement.",
            ),
            (
                68,
                "Refus de créneau hub e-commerce + embouteillage rocade",
                "Suite au blocage de la rocade (+68 min), le système WMS du hub menace de refuser la livraison Prime du soir.",
                "Négociation ouverture exceptionnelle quai de nuit (forfait 350 €).",
            ),
        ],
    },
    "TAXITOUR": {
        "prefix": "TAXI",
        "plate_prefix": "TX",
        "driver_prefix": "VTC",
        "urban_scatter": False,
        "lat_jitter": 0.004,
        "lng_jitter": 0.0055,
        "routes": [
            {
                "axis": "Paris — Transfert Aéroport CDG",
                "warehouse_id": "HUB_CDG",
                "waypoints": [
                    (48.872, 2.31),
                    (48.932, 2.415),
                    (49.0097, 2.5479),
                ],
                "end": (49.0097, 2.5479),
                "cargos": [
                    ("Transfert VIP Aéroport CDG 2E", 3),
                    ("Passager Business Première", 3),
                    ("Course Urbaine Paris Nord", 1),
                ],
            },
            {
                "axis": "Paris — Liaison Aéroport Orly / Gare de Lyon",
                "warehouse_id": "HUB_ORLY",
                "waypoints": [
                    (48.855, 2.365),
                    (48.795, 2.356),
                    (48.7262, 2.3652),
                ],
                "end": (48.7262, 2.3652),
                "cargos": [
                    ("Transfert VIP Orly 4", 3),
                    ("Navette Gare de Lyon TGV", 2),
                    ("Berline Affaires Rive Gauche", 2),
                ],
            },
            {
                "axis": "Lyon — Part-Dieu & Aéroport Saint-Exupéry",
                "warehouse_id": "HUB_LYON",
                "waypoints": [
                    (45.7606, 4.842),
                    (45.746, 4.955),
                    (45.7256, 5.0811),
                ],
                "end": (45.7256, 5.0811),
                "cargos": [
                    ("Transfert VIP Lyon Saint-Exupéry", 3),
                    ("Navette Gare Lyon Part-Dieu", 2),
                    ("Course Urbaine Presqu'île", 1),
                ],
            },
            {
                "axis": "Marseille — Aix-TGV, Saint-Charles & Marignane",
                "warehouse_id": "HUB_MARSEILLE",
                "waypoints": [
                    (43.318, 5.398),
                    (43.395, 5.325),
                    (43.445, 5.235),
                ],
                "end": (43.445, 5.235),
                "cargos": [
                    ("Transfert Aéroport Marseille-Provence", 3),
                    ("Navette TGV Saint-Charles", 2),
                    ("Course Affaires Aix-Marseille", 1),
                ],
            },
            {
                "axis": "Bordeaux — Gare Saint-Jean & Mérignac",
                "warehouse_id": "HUB_BORDEAUX",
                "waypoints": [
                    (44.826, -0.556),
                    (44.834, -0.635),
                    (44.8283, -0.7156),
                ],
                "end": (44.8283, -0.7156),
                "cargos": [
                    ("Transfert VIP Bordeaux-Mérignac", 3),
                    ("Navette Gare Bordeaux Saint-Jean", 2),
                    ("Course Urbaine Quinconces", 1),
                ],
            },
            {
                "axis": "Lille — Gare Lille-Europe & Lesquin",
                "warehouse_id": "HUB_LILLE",
                "waypoints": [
                    (50.642, 3.072),
                    (50.602, 3.081),
                    (50.5633, 3.0869),
                ],
                "end": (50.5633, 3.0869),
                "cargos": [
                    ("Transfert Eurostar Lille-Europe", 3),
                    ("Navette Aéroport Lille-Lesquin", 2),
                    ("Course Urbaine Vieux-Lille", 1),
                ],
            },
            {
                "axis": "Nice — Cimiez, Plaine du Var & Côte d'Azur",
                "warehouse_id": "HUB_NICE",
                "waypoints": [
                    (43.758, 7.282),
                    (43.742, 7.252),
                    (43.726, 7.218),
                ],
                "end": (43.726, 7.218),
                "cargos": [
                    ("Transfert VIP Nice Côte d'Azur T2", 3),
                    ("Liaison Sophia-Antipolis / Nice", 2),
                    ("Course Urbaine Nice Cimiez", 1),
                ],
            },
            {
                "axis": "Toulouse — Capitole, Matabiau & Blagnac",
                "warehouse_id": "HUB_TOULOUSE",
                "waypoints": [
                    (43.611, 1.454),
                    (43.618, 1.402),
                    (43.6291, 1.3638),
                ],
                "end": (43.6291, 1.3638),
                "cargos": [
                    ("Transfert VIP Toulouse-Blagnac", 3),
                    ("Navette Gare Matabiau", 2),
                    ("Course Urbaine Toulouse", 1),
                ],
            },
            {
                "axis": "Nantes — Gare TGV & Nantes-Atlantique",
                "warehouse_id": "HUB_NANTES",
                "waypoints": [
                    (47.224, -1.541),
                    (47.188, -1.578),
                    (47.1532, -1.6107),
                ],
                "end": (47.1532, -1.6107),
                "cargos": [
                    ("Transfert Aéroport Nantes-Atlantique", 3),
                    ("Navette Gare Nantes TGV", 2),
                    ("Course Urbaine Centre-Ville", 1),
                ],
            },
            {
                "axis": "Strasbourg — Quartier Européen & Entzheim",
                "warehouse_id": "HUB_STRASBOURG",
                "waypoints": [
                    (48.596, 7.772),
                    (48.568, 7.702),
                    (48.5383, 7.6282),
                ],
                "end": (48.5383, 7.6282),
                "cargos": [
                    ("Transfert Parlement Européen -> Aéroport", 3),
                    ("Navette Gare Centrale TGV", 2),
                    ("Course Affaires Eurométropole", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                34,
                "Fermeture périphérique & déviation accès gare TGV",
                "Dispatch TaxiTour, périphérique coupé sur deux voies, je contourne par les maréchaux (+34 min).",
                "Billet TGV Pro échangeable sans frais si prévenu 20 min avant départ.",
            ),
            (
                38,
                "Saturation dépose-minute terminal & contrôle police",
                "Accès dépose-minute saturé par un filtrage sécurité, 38 minutes de retard estimées.",
                "Conciergerie prévenue pour accueil prioritaire coupe-file.",
            ),
            (
                42,
                "Contrôle Boers VTC prolongé + fin d'amplitude proche",
                "Contrôle administratif complet à l'approche de la gare, il me reste 12 min d'amplitude légale.",
                "Vérifier disponibilité berline partenaire pour course suivante.",
            ),
        ],
        "severe_incidents": [
            (
                62,
                "Fermeture tunnel du Landy A1 — Risque vol long-courrier manqué",
                "Central TaxiTour, carambolage dans le tunnel du Landy, mon passager VIP décolle de CDG 2E dans 50 min !",
                "Client Platinum — Garantie vol à l'heure (> 650 € de reclassement).",
            ),
            (
                52,
                "Panne batterie hybride berline VIP avec passager en route",
                "Alerte système haute tension sur la rocade vers l'aéroport, arrêt sécurisé obligatoire immédiat.",
                "Envoyer berline relais à moins de 8 minutes + prise en charge bagages.",
            ),
            (
                58,
                "Dépassement amplitude légale chauffeur + embouteillage NCE",
                "Promenade des Anglais bloquée par un événement, plafond légal de conduite atteint dans 5 minutes.",
                "Relève chauffeur immédiate requise avant accès tarmac aviation d'affaires.",
            ),
        ],
    },
    "CARVISITE": {
        "prefix": "BUS",
        "plate_prefix": "CV",
        "driver_prefix": "GDE",
        "urban_scatter": False,
        "lat_jitter": 0.004,
        "lng_jitter": 0.0055,
        "routes": [
            {
                "axis": "Paris Grand Tour (Opéra - Louvre - Eiffel)",
                "warehouse_id": "ESCALE_EIFFEL",
                "waypoints": [
                    (48.878, 2.355),
                    (48.864, 2.328),
                    (48.8584, 2.2945),
                ],
                "end": (48.8584, 2.2945),
                "cargos": [
                    ("Circuit VIP Tour Eiffel Coupe-File (48 pax)", 3),
                    ("Excursion Groupe Louvre & Seine", 2),
                    ("Tour Panoramique Paris Libre", 1),
                ],
            },
            {
                "axis": "Versailles & Rive Gauche -> Musée du Louvre",
                "warehouse_id": "ESCALE_LOUVRE",
                "waypoints": [
                    (48.8049, 2.135),
                    (48.838, 2.265),
                    (48.8606, 2.3376),
                ],
                "end": (48.8606, 2.3376),
                "cargos": [
                    ("Groupe Château de Versailles & Louvre (45 pax)", 3),
                    ("Circuit Rive Gauche Historique", 2),
                ],
            },
            {
                "axis": "Lyon Patrimoine (Beaujolais - Fourvière - Confluences)",
                "warehouse_id": "ESCALE_LYON",
                "waypoints": [
                    (45.885, 4.725),
                    (45.805, 4.815),
                    (45.7578, 4.832),
                ],
                "end": (45.7578, 4.832),
                "cargos": [
                    ("Groupe Musée des Confluences (45 pax)", 3),
                    ("Circuit Gastronomique Vieux-Lyon", 2),
                    ("Tour Panoramique Presqu'île", 1),
                ],
            },
            {
                "axis": "Provence & Aix -> Marseille Notre-Dame & Vieux-Port",
                "warehouse_id": "ESCALE_MARSEILLE",
                "waypoints": [
                    (43.5297, 5.4474),
                    (43.415, 5.405),
                    (43.308, 5.388),
                ],
                "end": (43.308, 5.388),
                "cargos": [
                    ("Escale Croisière & Mucem Horodaté (50 pax)", 3),
                    ("Circuit Aix-en-Provence & Basilique", 2),
                ],
            },
            {
                "axis": "Bordeaux & Saint-Émilion -> Cité du Vin",
                "warehouse_id": "ESCALE_BORDEAUX",
                "waypoints": [
                    (44.894, -0.155),
                    (44.875, -0.385),
                    (44.8626, -0.5504),
                ],
                "end": (44.8626, -0.5504),
                "cargos": [
                    ("Dégustation VIP Cité du Vin (40 pax)", 3),
                    ("Visite Guidée Vignobles Saint-Émilion", 2),
                ],
            },
            {
                "axis": "Nice Arrière-Pays (Saint-Paul-de-Vence - Cimiez)",
                "warehouse_id": "ESCALE_NICE",
                "waypoints": [
                    (43.699, 7.125),
                    (43.719, 7.198),
                    (43.724, 7.272),
                ],
                "end": (43.724, 7.272),
                "cargos": [
                    ("Excursion VIP Riviera & Cimiez (44 pax)", 3),
                    ("Circuit Villages Perchés Côte d'Azur", 2),
                ],
            },
            {
                "axis": "Flandres & Arras -> Lille Grand'Place",
                "warehouse_id": "ESCALE_LILLE",
                "waypoints": [
                    (50.291, 2.7775),
                    (50.465, 2.935),
                    (50.6372, 3.0633),
                ],
                "end": (50.6372, 3.0633),
                "cargos": [
                    ("Visite Guidée Palais des Beaux-Arts (42 pax)", 2),
                    ("Circuit Beffrois & Citadelle", 1),
                ],
            },
            {
                "axis": "Alsace Route des Vins (Colmar - Obernai - Strasbourg)",
                "warehouse_id": "ESCALE_STRASBOURG",
                "waypoints": [
                    (48.0794, 7.3585),
                    (48.352, 7.482),
                    (48.5818, 7.7506),
                ],
                "end": (48.5818, 7.7506),
                "cargos": [
                    ("Circuit Cathédrale & Petite France (46 pax)", 3),
                    ("Excursion Route des Vins d'Alsace", 2),
                ],
            },
            {
                "axis": "Val de Loire (Chambord - Amboise - Tours)",
                "warehouse_id": "ESCALE_LOIRE",
                "waypoints": [
                    (47.6161, 1.517),
                    (47.4125, 0.983),
                    (47.3941, 0.6848),
                ],
                "end": (47.3941, 0.6848),
                "cargos": [
                    ("Circuit Châteaux de la Loire Coupe-File (48 pax)", 3),
                    ("Excursion Jardins & Vignobles", 2),
                ],
            },
        ],
        "minor_incidents": [
            (
                35,
                "Périmètre sécurité officiel & déviation centre historique",
                "Régie CarVisite, les quais centraux sont fermés par la préfecture, détour de 35 minutes avec 44 touristes à bord.",
                "Inversion possible de l'escale musée avec le tour panoramique.",
            ),
            (
                40,
                "Saturation parking autocars monument & attente dépose",
                "Parking autocars complet devant le monument, régulation municipale annonce 40 min avant libération d'une travée.",
                "Guide conférencier disponible pour décaler l'entrée de 30 min.",
            ),
        ],
        "severe_incidents": [
            (
                78,
                "Panne climatisation / crevaison autocar de tourisme (48 pax)",
                "Crevaison avant droit près du Trocadéro avec 48 passagers internationaux à bord, immobilisation d'au moins 1h15.",
                "48 billets coupe-file Tour Eiffel non remboursables en jeu (> 900 €).",
            ),
            (
                65,
                "Pause repos obligatoire du chauffeur d’autocar (+45 min) avant escale croisière",
                "Mon chronotachygraphe atteint 4h30 de conduite suite aux déviations, coupure légale de 45 min incompressible.",
                "Retour paquebot croisiéristes à 18h30 impératif — Car relais requis.",
            ),
        ],
    },
    "HELICO": {
        "prefix": "HELI",
        "plate_prefix": "FH",
        "driver_prefix": "PIL",
        "urban_scatter": False,
        "lat_jitter": 0.008,
        "lng_jitter": 0.01,
        "routes": [
            {
                "axis": "Monaco Héliport -> Nice NCE -> Cannes-Mandelieu",
                "warehouse_id": "DZ-CANNES",
                "waypoints": [
                    (43.727, 7.418),
                    (43.658, 7.215),
                    (43.5528, 7.0174),
                ],
                "end": (43.5528, 7.0174),
                "cargos": [
                    ("Transfert VIP Jet Privé -> Yacht Cannes", 3),
                    ("Liaison Express Monaco -> Cannes", 3),
                ],
            },
            {
                "axis": "Cannes Croisette -> Golfe de Saint-Tropez Pampelonne",
                "warehouse_id": "DZ-STTROPEZ",
                "waypoints": [
                    (43.5528, 7.0174),
                    (43.412, 6.815),
                    (43.231, 6.662),
                ],
                "end": (43.231, 6.662),
                "cargos": [
                    ("Dépose VIP Yacht Baie de Pampelonne", 3),
                    ("Navette Héliport Grimaud -> St-Tropez", 2),
                ],
            },
            {
                "axis": "Paris-Issy Héliport -> Héliport Deauville Normandie",
                "warehouse_id": "DZ-DEAUVILLE",
                "waypoints": [
                    (48.833, 2.273),
                    (49.085, 1.25),
                    (49.3653, 0.1544),
                ],
                "end": (49.3653, 0.1544),
                "cargos": [
                    ("Transfert VIP Paris -> Héliport Deauville", 3),
                    ("Vol Affaires Côte Fleurie", 2),
                ],
            },
            {
                "axis": "Deauville -> Étretat -> Le Touquet-Paris-Plage",
                "warehouse_id": "DZ-LETOUQUET",
                "waypoints": [
                    (49.3653, 0.1544),
                    (49.88, 0.95),
                    (50.5175, 1.627),
                ],
                "end": (50.5175, 1.627),
                "cargos": [
                    ("Liaison Normandie -> Le Touquet-Paris-Plage", 2),
                    ("Vol Panoramique Côte d'Opale", 1),
                ],
            },
            {
                "axis": "La Baule-Escoublac -> Rennes -> Héliport Dinard",
                "warehouse_id": "DZ-DINARD",
                "waypoints": [
                    (47.289, -2.346),
                    (47.95, -2.18),
                    (48.5878, -2.0797),
                ],
                "end": (48.5878, -2.0797),
                "cargos": [
                    ("Transfert VIP La Baule -> Dinard Côte d'Émeraude", 3),
                    ("Liaison Baie du Mont-Saint-Michel", 2),
                ],
            },
            {
                "axis": "Bassin d'Arcachon -> Héliport Biarritz Côte Basque",
                "warehouse_id": "DZ-BIARRITZ",
                "waypoints": [
                    (44.588, -1.132),
                    (43.98, -1.32),
                    (43.4684, -1.5233),
                ],
                "end": (43.4684, -1.5233),
                "cargos": [
                    ("Transfert VIP Cap Ferret -> Biarritz", 3),
                    ("Vol Panoramique Côte Atlantique", 1),
                ],
            },
            {
                "axis": "Lyon-Bron -> Annecy -> Altiport Courchevel",
                "warehouse_id": "DZ-COURCHEVEL",
                "waypoints": [
                    (45.727, 4.944),
                    (45.825, 5.95),
                    (45.397, 6.634),
                ],
                "end": (45.397, 6.634),
                "cargos": [
                    ("Transfert VIP Jet Lyon -> Station Courchevel", 3),
                    ("Liaison Alpine Mont-Blanc / Savoie", 2),
                ],
            },
            {
                "axis": "Marseille-Provence -> Aix -> Luberon Gordes",
                "warehouse_id": "DZ-PROVENCE",
                "waypoints": [
                    (43.439, 5.221),
                    (43.625, 5.385),
                    (43.911, 5.2),
                ],
                "end": (43.911, 5.2),
                "cargos": [
                    ("Transfert Aviation Affaires -> Domaine Luberon", 3),
                    ("Survol Panoramique Provence", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                34,
                "Régulation contrôle aérien CTR Nice & attente créneau VFR",
                "Tour HéliCôte, maintien en circuit d'attente côtier pour trafic prioritaire IFR (+34 min).",
                "Créneau DZ secondaire réservé sans déroutement terrestre.",
            ),
            (
                38,
                "Vent marin traversier 32 nœuds & ravitaillement carburant",
                "Vent de face soutenu sur la liaison côtière, arrêt technique avitaillement de sécurité (+38 min).",
                "Capitainerie prévenue du nouvel horaire d'approche.",
            ),
        ],
        "severe_incidents": [
            (
                55,
                "Rafales > 42 nœuds sur DZ Saint-Tropez — Déroutement Cannes",
                "Impossible de poser sur la DZ yacht par 42 nœuds de travers, déroutement immédiat vers Cannes-Mandelieu.",
                "Correspondance jet privé FBO en jeu — Berline VIP + vedette requises.",
            ),
            (
                65,
                "Entrée maritime brume basse < 800 m — Fermeture VFR littoral",
                "Plafond nuageux tombé sous les minimas VFR côtiers, retour terrain IFR contrôlé (+65 min).",
                "Client VIP Platinum — Arbitrage affrètement bimoteur IFR.",
            ),
        ],
    },
    "MEDICAL": {
        "prefix": "MED",
        "plate_prefix": "MD",
        "driver_prefix": "BIO",
        "urban_scatter": False,
        "lat_jitter": 0.0045,
        "lng_jitter": 0.006,
        "routes": [
            {
                "axis": "Paris — Biopôle Saclay -> Hôpital Necker / Pitié",
                "warehouse_id": "HOP-NECKER",
                "waypoints": [
                    (48.712, 2.172),
                    (48.782, 2.255),
                    (48.8458, 2.3156),
                ],
                "end": (48.8458, 2.3156),
                "cargos": [
                    ("Prélèvements Biologiques Urgents (+2°C/+8°C)", 3),
                    ("Poches Sang & Produits Labiles", 3),
                ],
            },
            {
                "axis": "Lyon — Biopôle Est -> Hospices Civils de Lyon",
                "warehouse_id": "HOP-LYON",
                "waypoints": [
                    (45.712, 5.015),
                    (45.728, 4.945),
                    (45.7435, 4.883),
                ],
                "end": (45.7435, 4.883),
                "cargos": [
                    ("Greffons & Médicaments Thermosensibles", 3),
                    ("Navette Analyses Biologiques", 2),
                ],
            },
            {
                "axis": "Provence — Plateforme Aix -> Hôpital de la Timone",
                "warehouse_id": "HOP-TIMONE",
                "waypoints": [
                    (43.515, 5.435),
                    (43.402, 5.415),
                    (43.298, 5.405),
                ],
                "end": (43.298, 5.405),
                "cargos": [
                    ("Vaccins & Sérums Sous Froid Actif", 3),
                    ("Échantillons Oncologie Urgents", 2),
                ],
            },
            {
                "axis": "Bordeaux — Pessac Bioparc -> CHU Pellegrin",
                "warehouse_id": "CHU-BORDEAUX",
                "waypoints": [
                    (44.775, -0.685),
                    (44.802, -0.642),
                    (44.8286, -0.6062),
                ],
                "end": (44.8286, -0.6062),
                "cargos": [
                    ("Chimiothérapie Préparée (Délai Strict)", 3),
                    ("Bilan Sanguin Urgence", 2),
                ],
            },
            {
                "axis": "Lille — Parc Eurasanté -> CHRU Claude-Huriez",
                "warehouse_id": "CHU-LILLE",
                "waypoints": [
                    (50.525, 2.945),
                    (50.572, 2.995),
                    (50.611, 3.036),
                ],
                "end": (50.611, 3.036),
                "cargos": [
                    ("Poches Sang & Plasma Thermosensible", 3),
                    ("Réactifs Laboratoire CHU", 1),
                ],
            },
            {
                "axis": "Toulouse — Oncopole -> CHU Toulouse-Purpan",
                "warehouse_id": "CHU-TOULOUSE",
                "waypoints": [
                    (43.535, 1.485),
                    (43.575, 1.435),
                    (43.6085, 1.402),
                ],
                "end": (43.6085, 1.402),
                "cargos": [
                    ("Préparations Oncologie Stériles", 3),
                    ("Prélèvements Urgence Pédiatrie", 2),
                ],
            },
            {
                "axis": "Nantes — Biopôle Saint-Herblain -> CHU Hôtel-Dieu",
                "warehouse_id": "CHU-NANTES",
                "waypoints": [
                    (47.245, -1.695),
                    (47.228, -1.625),
                    (47.212, -1.554),
                ],
                "end": (47.212, -1.554),
                "cargos": [
                    ("Greffons & Produits Cellulaires", 3),
                    ("Matériel Stérile Bloc Opératoire", 2),
                ],
            },
            {
                "axis": "Strasbourg — Parc d'Innovation Illkirch -> Nouvel Hôpital Civil",
                "warehouse_id": "CHU-STRASBOURG",
                "waypoints": [
                    (48.465, 7.685),
                    (48.525, 7.718),
                    (48.5755, 7.7415),
                ],
                "end": (48.5755, 7.7415),
                "cargos": [
                    ("Sérums Immunologie Sous Froid", 3),
                    ("Approvisionnement Pharmacie Centrale", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                35,
                "Blocage boulevard hospitalier & contournement vers sas Nord",
                "Régulation MediTrack, accès principal CHU bloqué, contournement par l'entrée logistique Nord (+35 min).",
                "Caisson isotherme stable à +4,1°C, équipe de garde laboratoire prévenue.",
            ),
            (
                40,
                "Attente validation traçabilité lots biologiques au départ",
                "Double contrôle qualité exigé au biopôle avant scellement des caissons (+40 min).",
                "Marge de stabilité thermique restante : 2h30.",
            ),
        ],
        "severe_incidents": [
            (
                55,
                "Excursion thermique caisson (+8,9°C) + congestion rocade",
                "Alarme sonde caisson n°2 à +8,9°C dans les bouchons avec poches de sang et chimiothérapies à bord !",
                "Transbordement coursier deux-roues réfrigéré requis immédiatement.",
            ),
            (
                65,
                "Immobilisation navette sanitaire — Fenêtre viabilité greffon critique",
                "Accrochage matériel bloquant la navette à 22 km du CHU, délai maximal de viabilité engagé.",
                "Escalade régulateur médical pour relais prioritaire sous escorte.",
            ),
        ],
    },
    "ASCENSEUR": {
        "prefix": "TECH",
        "plate_prefix": "EV",
        "driver_prefix": "SAV",
        "urban_scatter": False,
        "lat_jitter": 0.004,
        "lng_jitter": 0.0055,
        "routes": [
            {
                "axis": "Paris Ouest — Versailles / Rueil -> Tours La Défense",
                "warehouse_id": "TOUR-DEFENSE",
                "waypoints": [
                    (48.808, 2.138),
                    (48.856, 2.192),
                    (48.8924, 2.236),
                ],
                "end": (48.8924, 2.236),
                "cargos": [
                    ("Dépannage Urgence Passager Bloqué (P3)", 3),
                    ("Remise en Service Batterie Ascenseurs", 2),
                ],
            },
            {
                "axis": "Paris Est — Marne-la-Vallée -> Gare de Lyon / Bercy",
                "warehouse_id": "SECTEUR-EST",
                "waypoints": [
                    (48.842, 2.585),
                    (48.841, 2.475),
                    (48.84, 2.383),
                ],
                "end": (48.84, 2.383),
                "cargos": [
                    ("Intervention Urgente Établissement Santé", 3),
                    ("Remplacement Variateur & Carte Mère", 2),
                ],
            },
            {
                "axis": "Lyon — Dépôt Est -> Tours Part-Dieu & Presqu'île",
                "warehouse_id": "TOUR-PARTDIEU",
                "waypoints": [
                    (45.735, 4.985),
                    (45.749, 4.918),
                    (45.7612, 4.8565),
                ],
                "end": (45.7612, 4.8565),
                "cargos": [
                    ("Personne Bloquée Cabine IGH (P3)", 3),
                    ("Panne Porte Palière Critique", 2),
                ],
            },
            {
                "axis": "Marseille — Aubagne -> Parc Tertiaire Castellane",
                "warehouse_id": "SECTEUR-SUD",
                "waypoints": [
                    (43.295, 5.565),
                    (43.298, 5.475),
                    (43.305, 5.392),
                ],
                "end": (43.305, 5.392),
                "cargos": [
                    ("Urgence Désincarcération Ascenseur", 3),
                    ("Dépannage Monte-Charge Commercial", 2),
                ],
            },
            {
                "axis": "Bordeaux — Mérignac -> Quartier Euratlantique",
                "warehouse_id": "SECTEUR-BDX",
                "waypoints": [
                    (44.842, -0.705),
                    (44.835, -0.635),
                    (44.8265, -0.558),
                ],
                "end": (44.8265, -0.558),
                "cargos": [
                    ("Usager Bloqué Immeuble Tertiaire (P3)", 3),
                    ("Maintenance Préventive Contrat", 1),
                ],
            },
            {
                "axis": "Lille — Villeneuve-d'Ascq -> Tours Euralille",
                "warehouse_id": "SECTEUR-LILLE",
                "waypoints": [
                    (50.615, 3.165),
                    (50.626, 3.118),
                    (50.638, 3.073),
                ],
                "end": (50.638, 3.073),
                "cargos": [
                    ("Astreinte Sécurité Cabine IGH (P3)", 3),
                    ("Remplacement Carte Variateur", 2),
                ],
            },
            {
                "axis": "Toulouse — Labège -> Pôle Tertiaire Compans",
                "warehouse_id": "SECTEUR-TLS",
                "waypoints": [
                    (43.542, 1.518),
                    (43.578, 1.475),
                    (43.6115, 1.434),
                ],
                "end": (43.6115, 1.434),
                "cargos": [
                    ("Urgence Monte-Malades Clinique (P3)", 3),
                    ("Contrôle Sécurité Périodique", 1),
                ],
            },
            {
                "axis": "Nantes — Saint-Herblain -> Quartier Affaires Euronantes",
                "warehouse_id": "SECTEUR-NTE",
                "waypoints": [
                    (47.232, -1.665),
                    (47.222, -1.602),
                    (47.2145, -1.5415),
                ],
                "end": (47.2145, -1.5415),
                "cargos": [
                    ("Intervention Astreinte Immeuble Grande Hauteur", 3),
                    ("Visite Entretien Trimestrielle", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                36,
                "Détour entrepôt pièces détachées pour carte variateur",
                "Dispatch SAV, passage obligatoire au magasin central pour récupérer la carte mère compatible (+36 min).",
                "Gardien d'immeuble informé, ascenseur secondaire encore actif.",
            ),
            (
                42,
                "Intervention précédente prolongée + congestion hypercentre",
                "Remise sous tension machinerie plus longue que prévu et trafic dense vers le site suivant (+42 min).",
                "Contrat prioritaire P2 : vérifier si une pénalité de retard s’applique.",
            ),
        ],
        "severe_incidents": [
            (
                52,
                "Usager bloqué en cabine IGH + périphérique paralysé",
                "Urgence P3 personne bloquée au 18e étage à La Défense, je suis à l'arrêt complet dans le tunnel de Neuilly (+52 min) !",
                "Délai d’intervention < 45 min menacé — Réaffecter le technicien le plus proche.",
            ),
            (
                68,
                "Panne monte-charge bloc opératoire + pièce indisponible à bord",
                "Variateur grillé sur le monte-charge hospitalier et mon utilitaire n'a pas le module triphasé en stock (+68 min).",
                "Envoi coursier express magasin central + binôme astreinte requis.",
            ),
        ],
    },
    "MARITIME": {
        "prefix": "BOAT",
        "plate_prefix": "MR",
        "driver_prefix": "CAP",
        "urban_scatter": False,
        "lat_jitter": 0.002,
        "lng_jitter": 0.003,
        "routes": [
            {
                "axis": "Rade d'Hyères -> Approche Île de Porquerolles",
                "warehouse_id": "PORT-PORQUEROLLES",
                "waypoints": [
                    (43.072, 6.265),
                    (43.046, 6.242),
                    (43.021, 6.215),
                ],
                "end": (43.021, 6.215),
                "cargos": [
                    ("Rotation Passagers & Correspondance TGV", 3),
                    ("Traversée Insulaire Standard", 2),
                ],
            },
            {
                "axis": "Golfe du Lion (Large Marseille) -> Archipel du Frioul & Corse",
                "warehouse_id": "PORT-FRIOUL-MRS",
                "waypoints": [
                    (43.215, 5.185),
                    (43.245, 5.245),
                    (43.272, 5.292),
                ],
                "end": (43.272, 5.292),
                "cargos": [
                    ("Navette Maritime Rapide Archipel", 3),
                    ("Liaison Passagers Méditerranée", 2),
                ],
            },
            {
                "axis": "Large Côte d'Azur -> Approche Baie de Cannes / Lérins",
                "warehouse_id": "PORT-LERINS-CANNES",
                "waypoints": [
                    (43.445, 7.165),
                    (43.475, 7.105),
                    (43.502, 7.055),
                ],
                "end": (43.502, 7.055),
                "cargos": [
                    ("Vedette VIP Îles de Lérins & Yachts", 3),
                    ("Navette Côtière Riviera", 2),
                ],
            },
            {
                "axis": "Pertuis d'Antioche -> Approche Sud Île de Ré",
                "warehouse_id": "PORT-RE",
                "waypoints": [
                    (46.095, -1.245),
                    (46.115, -1.315),
                    (46.135, -1.375),
                ],
                "end": (46.135, -1.375),
                "cargos": [
                    ("Navette Express Passagers VIP", 3),
                    ("Liaison Côtière Pertuis d'Antioche", 2),
                ],
            },
            {
                "axis": "Baie de Quiberon -> Approche Nord Belle-Île (Le Palais)",
                "warehouse_id": "PORT-BELLEILE",
                "waypoints": [
                    (47.465, -2.965),
                    (47.425, -3.045),
                    (47.386, -3.122),
                ],
                "end": (47.386, -3.122),
                "cargos": [
                    ("Liaison Passagers & Urgence Sanitaire", 3),
                    ("Rotation Quotidienne Le Palais", 2),
                ],
            },
            {
                "axis": "Mer d'Iroise -> Approche Île d'Ouessant",
                "warehouse_id": "PORT-OUESSANT",
                "waypoints": [
                    (48.345, -4.875),
                    (48.395, -4.96),
                    (48.438, -5.025),
                ],
                "end": (48.438, -5.025),
                "cargos": [
                    ("Liaison Passagers & Fret Insulaire", 3),
                    ("Rotation Côtière Mer d'Iroise", 2),
                ],
            },
            {
                "axis": "Golfe Normand-Breton -> Baie de Saint-Malo & Chausey",
                "warehouse_id": "PORT-STMALO",
                "waypoints": [
                    (48.698, -2.055),
                    (48.772, -1.965),
                    (48.848, -1.865),
                ],
                "end": (48.848, -1.865),
                "cargos": [
                    ("Vedette Express Golfe Normand-Breton", 3),
                    ("Navette Tourisme Littoral", 1),
                ],
            },
            {
                "axis": "Baie de Seine (Manche) -> Approche Chenal Le Havre / Caen",
                "warehouse_id": "PORT-BAIE-SEINE",
                "waypoints": [
                    (49.445, -0.265),
                    (49.468, -0.145),
                    (49.488, -0.025),
                ],
                "end": (49.488, -0.025),
                "cargos": [
                    ("Navette Pilote & Vedette Rade Manche", 3),
                    ("Liaison Maritime Baie de Seine", 2),
                ],
            },
        ],
        "minor_incidents": [
            (
                35,
                "Encombrement passe portuaire & attente libération poste à quai",
                "Capitainerie, le roulier fret n'a pas terminé sa manœuvre d'appareillage, attente en rade de 35 minutes.",
                "Décalage embarquement retour sans rupture de correspondance.",
            ),
            (
                40,
                "Courant de vive-eau contraire & réduction allure sécurité",
                "Fort clapot dans le chenal, allure réduite à 12 nœuds pour le confort des passagers (+40 min).",
                "Équipe d'amarrage prévenue du nouvel ETA.",
            ),
        ],
        "severe_incidents": [
            (
                60,
                "Houle traversière 2,8 m — Accostage reporté & correspondance TGV",
                "Houle traversière trop forte sur le môle principal, déroutement vers le port abri secondaire (+60 min).",
                "85 passagers avec correspondance TGV — Affréter navettes bus terrestres.",
            ),
            (
                75,
                "Alarme surchauffe propulseur bâbord en pleine traversée",
                "Propulseur bâbord coupé par sécurité en mer d'Iroise, poursuite sur un seul moteur à 9 nœuds (+75 min).",
                "Armer la vedette de réserve au port pour assurer la rotation suivante.",
            ),
        ],
    },
    "BTP": {
        "prefix": "BTP",
        "plate_prefix": "BT",
        "driver_prefix": "BTP",
        "urban_scatter": False,
        "lat_jitter": 0.005,
        "lng_jitter": 0.0065,
        "routes": [
            {
                "axis": "Centrale Roissy-Nord -> Chantier Grand Paris Pleyel (A86)",
                "warehouse_id": "CHANTIER-PLEYEL",
                "waypoints": [
                    (49.015, 2.465),
                    (48.965, 2.395),
                    (48.9182, 2.3458),
                ],
                "end": (48.9182, 2.3458),
                "cargos": [
                    ("Toupie 8 m³ Béton Structurel C50/60", 3),
                    ("Camion Pompe à Béton 42 m", 2),
                ],
            },
            {
                "axis": "Centrale Est-Lyonnais -> Chantier IGH Lyon Part-Dieu",
                "warehouse_id": "CHANTIER-LYON",
                "waypoints": [
                    (45.735, 5.055),
                    (45.751, 4.952),
                    (45.7612, 4.8565),
                ],
                "end": (45.7612, 4.8565),
                "cargos": [
                    ("Toupie 8 m³ Béton Haute Performance", 3),
                    ("Semi Armatures Acier Préassemblées", 2),
                ],
            },
            {
                "axis": "Base Muret / Colomiers -> Viaduc Génie Civil Toulouse",
                "warehouse_id": "CHANTIER-TOULOUSE",
                "waypoints": [
                    (43.475, 1.335),
                    (43.552, 1.388),
                    (43.6119, 1.454),
                ],
                "end": (43.6119, 1.454),
                "cargos": [
                    ("Porte-Char Pelle Hydraulique 24T", 2),
                    ("Convoi Poutres Précontraintes", 2),
                ],
            },
            {
                "axis": "Carrière Bolbec (A29) -> Chantier Portuaire Est Le Havre",
                "warehouse_id": "CENTRAL-HAVRE",
                "waypoints": [
                    (49.575, 0.475),
                    (49.542, 0.325),
                    (49.505, 0.185),
                ],
                "end": (49.505, 0.185),
                "cargos": [
                    ("Benne 20T Grave & Granulats", 1),
                    ("Enrobés Tièdes Voirie Portuaire", 2),
                ],
            },
            {
                "axis": "Centrale Saint-André -> Chantier Pont Bordeaux",
                "warehouse_id": "CHANTIER-BDX",
                "waypoints": [
                    (44.992, -0.445),
                    (44.912, -0.505),
                    (44.835, -0.548),
                ],
                "end": (44.835, -0.548),
                "cargos": [
                    ("Toupie 8 m³ Béton Ouvrage d'Art", 3),
                    ("Convoi Coffrages Métalliques", 2),
                ],
            },
            {
                "axis": "Carrière Artois -> Chantier Métropole Lille",
                "warehouse_id": "CHANTIER-LILLE",
                "waypoints": [
                    (50.435, 2.845),
                    (50.532, 2.955),
                    (50.625, 3.065),
                ],
                "end": (50.625, 3.065),
                "cargos": [
                    ("Toupie Béton Autoplaçant Radier", 3),
                    ("Benne Enrochement & Grave", 1),
                ],
            },
            {
                "axis": "Centrale Aix-Les Milles -> Chantier Euroméditerranée",
                "warehouse_id": "CHANTIER-MRS",
                "waypoints": [
                    (43.505, 5.388),
                    (43.415, 5.386),
                    (43.322, 5.388),
                ],
                "end": (43.322, 5.388),
                "cargos": [
                    ("Toupie 8 m³ Béton Bas Carbone", 3),
                    ("Porte-Char Foreuse Pieux", 2),
                ],
            },
            {
                "axis": "Centrale Carquefou -> Chantier CHU Île de Nantes",
                "warehouse_id": "CHANTIER-NTE",
                "waypoints": [
                    (47.305, -1.482),
                    (47.258, -1.518),
                    (47.206, -1.552),
                ],
                "end": (47.206, -1.552),
                "cargos": [
                    ("Toupie Béton Haute Résistance", 3),
                    ("Semi Treillis Soudés", 1),
                ],
            },
            {
                "axis": "Carrière Brumath -> Chantier Contournement Strasbourg",
                "warehouse_id": "CHANTIER-STR",
                "waypoints": [
                    (48.732, 7.708),
                    (48.655, 7.728),
                    (48.578, 7.748),
                ],
                "end": (48.578, 7.748),
                "cargos": [
                    ("Enrobés Bitumineux Autoroutiers", 2),
                    ("Benne Granulats Concassés", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                32,
                "Restriction gabarit porte-char & décalage créneau grue",
                "Centrale BTP, déviation gabarit sur la rocade (+32 min), décalage levage grue mobile demandé.",
                "Grue mobile disponible sur le créneau suivant sans arrêt de coulage.",
            ),
            (
                28,
                "File d'attente bascule carrière & régulation accès chantier",
                "Attente modérée à la pesée sortie carrière (+28 min), suivi GPS actif.",
                "Zone de bennage dégagée par le chef de chantier.",
            ),
        ],
        "severe_incidents": [
            (
                54,
                "Blocage A86 — Risque prise béton C50/60 en cuve (seuil 120 min)",
                "Urgence centrale BPE ! Bloqué sur l'A86 avec 8 m³ de béton C50/60 gâché depuis 104 minutes (+54 min).",
                "Pompe 42 m en attente radier continu — Arbitrer adjuvant retardateur ou relance centrale.",
            ),
        ],
    },
    "ENERGIE": {
        "prefix": "ENR",
        "plate_prefix": "EN",
        "driver_prefix": "ENR",
        "urban_scatter": False,
        "lat_jitter": 0.005,
        "lng_jitter": 0.006,
        "routes": [
            {
                "axis": "Base Cergy / Nanterre -> Poste Source HTA La Défense",
                "warehouse_id": "POSTE-HTA-DEFENSE",
                "waypoints": [
                    (49.035, 2.075),
                    (48.962, 2.155),
                    (48.8955, 2.223),
                ],
                "end": (48.8955, 2.223),
                "cargos": [
                    ("Nacelle HTA & Groupe Électrogène 250 kVA", 3),
                ],
            },
            {
                "axis": "Centre Technique Vienne -> Réseau Secours CHU Lyon",
                "warehouse_id": "RESEAU-CHU-LYON",
                "waypoints": [
                    (45.535, 4.875),
                    (45.642, 4.878),
                    (45.7435, 4.883),
                ],
                "end": (45.7435, 4.883),
                "cargos": [
                    ("Unité Mobile Chloration & Secours Élec", 3),
                ],
            },
            {
                "axis": "Pôle Télécom Aix -> Dorsale Fibre Datacenter Marseille Nord",
                "warehouse_id": "BACKBONE-MRS2",
                "waypoints": [
                    (43.528, 5.442),
                    (43.435, 5.405),
                    (43.348, 5.388),
                ],
                "end": (43.348, 5.388),
                "cargos": [
                    ("Laboratoire Soudure Fibre Optique 144FO", 2),
                ],
            },
            {
                "axis": "Centre Exploitation Libourne -> Réseau Eau Bordeaux",
                "warehouse_id": "STATION-EAU-BDX",
                "waypoints": [
                    (44.915, -0.245),
                    (44.882, -0.405),
                    (44.852, -0.562),
                ],
                "end": (44.852, -0.562),
                "cargos": [
                    ("Fourgon Hydraulique & Vannes Secteur", 1),
                ],
            },
            {
                "axis": "Base Artois Douai -> Poste 225 kV Métropole Lille",
                "warehouse_id": "POSTE-HTA-LILLE",
                "waypoints": [
                    (50.372, 3.08),
                    (50.495, 3.072),
                    (50.618, 3.065),
                ],
                "end": (50.618, 3.065),
                "cargos": [
                    ("Camion Essais Diélectriques HTA", 3),
                ],
            },
            {
                "axis": "Base Montauban -> Poste Réseau Toulouse Nord",
                "warehouse_id": "POSTE-HTA-TLS",
                "waypoints": [
                    (44.015, 1.355),
                    (43.812, 1.398),
                    (43.628, 1.438),
                ],
                "end": (43.628, 1.438),
                "cargos": [
                    ("Groupe Électrogène Mobile 400 kVA", 3),
                ],
            },
            {
                "axis": "Centre Savenay -> Poste Réseau Nantes Atlantique",
                "warehouse_id": "POSTE-HTA-NTE",
                "waypoints": [
                    (47.362, -1.942),
                    (47.295, -1.755),
                    (47.225, -1.565),
                ],
                "end": (47.225, -1.565),
                "cargos": [
                    ("Équipe Réflectométrie & Tirage Fibre", 2),
                ],
            },
            {
                "axis": "Centre Haguenau -> Poste Interconnexion Strasbourg",
                "warehouse_id": "POSTE-HTA-STR",
                "waypoints": [
                    (48.815, 7.788),
                    (48.702, 7.768),
                    (48.588, 7.752),
                ],
                "end": (48.588, 7.752),
                "cargos": [
                    ("Unité Mobile Détection Fuite Réseau Eau", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                26,
                "Pompage chambre télécom avant soudure fibre 144FO",
                "PC Réseau, pompage préalable requis dans la chambre de tirage (+26 min), lien BGP secondaire actif.",
                "GTR opérateur maintenu sous le seuil critique.",
            ),
        ],
        "severe_incidents": [
            (
                48,
                "Coupure HTA 20 kV (clinique + 1 400 foyers) & groupe 250 kVA bloqué",
                "PC Réseau, accès pont saturé avec la remorque groupe 250 kVA (+48 min), autonomie onduleur clinique critique.",
                "Valider télécommande boucle HTA de secours ou réaffectation équipe habilitée H2V.",
            ),
        ],
    },
    "SECURITE": {
        "prefix": "SEC",
        "plate_prefix": "SC",
        "driver_prefix": "SEC",
        "urban_scatter": False,
        "lat_jitter": 0.0045,
        "lng_jitter": 0.006,
        "routes": [
            {
                "axis": "Corridor Blindé Roissy -> Centre Fort Fiduciaire IDF",
                "warehouse_id": "FORT-IDF",
                "waypoints": [
                    (49.045, 2.515),
                    (48.988, 2.438),
                    (48.932, 2.368),
                ],
                "end": (48.932, 2.368),
                "cargos": [
                    ("Convoi Blindé Fonds & Valeurs (Niveau P3)", 3),
                ],
            },
            {
                "axis": "Itinéraire Sécurisé Nord-Rhône -> Sas Bancaire Lyon",
                "warehouse_id": "SAS-BANQUE-LYON",
                "waypoints": [
                    (45.925, 4.735),
                    (45.842, 4.798),
                    (45.7602, 4.859),
                ],
                "end": (45.7602, 4.859),
                "cargos": [
                    ("Approvisionnement Fiduciaire DAB Critiques", 3),
                ],
            },
            {
                "axis": "Corridor Salon-Miramas -> Périmètre Industriel Istres/Fos",
                "warehouse_id": "SITE-SEVESO-FOS",
                "waypoints": [
                    (43.64, 5.095),
                    (43.545, 5.015),
                    (43.452, 4.962),
                ],
                "end": (43.452, 4.962),
                "cargos": [
                    ("Patrouille Cynophile & Levée de Doute Vidéo", 2),
                ],
            },
            {
                "axis": "Boucle Métropole Arras -> Coffre Fiduciaire Lille",
                "warehouse_id": "COFFRE-RETAIL-LIL",
                "waypoints": [
                    (50.365, 2.865),
                    (50.495, 2.985),
                    (50.619, 3.112),
                ],
                "end": (50.619, 3.112),
                "cargos": [
                    ("Ronde Mobile & Collecte Scellés", 1),
                ],
            },
            {
                "axis": "Corridor Gironde -> Centre Fort Bordeaux Lac",
                "warehouse_id": "FORT-BDX",
                "waypoints": [
                    (44.655, -0.355),
                    (44.765, -0.465),
                    (44.872, -0.568),
                ],
                "end": (44.872, -0.568),
                "cargos": [
                    ("Convoi Fiduciaire Banque & Retail", 3),
                ],
            },
            {
                "axis": "Axe Sécurisé Occitanie -> Centre Fort Toulouse",
                "warehouse_id": "FORT-TLS",
                "waypoints": [
                    (43.795, 1.325),
                    (43.705, 1.385),
                    (43.618, 1.442),
                ],
                "end": (43.618, 1.442),
                "cargos": [
                    ("Approvisionnement Automates Bancaires", 2),
                ],
            },
            {
                "axis": "Itinéraire Atlantique -> Centre Fort Nantes Est",
                "warehouse_id": "FORT-NTE",
                "waypoints": [
                    (47.365, -1.185),
                    (47.295, -1.355),
                    (47.232, -1.512),
                ],
                "end": (47.232, -1.512),
                "cargos": [
                    ("Collecte Scellés Grande Distribution", 1),
                ],
            },
            {
                "axis": "Corridor Rhin -> Centre Fort Strasbourg",
                "warehouse_id": "FORT-STR",
                "waypoints": [
                    (48.325, 7.525),
                    (48.455, 7.635),
                    (48.578, 7.742),
                ],
                "end": (48.578, 7.742),
                "cargos": [
                    ("Transfert Valeurs Transfrontalier (4-Yeux)", 3),
                ],
            },
        ],
        "minor_incidents": [
            (
                18,
                "Filtrage badges poste de garde zone Seveso",
                "PC Sûreté, attente contrôle filtrage au poste principal (+18 min), caméras thermiques nominales.",
                "Protocole périmétrique conforme.",
            ),
        ],
        "severe_incidents": [
            (
                36,
                "Immobilisation hors corridor géofencé & sas biométrique verrouillé",
                "PC Sûreté, axe barré sans préavis, arrêt hors corridor autorisé (+36 min) et fenêtre sas Centre Fort expirée.",
                "Protocole 4-Yeux obligatoire : réattribuer sas temporisé ou dérouter vers point d'appui sécurisé.",
            ),
        ],
    },
    "DERNIERKM": {
        "prefix": "LKM",
        "plate_prefix": "LK",
        "driver_prefix": "LKM",
        "urban_scatter": False,
        "lat_jitter": 0.004,
        "lng_jitter": 0.005,
        "routes": [
            {
                "axis": "Plateforme Rungis -> Micro-Hub Paris Centre ZFE",
                "warehouse_id": "MICROHUB-PARIS-ZFE",
                "waypoints": [
                    (48.752, 2.352),
                    (48.808, 2.35),
                    (48.8635, 2.3485),
                ],
                "end": (48.8635, 2.3485),
                "cargos": [
                    ("26 Commandes Frais & Santé Horodatées 1h", 3),
                ],
            },
            {
                "axis": "Hub Logistique Vénissieux -> Tournée Lyon Presqu'île",
                "warehouse_id": "HUB-FRAIS-LYON",
                "waypoints": [
                    (45.692, 4.885),
                    (45.726, 4.858),
                    (45.7578, 4.832),
                ],
                "end": (45.7578, 4.832),
                "cargos": [
                    ("Tournée Alimentaire Frais Contrôlé", 3),
                ],
            },
            {
                "axis": "Plateforme La Valentine -> Consignes Marseille Est",
                "warehouse_id": "CONSIGNE-PRADO-MRS",
                "waypoints": [
                    (43.292, 5.515),
                    (43.285, 5.455),
                    (43.278, 5.402),
                ],
                "end": (43.278, 5.402),
                "cargos": [
                    ("Lot 85 Colis Relais & Consignes 24/7", 2),
                ],
            },
            {
                "axis": "Hub Bruges / Lac -> Tournée Bordeaux Chartrons",
                "warehouse_id": "DEPOT-CHARTRONS-BDX",
                "waypoints": [
                    (44.918, -0.595),
                    (44.886, -0.581),
                    (44.8565, -0.568),
                ],
                "end": (44.8565, -0.568),
                "cargos": [
                    ("Colis Messagerie Urbaine Standard", 1),
                ],
            },
            {
                "axis": "Plateforme Lesquin -> Micro-Hub Vieux-Lille ZFE",
                "warehouse_id": "MICROHUB-LILLE-ZFE",
                "waypoints": [
                    (50.575, 3.112),
                    (50.608, 3.088),
                    (50.6385, 3.0635),
                ],
                "end": (50.6385, 3.0635),
                "cargos": [
                    ("Livraisons Express E-commerce Créneau 1h", 3),
                ],
            },
            {
                "axis": "Hub Eurocentre -> Micro-Hub Toulouse Capitole",
                "warehouse_id": "MICROHUB-TLS-ZFE",
                "waypoints": [
                    (43.745, 1.385),
                    (43.675, 1.415),
                    (43.6045, 1.444),
                ],
                "end": (43.6045, 1.444),
                "cargos": [
                    ("Tournée Cyclo-Logistique & VUL Électrique", 2),
                ],
            },
            {
                "axis": "Plateforme Rezé -> Micro-Hub Nantes Centre",
                "warehouse_id": "MICROHUB-NTE-ZFE",
                "waypoints": [
                    (47.162, -1.545),
                    (47.189, -1.551),
                    (47.2155, -1.5565),
                ],
                "end": (47.2155, -1.5565),
                "cargos": [
                    ("Paniers Frais Urbains Sous Température", 3),
                ],
            },
            {
                "axis": "Hub Reichstett -> Micro-Hub Strasbourg Grande-Île",
                "warehouse_id": "MICROHUB-STR-ZFE",
                "waypoints": [
                    (48.648, 7.758),
                    (48.615, 7.753),
                    (48.582, 7.7485),
                ],
                "end": (48.582, 7.7485),
                "cargos": [
                    ("Distribution Colis Relais & Lockers ZFE", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                24,
                "Consigne automatique saturée — Redirection relais partenaire",
                "Dispatch urbain, locker Prado complet à 100 % (+24 min), redirection de 12 colis à 800 m.",
                "Codes retrait clients régénérés automatiquement.",
            ),
        ],
        "severe_incidents": [
            (
                46,
                "Axe ZFE bloqué + batterie VUL critique (13 %) sur créneau frais 1h",
                "Dispatch ZFE, coincé dans Paris Centre avec groupe froid actif, batterie VUL à 13 % et 26 commandes 1h à bord (+46 min).",
                "Valider transfert immédiat sur vélos-cargos / VUL relais depuis le Micro-Hub.",
            ),
        ],
    },
    "ASSISTANCE": {
        "prefix": "DEP",
        "plate_prefix": "DP",
        "driver_prefix": "DEP",
        "urban_scatter": False,
        "lat_jitter": 0.005,
        "lng_jitter": 0.0065,
        "routes": [
            {
                "axis": "Base Senlis -> Intervention BAU Autoroute A1 Roissy",
                "warehouse_id": "BASE-BAU-A1",
                "waypoints": [
                    (49.205, 2.585),
                    (49.102, 2.552),
                    (48.995, 2.518),
                ],
                "end": (48.995, 2.518),
                "cargos": [
                    ("Plateau Lourd — Famille Immobilisée sur BAU", 3),
                ],
            },
            {
                "axis": "Pôle Versailles -> Périphérique Ouest & Sous-Sols",
                "warehouse_id": "POLE-ASSIST-OUEST",
                "waypoints": [
                    (48.802, 2.135),
                    (48.842, 2.198),
                    (48.881, 2.262),
                ],
                "end": (48.881, 2.262),
                "cargos": [
                    ("Dépanneuse Panier Surbaissé 1m90 & VE", 3),
                ],
            },
            {
                "axis": "Base Givors -> Remorquage A7 Vallée du Rhône Vienne",
                "warehouse_id": "BASE-A7-VIENNE",
                "waypoints": [
                    (45.595, 4.775),
                    (45.562, 4.825),
                    (45.525, 4.875),
                ],
                "end": (45.525, 4.875),
                "cargos": [
                    ("Plateau Porte-Voiture + Taxi Relais", 2),
                ],
            },
            {
                "axis": "Secteur Saint-Maximin -> Assistance Autoroute A8 Aix",
                "warehouse_id": "ATELIER-A8-AIX",
                "waypoints": [
                    (43.455, 5.855),
                    (43.485, 5.652),
                    (43.518, 5.447),
                ],
                "end": (43.518, 5.447),
                "cargos": [
                    ("Véhicule Atelier Dépannage Sur Place", 1),
                ],
            },
            {
                "axis": "Base Nord-Gironde -> Assistance Rocade A10 Bordeaux",
                "warehouse_id": "BASE-A10-BDX",
                "waypoints": [
                    (45.065, -0.435),
                    (44.965, -0.495),
                    (44.868, -0.548),
                ],
                "end": (44.868, -0.548),
                "cargos": [
                    ("Évacuation Urgence BAU Autoroute A10", 3),
                ],
            },
            {
                "axis": "Base Lens / Hénin -> Intervention Échangeur A1 Lille",
                "warehouse_id": "BASE-A1-LILLE",
                "waypoints": [
                    (50.415, 2.955),
                    (50.505, 3.015),
                    (50.592, 3.072),
                ],
                "end": (50.592, 3.072),
                "cargos": [
                    ("Remorquage Utilitaire & Prise en Charge Assurés", 2),
                ],
            },
            {
                "axis": "Base Lauragais -> Assistance Autoroute A61 Toulouse",
                "warehouse_id": "BASE-A61-TLS",
                "waypoints": [
                    (43.405, 1.715),
                    (43.495, 1.595),
                    (43.575, 1.482),
                ],
                "end": (43.575, 1.482),
                "cargos": [
                    ("Plateau Rapide Sécurité Autoroutière", 3),
                ],
            },
            {
                "axis": "Base Ancenis -> Assistance Autoroute A11 Nantes",
                "warehouse_id": "BASE-A11-NTE",
                "waypoints": [
                    (47.372, -1.178),
                    (47.305, -1.345),
                    (47.245, -1.505),
                ],
                "end": (47.245, -1.505),
                "cargos": [
                    ("Dépannage Véhicule Électrique Haute Tension", 2),
                ],
            },
            {
                "axis": "Base Saverne -> Assistance Autoroute A4 Strasbourg",
                "warehouse_id": "BASE-A4-STR",
                "waypoints": [
                    (48.742, 7.365),
                    (48.675, 7.545),
                    (48.605, 7.715),
                ],
                "end": (48.605, 7.715),
                "cargos": [
                    ("Atelier Mobile Batterie & Pneumatiques", 1),
                ],
            },
        ],
        "minor_incidents": [
            (
                25,
                "Ralentissement péage A7 avant chargement plateau",
                "Plateau Assistance, retenue au péage Vienne Sud (+25 min), taxi relais pré-réservé pour les passagers.",
                "Garage agréé informé de l'heure d'arrivée.",
            ),
        ],
        "severe_incidents": [
            (
                45,
                "Bouchon compact A1 — Dépassement SLA sécurité BAU 30 min (famille sur BAU)",
                "Plateau Assistance, bloqué à 5 km du PK sur l'A1 (+45 min), impossible d'évacuer la famille sur BAU sous 30 min.",
                "Valider sous-traitance immédiate au confrère agréé entrant par l'échangeur aval.",
            ),
        ],
    },
    "INTERSITE": {
        "prefix": "NAV",
        "plate_prefix": "RL",
        "driver_prefix": "PCC",
        "urban_scatter": False,
        "lat_jitter": 0.0025,
        "lng_jitter": 0.0035,
        "routes": [
            {
                "axis": "Voie Dédiée CDGVAL — Parking PR <-> Terminal 1 <-> Gare TGV T2E",
                "warehouse_id": "TERM-VAL-CDG",
                "waypoints": [
                    (49.0085, 2.522),
                    (49.011, 2.546),
                    (49.0045, 2.571),
                ],
                "end": (49.0045, 2.571),
                "cargos": [
                    ("Rame 110 Passagers Correspondance TGV / Vol", 3),
                ],
            },
            {
                "axis": "Liaison Ferrée Saclay — Massy TGV <-> Technocentre Usine 3x8",
                "warehouse_id": "RAIL-TECHNOCENTRE",
                "waypoints": [
                    (48.725, 2.258),
                    (48.732, 2.165),
                    (48.7495, 2.0715),
                ],
                "end": (48.7495, 2.0715),
                "cargos": [
                    ("Navette Relève Équipe Production 3x8", 3),
                ],
            },
            {
                "axis": "Boucle Site Propre — Colomiers <-> Pôle Aéro Blagnac",
                "warehouse_id": "NAV-AERO-TLS",
                "waypoints": [
                    (43.611, 1.318),
                    (43.623, 1.345),
                    (43.635, 1.372),
                ],
                "end": (43.635, 1.372),
                "cargos": [
                    ("Liaison Ingénierie & Outillage Cabine", 2),
                ],
            },
            {
                "axis": "Métro Automatique — Campus Villeneuve-d'Ascq <-> CHU & Gare Lille",
                "warehouse_id": "HUB-CAMPUS-LIL",
                "waypoints": [
                    (50.611, 3.142),
                    (50.628, 3.085),
                    (50.611, 3.0345),
                ],
                "end": (50.611, 3.0345),
                "cargos": [
                    ("Rotation Régulière Campus <-> Gare", 1),
                ],
            },
            {
                "axis": "Liaison Express — Lyon Part-Dieu <-> Aéroport Saint-Exupéry",
                "warehouse_id": "RAIL-LYON-EXP",
                "waypoints": [
                    (45.7605, 4.861),
                    (45.748, 4.972),
                    (45.7256, 5.0811),
                ],
                "end": (45.7256, 5.0811),
                "cargos": [
                    ("Rame Express Correspondance TGV / Long-Courrier", 3),
                ],
            },
            {
                "axis": "Voie Automatique Orlyval — Antony RER <-> Terminaux Orly",
                "warehouse_id": "TERM-ORLYVAL",
                "waypoints": [
                    (48.7545, 2.301),
                    (48.741, 2.332),
                    (48.7285, 2.365),
                ],
                "end": (48.7285, 2.365),
                "cargos": [
                    ("Navette Automatique Inter-Terminaux", 2),
                ],
            },
            {
                "axis": "Liaison Site Propre — Gare Bordeaux Saint-Jean <-> Aéroparc Mérignac",
                "warehouse_id": "NAV-AERO-BDX",
                "waypoints": [
                    (44.826, -0.556),
                    (44.831, -0.635),
                    (44.829, -0.712),
                ],
                "end": (44.829, -0.712),
                "cargos": [
                    ("Navette Cadencée Pôle Aéronautique", 2),
                ],
            },
            {
                "axis": "Tram-Train — Gare Centrale Strasbourg <-> Campus Illkirch",
                "warehouse_id": "NAV-CAMPUS-STR",
                "waypoints": [
                    (48.585, 7.735),
                    (48.555, 7.736),
                    (48.524, 7.738),
                ],
                "end": (48.524, 7.738),
                "cargos": [
                    ("Rotation Inter-Campus & Technopôle", 1),
                ],
            },
            {
                "axis": "Tram-Train Erdre — Nantes Gare Nord <-> Nort-sur-Erdre",
                "warehouse_id": "NAV-TRAMTRAIN-NTE",
                "waypoints": [
                    (47.218, -1.542),
                    (47.295, -1.522),
                    (47.372, -1.505),
                ],
                "end": (47.372, -1.505),
                "cargos": [
                    ("Rame Tram-Train Cadencée Périurbaine", 2),
                ],
            },
        ],
        "minor_incidents": [
            (
                16,
                "Régulation espacement rames sur carrefour site propre",
                "PCC Inter-Sites, léger décalage de cadencement (+16 min), navette de renfort insérée.",
                "Correspondances internes assurées.",
            ),
        ],
        "severe_incidents": [
            (
                32,
                "Défaut verrouillage porte palière — 110 passagers en correspondance TGV",
                "PCC Rail, rame bloquée à quai par mise en sécurité porte palière (+32 min), départ TGV dans 18 min.",
                "Valider maintien correspondance (Hold) et injection immédiate de 2 bus de substitution.",
            ),
        ],
    },
}

_BUILTIN_UI_DEFAULT_DEPOT_IDS: set[str] = {
    "CONSTRUCTION",
    "ECOMMERCE_HUB",
    "ESCALE_LOUVRE",
    "GARE_LYON",
    "JIT_FACTORY",
    "LA_DEFENSE",
    "PORT_EXPORT",
    "STANDARD_WH",
}

ALL_BUILTIN_WAREHOUSE_COORDS: dict[str, tuple[float, float]] = {
    "ATELIER-A8-AIX": (43.5180, 5.4470),
    "BACKBONE-MRS2": (43.3480, 5.3880),
    "BASE-A1-LILLE": (50.5920, 3.0720),
    "BASE-A10-BDX": (44.8680, -0.5480),
    "BASE-A11-NTE": (47.2450, -1.5050),
    "BASE-A4-STR": (48.6050, 7.7150),
    "BASE-A61-TLS": (43.5750, 1.4820),
    "BASE-A7-VIENNE": (45.5250, 4.8750),
    "BASE-BAU-A1": (48.9950, 2.5180),
    "CENTRAL-HAVRE": (49.5050, 0.1850),
    "CHANTIER-BDX": (44.8350, -0.5480),
    "CHANTIER-LILLE": (50.6250, 3.0650),
    "CHANTIER-LYON": (45.7612, 4.8565),
    "CHANTIER-MRS": (43.3220, 5.3880),
    "CHANTIER-NTE": (47.2060, -1.5520),
    "CHANTIER-PLEYEL": (48.9182, 2.3458),
    "CHANTIER-STR": (48.5780, 7.7480),
    "CHANTIER-TOULOUSE": (43.6119, 1.4540),
    "CHU-BORDEAUX": (44.8286, -0.6062),
    "CHU-LILLE": (50.6110, 3.0360),
    "CHU-NANTES": (47.2120, -1.5540),
    "CHU-STRASBOURG": (48.5755, 7.7415),
    "CHU-TOULOUSE": (43.6085, 1.4020),
    "COFFRE-RETAIL-LIL": (50.6190, 3.1120),
    "CONSIGNE-PRADO-MRS": (43.2780, 5.4020),
    "CONSTRUCTION": (44.8378, -0.5792),
    "DEPOT-CHARTRONS-BDX": (44.8565, -0.5680),
    "DZ-BIARRITZ": (43.4684, -1.5233),
    "DZ-CANNES": (43.5528, 7.0174),
    "DZ-COURCHEVEL": (45.3970, 6.6340),
    "DZ-DEAUVILLE": (49.3653, 0.1544),
    "DZ-DINARD": (48.5878, -2.0797),
    "DZ-LETOUQUET": (50.5175, 1.6270),
    "DZ-PROVENCE": (43.9110, 5.2000),
    "DZ-STTROPEZ": (43.2310, 6.6620),
    "ECOMMERCE_HUB": (45.7640, 4.8357),
    "ESCALE_BORDEAUX": (44.8626, -0.5504),
    "ESCALE_EIFFEL": (48.8584, 2.2945),
    "ESCALE_LILLE": (50.6372, 3.0633),
    "ESCALE_LOIRE": (47.3941, 0.6848),
    "ESCALE_LOUVRE": (48.8606, 2.3376),
    "ESCALE_LYON": (45.7578, 4.8320),
    "ESCALE_MARSEILLE": (43.3080, 5.3880),
    "ESCALE_NICE": (43.7240, 7.2720),
    "ESCALE_STRASBOURG": (48.5818, 7.7506),
    "FORT-BDX": (44.8720, -0.5680),
    "FORT-IDF": (48.9320, 2.3680),
    "FORT-NTE": (47.2320, -1.5120),
    "FORT-STR": (48.5780, 7.7420),
    "FORT-TLS": (43.6180, 1.4420),
    "GARE_LYON": (48.8443, 2.3744),
    "HOP-LYON": (45.7435, 4.8830),
    "HOP-NECKER": (48.8458, 2.3156),
    "HOP-TIMONE": (43.2980, 5.4050),
    "HUB-CAMPUS-LIL": (50.6110, 3.0345),
    "HUB-FRAIS-LYON": (45.7578, 4.8320),
    "HUB_BORDEAUX": (44.8283, -0.7156),
    "HUB_CDG": (49.0097, 2.5479),
    "HUB_LILLE": (50.5633, 3.0869),
    "HUB_LYON": (45.7256, 5.0811),
    "HUB_MARSEILLE": (43.4450, 5.2350),
    "HUB_NANTES": (47.1532, -1.6107),
    "HUB_NICE": (43.7260, 7.2180),
    "HUB_ORLY": (48.7262, 2.3652),
    "HUB_STRASBOURG": (48.5383, 7.6282),
    "HUB_TOULOUSE": (43.6291, 1.3638),
    "JIT_FACTORY": (50.6292, 3.0573),
    "LA_DEFENSE": (48.8918, 2.2384),
    "MICROHUB-LILLE-ZFE": (50.6385, 3.0635),
    "MICROHUB-NTE-ZFE": (47.2155, -1.5565),
    "MICROHUB-PARIS-ZFE": (48.8635, 2.3485),
    "MICROHUB-STR-ZFE": (48.5820, 7.7485),
    "MICROHUB-TLS-ZFE": (43.6045, 1.4440),
    "NAV-AERO-BDX": (44.8290, -0.7120),
    "NAV-AERO-TLS": (43.6350, 1.3720),
    "NAV-CAMPUS-STR": (48.5240, 7.7380),
    "NAV-TRAMTRAIN-NTE": (47.3720, -1.5050),
    "POLE-ASSIST-OUEST": (48.8810, 2.2620),
    "PORT-BAIE-SEINE": (49.4880, -0.0250),
    "PORT-BELLEILE": (47.3860, -3.1220),
    "PORT-FRIOUL-MRS": (43.2720, 5.2920),
    "PORT-LERINS-CANNES": (43.5020, 7.0550),
    "PORT-OUESSANT": (48.4380, -5.0250),
    "PORT-PORQUEROLLES": (43.0210, 6.2150),
    "PORT-RE": (46.1350, -1.3750),
    "PORT-STMALO": (48.8480, -1.8650),
    "PORT_EXPORT": (49.5050, 0.1750),
    "POSTE-HTA-DEFENSE": (48.8955, 2.2230),
    "POSTE-HTA-LILLE": (50.6180, 3.0650),
    "POSTE-HTA-NTE": (47.2250, -1.5650),
    "POSTE-HTA-STR": (48.5880, 7.7520),
    "POSTE-HTA-TLS": (43.6280, 1.4380),
    "RAIL-LYON-EXP": (45.7256, 5.0811),
    "RAIL-TECHNOCENTRE": (48.7495, 2.0715),
    "RESEAU-CHU-LYON": (45.7435, 4.8830),
    "SAS-BANQUE-LYON": (45.7602, 4.8590),
    "SECTEUR-BDX": (44.8265, -0.5580),
    "SECTEUR-EST": (48.8400, 2.3830),
    "SECTEUR-LILLE": (50.6380, 3.0730),
    "SECTEUR-NTE": (47.2145, -1.5415),
    "SECTEUR-SUD": (43.3050, 5.3920),
    "SECTEUR-TLS": (43.6115, 1.4340),
    "SITE-SEVESO-FOS": (43.4520, 4.9620),
    "STANDARD_WH": (44.8378, -0.5792),
    "STATION-EAU-BDX": (44.8520, -0.5620),
    "TERM-ORLYVAL": (48.7285, 2.3650),
    "TERM-VAL-CDG": (49.0045, 2.5710),
    "TOUR-DEFENSE": (48.8924, 2.2360),
    "TOUR-PARTDIEU": (45.7612, 4.8565),
    "WH-BDX": (44.8378, -0.5792),
    "WH-BRS": (48.3904, -4.4861),
    "WH-CLE": (45.7772, 3.0870),
    "WH-LIL": (50.6292, 3.0573),
    "WH-LYO": (45.7640, 4.8357),
    "WH-MET": (49.1193, 6.1757),
    "WH-MPL": (43.6108, 3.8767),
    "WH-MRS": (43.3565, 5.3920),
    "WH-NCE": (43.7280, 7.2180),
    "WH-NTE": (47.2184, -1.5536),
    "WH-RNS": (48.1173, -1.6778),
    "WH-ROU": (49.4432, 1.0999),
    "WH-STR": (48.5734, 7.7521),
    "WH-TLS": (43.6047, 1.4442),
}

# =============================================================================
# CONNEXION COSMOS DB (CLÉ OU IDENTITÉ MANAGÉE ZERO-TRUST) & CACHE PROFIL (15s)
# =============================================================================
container_client = None
if COSMOS_ENDPOINT:
    try:
        if COSMOS_KEY:
            cosmos_client = CosmosClient(COSMOS_ENDPOINT, credential=COSMOS_KEY)
        else:
            from azure.identity import DefaultAzureCredential

            cosmos_client = CosmosClient(
                COSMOS_ENDPOINT, credential=DefaultAzureCredential()
            )
        container_client = cosmos_client.get_database_client(
            COSMOS_DATABASE
        ).get_container_client(COSMOS_CONTAINER)
        print(
            f"✅ [SIMULATEUR] Connecté à Cosmos DB ({COSMOS_DATABASE}/{COSMOS_CONTAINER})"
        )
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️ [SIMULATEUR] Cosmos DB non accessible ({exc}), mode FRET par défaut.")

_RUNTIME_CACHE: dict[str, Any] = {
    "last_check": 0.0,
    "domain_key": "FRET",
    "domain_profile": {},
    "ai_enabled": True,
    "fabric_stopped": False,
    "fabric_only_paused": False,
    "operation_mode": "DEMO",
    "open_hitl_ids": set(),
    "open_hitl_order": [],
    "latest_open_hitl_epoch": 0.0,
    "recently_resolved_hitl_ids": set(),
    "deleted_vehicle_ids": set(),
}

_RECENT_AI_VEHICLE_TS: dict[str, float] = {}
MIN_DEMO_AUTO_INTERVAL_SECONDS = max(
    20.0, float(os.getenv("SIM_MIN_AUTO_INTERVAL_SECONDS", "120.0"))
)
AUTO_INCIDENT_HOLD_SECONDS = max(
    180.0, float(os.getenv("SIM_AUTO_INCIDENT_HOLD_SECONDS", "240.0"))
)


def _read_cosmos_domain_profile_direct() -> dict[str, Any]:
    """Lit directement DOMAIN_PROFILE depuis Cosmos DB si disponible."""
    if container_client is None:
        return {}
    try:
        doc = container_client.read_item(
            item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
        )
        return doc if isinstance(doc, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def get_active_domain_and_state(
    ttl_seconds: float = 15.0,
) -> tuple[str, bool, dict[str, Any], str, bool, bool, set[str]]:
    """Lit DOMAIN_PROFILE, la gouvernance FinOps et les véhicules déjà en attente HITL."""
    now = time.monotonic()
    if (now - float(_RUNTIME_CACHE["last_check"])) < ttl_seconds:
        return (
            str(_RUNTIME_CACHE["domain_key"]),
            bool(_RUNTIME_CACHE["ai_enabled"]),
            dict(_RUNTIME_CACHE["domain_profile"] or {}),
            str(_RUNTIME_CACHE["operation_mode"]),
            bool(_RUNTIME_CACHE["fabric_stopped"]),
            bool(_RUNTIME_CACHE["fabric_only_paused"]),
            set(_RUNTIME_CACHE["open_hitl_ids"]),
        )

    _RUNTIME_CACHE["last_check"] = now
    if container_client is None:
        return (
            str(_RUNTIME_CACHE["domain_key"]),
            bool(_RUNTIME_CACHE["ai_enabled"]),
            dict(_RUNTIME_CACHE["domain_profile"] or {}),
            str(_RUNTIME_CACHE["operation_mode"]),
            bool(_RUNTIME_CACHE["fabric_stopped"]),
            bool(_RUNTIME_CACHE["fabric_only_paused"]),
            set(_RUNTIME_CACHE["open_hitl_ids"]),
        )

    try:
        dom_doc = container_client.read_item(
            item="DOMAIN_PROFILE", partition_key="DOMAIN_PROFILE"
        )
        if isinstance(dom_doc, dict):
            _RUNTIME_CACHE["domain_profile"] = dom_doc
            if dom_doc.get("domain_key"):
                _RUNTIME_CACHE["domain_key"] = (
                    str(dom_doc["domain_key"]).upper().strip()
                )
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [SIMULATEUR] Lecture DOMAIN_PROFILE ignorée : {exc}")

    try:
        gov_docs = list(
            container_client.query_items(
                query=(
                    "SELECT * FROM c WHERE c.id IN "
                    "('SYSTEM_HEARTBEAT', 'SYSTEM_GOVERNANCE', 'FINOPS_GLOBAL_CHOICE', 'SYSTEM_DELETED_VEHICLES')"
                ),
                enable_cross_partition_query=True,
            )
        )
        by_id = {
            str(d.get("id")): d
            for d in gov_docs
            if isinstance(d, dict) and d.get("id")
        }
        hb_doc = by_id.get("SYSTEM_HEARTBEAT") or {}
        gov_doc = by_id.get("SYSTEM_GOVERNANCE") or {}
        choice_doc = by_id.get("FINOPS_GLOBAL_CHOICE") or {}
        del_doc = by_id.get("SYSTEM_DELETED_VEHICLES") or {}
        _RUNTIME_CACHE["deleted_vehicle_ids"] = {
            str(tid).upper().strip()
            for tid in (del_doc.get("deleted_ids") or [])
            if str(tid or "").strip()
        }

        saved_choice = str(
            choice_doc.get("choice_mode")
            or hb_doc.get("finops_saved_choice")
            or gov_doc.get("finops_saved_choice")
            or ""
        ).strip()
        fab_only = bool(
            saved_choice == "fabric_only_paused"
            or hb_doc.get("fabric_only_paused")
            or gov_doc.get("fabric_only_paused")
        )
        manual_stop = bool(
            saved_choice == "manual_stop"
            or hb_doc.get("finops_manual_stop")
            or gov_doc.get("finops_manual_stop")
        )
        raw_stopped = bool(
            hb_doc.get(
                "fabric_transfer_stopped",
                gov_doc.get("fabric_transfer_stopped", False),
            )
        )

        # En mode FABRIC 0 €/H • IA ON (fabric_only_paused sans arrêt manuel), le simulateur reste actif
        _RUNTIME_CACHE["fabric_only_paused"] = bool(fab_only and not manual_stop)
        _RUNTIME_CACHE["fabric_stopped"] = (
            False if _RUNTIME_CACHE["fabric_only_paused"] else raw_stopped
        )
        _RUNTIME_CACHE["ai_enabled"] = bool(
            hb_doc.get("ai_enabled", gov_doc.get("ai_enabled", True))
        ) and not bool(choice_doc.get("ai_paused_only", False))
        _RUNTIME_CACHE["operation_mode"] = str(
            hb_doc.get("operation_mode") or gov_doc.get("operation_mode") or "DEMO"
        ).upper()
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [SIMULATEUR] Lecture gouvernance FinOps ignorée : {exc}")

    try:
        min_resolved_ep = float(time.time() - POST_HITL_RESOLVE_COOLDOWN_SECONDS)
        hitl_docs = list(
            container_client.query_items(
                query=(
                    "SELECT c.id, c.truck_id, c.status, c.hitl_resolved, "
                    "c.hitl_resolved_at_epoch, c.hitl_opened_at, c.timestamp, c.last_signal_at "
                    "FROM c "
                    "WHERE ("
                    "  ((c.requires_human = true OR c.requires_hitl = true) "
                    "   AND (NOT IS_DEFINED(c.hitl_resolved) OR c.hitl_resolved = false)) "
                    "  OR (c.type = 'hitl_arbitration' AND c.status = 'PENDING') "
                    f"  OR (IS_DEFINED(c.hitl_resolved_at_epoch) AND c.hitl_resolved_at_epoch >= {min_resolved_ep:.3f})"
                    ") "
                    "AND NOT STARTSWITH(c.id, 'HIST-') "
                    "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                    "AND NOT STARTSWITH(c.id, 'RBAC') "
                    "AND NOT STARTSWITH(c.id, 'rbac_')"
                ),
                enable_cross_partition_query=True,
            )
        )
        deleted_set = set(_RUNTIME_CACHE.get("deleted_vehicle_ids") or set())
        ts_by_tid: dict[str, str] = {}
        recent_resolved_ids: set[str] = set()
        latest_ep = 0.0
        for row in hitl_docs:
            if not isinstance(row, dict):
                continue
            tid_up = str(row.get("truck_id") or row.get("id") or "").upper().strip()
            if not tid_up or tid_up in deleted_set:
                continue
            st_up = str(row.get("status") or "").upper().strip()
            res_ep = float(row.get("hitl_resolved_at_epoch") or 0.0)
            is_explicitly_resolved = bool(row.get("hitl_resolved")) or (
                st_up in RESOLVED_HITL_STATUSES
            )
            if is_explicitly_resolved:
                if res_ep >= min_resolved_ep:
                    recent_resolved_ids.add(tid_up)
                continue

            raw_iso = str(
                row.get("hitl_opened_at")
                or row.get("timestamp")
                or row.get("last_signal_at")
                or ""
            ).strip()
            prev_iso = ts_by_tid.get(tid_up)
            if prev_iso is None or (raw_iso and raw_iso < prev_iso):
                ts_by_tid[tid_up] = raw_iso
            if raw_iso:
                try:
                    dt_parsed = datetime.fromisoformat(raw_iso)
                    if dt_parsed.tzinfo is None:
                        dt_parsed = dt_parsed.replace(tzinfo=UTC)
                    latest_ep = max(latest_ep, dt_parsed.timestamp())
                except ValueError:
                    latest_ep = max(latest_ep, 0.0)

        ordered_tids = [
            k
            for k, _ in sorted(
                ts_by_tid.items(), key=lambda kv: (kv[1] or "9999", kv[0])
            )
        ]
        open_set = set(ordered_tids)
        _RUNTIME_CACHE["open_hitl_order"] = ordered_tids
        _RUNTIME_CACHE["open_hitl_ids"] = open_set
        _RUNTIME_CACHE["recently_resolved_hitl_ids"] = recent_resolved_ids - open_set
        _RUNTIME_CACHE["latest_open_hitl_epoch"] = latest_ep
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️ [SIMULATEUR] Lecture HITL ouverts ignorée : {exc}")

    if container_client is not None:
        try:
            min_auto_ep = float(time.time() - AUTO_INCIDENT_HOLD_SECONDS)
            auto_docs = list(
                container_client.query_items(
                    query=(
                        "SELECT c.id, c.truck_id, c.status, c.delay_minutes, "
                        "c.timestamp, c.last_signal_at, c.iso_time "
                        "FROM c "
                        "WHERE (c.status = 'AUTO_RESOLVED' OR (IS_DEFINED(c.delay_minutes) AND c.delay_minutes > 15)) "
                        "AND (NOT IS_DEFINED(c.requires_human) OR c.requires_human = false) "
                        "AND (NOT IS_DEFINED(c.requires_hitl) OR c.requires_hitl = false) "
                        "AND NOT STARTSWITH(c.id, 'HIST-') "
                        "AND NOT STARTSWITH(c.id, 'SYSTEM') "
                        "AND NOT STARTSWITH(c.id, 'RBAC') "
                        "AND NOT STARTSWITH(c.id, 'rbac_') "
                        "AND c.id != 'DOMAIN_PROFILE' "
                        "AND c.id != 'FINOPS_GLOBAL_CHOICE'"
                    ),
                    enable_cross_partition_query=True,
                )
            )
            deleted_auto_set = set(_RUNTIME_CACHE.get("deleted_vehicle_ids") or set())
            recent_auto_ids: set[str] = set()
            latest_auto_ep = 0.0
            for a_row in auto_docs:
                if not isinstance(a_row, dict):
                    continue
                a_tid = (
                    str(a_row.get("truck_id") or a_row.get("id") or "")
                    .upper()
                    .strip()
                )
                if not a_tid or a_tid in deleted_auto_set:
                    continue
                a_iso = str(
                    a_row.get("last_signal_at")
                    or a_row.get("timestamp")
                    or a_row.get("iso_time")
                    or ""
                ).strip()
                if not a_iso:
                    continue
                try:
                    dt_a = datetime.fromisoformat(a_iso)
                    if dt_a.tzinfo is None:
                        dt_a = dt_a.replace(tzinfo=UTC)
                    ep_a = dt_a.timestamp()
                    latest_auto_ep = max(latest_auto_ep, ep_a)
                    if ep_a >= min_auto_ep:
                        recent_auto_ids.add(a_tid)
                except ValueError:
                    continue
            _RUNTIME_CACHE["recent_auto_ids"] = recent_auto_ids
            _RUNTIME_CACHE["latest_auto_epoch"] = latest_auto_ep
        except Exception as exc:  # noqa: BLE001
            print(f"ℹ️ [SIMULATEUR] Lecture AUTO récents ignorée : {exc}")

    return (
        str(_RUNTIME_CACHE["domain_key"]),
        bool(_RUNTIME_CACHE["ai_enabled"]),
        dict(_RUNTIME_CACHE["domain_profile"] or {}),
        str(_RUNTIME_CACHE["operation_mode"]),
        bool(_RUNTIME_CACHE["fabric_stopped"]),
        bool(_RUNTIME_CACHE["fabric_only_paused"]),
        set(_RUNTIME_CACHE["open_hitl_ids"]),
    )


def _compute_profile_fingerprint(domain_key: str, profile: dict[str, Any]) -> str:
    """Calcule une empreinte structurelle du profil métier (sans régénérer la flotte lors d'un simple réglage FinOps/cadence)."""
    prefix = str(profile.get("vehicle_prefix") or "").upper().strip()
    travel_mode = str(profile.get("travel_mode") or "").lower().strip()
    depots_sig = ",".join(
        str(d.get("id") or "")
        for d in (profile.get("depots") or [])
        if isinstance(d, dict)
    )
    return f"{domain_key}|{prefix}|{travel_mode}|{depots_sig}"


def _resolve_dynamic_cadence_seconds(
    profile: dict[str, Any] | None,
) -> tuple[float, float]:
    """Lit la cadence HITL et AUTO depuis DOMAIN_PROFILE (finops_rules ou racine)."""
    prof = profile if isinstance(profile, dict) else {}
    fin_rules = (
        prof.get("finops_rules") if isinstance(prof.get("finops_rules"), dict) else {}
    )

    def _parse_sec(raw_val: Any, default_sec: float, max_sec: float) -> float:
        if raw_val is None or raw_val == "":
            return default_sec
        try:
            v = float(raw_val)
        except (TypeError, ValueError):
            return default_sec
        if v <= 0.0:
            return 0.0
        return max(20.0, min(max_sec, v))

    raw_hitl = fin_rules.get("sim_hitl_interval_sec", prof.get("sim_hitl_interval_sec"))
    raw_auto = fin_rules.get("sim_auto_interval_sec", prof.get("sim_auto_interval_sec"))

    hitl_sec = _parse_sec(raw_hitl, HITL_ACTION_INTERVAL_SECONDS, 7200.0)
    auto_sec = _parse_sec(raw_auto, AUTO_ACTION_INTERVAL_SECONDS, 3600.0)
    if auto_sec > 0.0:
        auto_sec = max(MIN_DEMO_AUTO_INTERVAL_SECONDS, auto_sec)
    return hitl_sec, auto_sec


def _resolve_max_open_hitl(profile: dict[str, Any] | None) -> int:
    """Honore sim_max_open_hitl depuis DOMAIN_PROFILE (0 = sans limite), sinon plafond souple (24/30)."""
    prof = profile if isinstance(profile, dict) else {}
    fin_rules = (
        prof.get("finops_rules") if isinstance(prof.get("finops_rules"), dict) else {}
    )
    raw_max = fin_rules.get("sim_max_open_hitl", prof.get("sim_max_open_hitl"))
    if raw_max is not None and raw_max != "":
        try:
            parsed = int(float(raw_max))
            if parsed <= 0:
                return 0
            return min(28, parsed)
        except (TypeError, ValueError):
            pass
    if MAX_OPEN_HITL_DEFAULT > 0:
        return min(28, MAX_OPEN_HITL_DEFAULT)
    return SOFT_MAX_OPEN_HITL_CAP


def _is_sim_total_events_paused(profile: dict[str, Any] | None) -> bool:
    """Retourne True si le mode Arrêt total (Capture / Tuto : HITL + AUTO + GPS figés) est actif."""
    prof = profile if isinstance(profile, dict) else {}
    fin_rules = (
        prof.get("finops_rules") if isinstance(prof.get("finops_rules"), dict) else {}
    )
    raw_flag = fin_rules.get(
        "sim_total_events_paused", prof.get("sim_total_events_paused", False)
    )
    if isinstance(raw_flag, str):
        return raw_flag.strip().lower() in {"1", "true", "yes", "on"}
    return bool(raw_flag)


_CLUMPED_AXIS_SUFFIX_RE = re.compile(
    r"\((?:Entrepôt\s*/\s*Quai|Destination|Station\s*/\s*Hub|Escale\s*/\s*Monument|"
    r"Héliport\s*/\s*DZ[^)]*|Hôpital\s*/\s*Laboratoire|Immeuble\s*/\s*Site[^)]*|"
    r"Port\s*/\s*Embarcadère|Chantier\s*/\s*Ouvrage|Poste\s*Source[^)]*|"
    r"Centre\s*Fort[^)]*|Micro-Hub[^)]*|Base\s*BAU[^)]*|Station\s*/\s*Terminus|"
    r"Site\s*/\s*Quai)\)\s*$",
    re.IGNORECASE,
)


def _resolve_spec_for_domain(
    domain_key: str, profile: dict[str, Any] | None = None
) -> dict[str, Any]:
    """
    Construit le référentiel de génération de flotte en préservant les corridors
    nationaux calibrés des 13 métiers intégrés tout en ajoutant les éventuels
    dépôts créés sur mesure par un administrateur.
    """
    prof = (
        profile
        if isinstance(profile, dict) and profile
        else _read_cosmos_domain_profile_direct()
    )
    dom_up = str(domain_key or prof.get("domain_key") or "FRET").upper().strip()
    base_spec = DOMAIN_FLEET_SPECS.get(dom_up)

    raw_prefix = str(prof.get("vehicle_prefix") or "").upper().strip()
    clean_prefix = re.sub(r"[^A-Z0-9]", "", raw_prefix)

    custom_routes: list[dict[str, Any]] = []
    raw_depots = prof.get("depots") if isinstance(prof.get("depots"), list) else []
    raw_cargos = [
        str(c).strip() for c in (prof.get("cargo_types") or []) if str(c).strip()
    ]
    cargo_label = str(prof.get("cargo_label") or "Mission").strip()
    hub_label = str(prof.get("hub_label") or "Destination").strip()
    veh_singular = str(prof.get("vehicle_singular") or "Véhicule").strip()

    for idx, dep in enumerate(raw_depots, 1):
        if not isinstance(dep, dict):
            continue
        try:
            d_lat = float(dep.get("lat"))
            d_lng = float(dep.get("lng"))
        except (TypeError, ValueError):
            continue
        if not (-90.0 <= d_lat <= 90.0 and -180.0 <= d_lng <= 180.0):
            continue
        dep_id = str(dep.get("id") or f"SITE-{idx:02d}").upper().strip()
        if (
            dep_id == "STANDARD_WH"
            and abs(d_lat - 50.6292) < 0.02
            and abs(d_lng - 3.0573) < 0.02
        ):
            d_lat, d_lng = 44.8378, -0.5792

        dep_name = str(dep.get("name") or dep_id).strip()
        dep_prio = max(1, min(3, int(dep.get("priority") or 2)))

        if raw_cargos:
            cargos_list = [
                (c_name, max(1, min(3, 3 - (c_i % 3))))
                for c_i, c_name in enumerate(raw_cargos)
            ]
        else:
            cargos_list = [
                (f"{cargo_label} Urgent — {dep_name}", 3),
                (f"{cargo_label} Prioritaire — {dep_name}", dep_prio),
                (f"{cargo_label} Standard — {dep_name}", 1),
            ]

        # Approche régionale intérieure (~65 km vers le centre de la France pour éviter la mer)
        inland_lat = d_lat + (0.45 if d_lat < 46.5 else -0.45)
        inland_lng = d_lng + (0.55 if d_lng < 2.4 else -0.55)
        mid_lat = (inland_lat + d_lat) / 2.0
        mid_lng = (inland_lng + d_lng) / 2.0

        custom_routes.append(
            {
                "axis": f"Axe Régional -> {dep_name}",
                "warehouse_id": dep_id,
                "waypoints": [
                    (round(inland_lat, 5), round(inland_lng, 5)),
                    (round(mid_lat, 5), round(mid_lng, 5)),
                    (d_lat, d_lng),
                ],
                "end": (d_lat, d_lng),
                "cargos": cargos_list,
            }
        )

    if base_spec is not None:
        base_routes = list(base_spec.get("routes") or [])
        base_wh_ids = {
            str(r.get("warehouse_id") or "").upper() for r in base_routes
        }
        extra_user_routes = [
            r
            for r in custom_routes
            if str(r.get("warehouse_id") or "").upper() not in base_wh_ids
            and str(r.get("warehouse_id") or "").upper()
            not in _BUILTIN_UI_DEFAULT_DEPOT_IDS
            and str(r.get("warehouse_id") or "").upper()
            not in ALL_BUILTIN_WAREHOUSE_COORDS
        ]
        return {
            **base_spec,
            "urban_scatter": False,
            "prefix": clean_prefix or base_spec["prefix"],
            "routes": base_routes + extra_user_routes,
        }

    fallback_prefix = clean_prefix or re.sub(r"[^A-Z0-9]", "", dom_up)[:6] or "VEH"
    plate_pref = (fallback_prefix[:2] if len(fallback_prefix) >= 2 else "PR").ljust(
        2, "X"
    )
    driver_pref = (fallback_prefix[:3] if len(fallback_prefix) >= 3 else "OPR").ljust(
        3, "X"
    )

    if not custom_routes:
        metro_corridors = [
            ("Axe Nord -> Hub Paris", "SITE-PAR", [(49.2500, 2.5200), (49.0500, 2.4300), (48.8566, 2.3522)]),
            ("Axe Rhône -> Hub Lyon", "SITE-LYO", [(46.1200, 4.8100), (45.9400, 4.8250), (45.7640, 4.8357)]),
            ("Axe Provence -> Hub Marseille", "SITE-MRS", [(43.6200, 5.4200), (43.4700, 5.4000), (43.3350, 5.3920)]),
            ("Axe Gironde -> Hub Bordeaux", "SITE-BDX", [(45.1500, -0.4200), (44.9900, -0.5000), (44.8378, -0.5792)]),
            ("Axe Flandres -> Hub Lille", "SITE-LIL", [(50.2900, 2.7800), (50.4600, 2.9200), (50.6292, 3.0573)]),
            ("Axe Occitanie -> Hub Toulouse", "SITE-TLS", [(44.0100, 1.3550), (43.8100, 1.4000), (43.6047, 1.4442)]),
            ("Axe Atlantique -> Hub Nantes", "SITE-NTE", [(47.4700, -0.9500), (47.3400, -1.2500), (47.2184, -1.5536)]),
            ("Axe Alsace -> Hub Strasbourg", "SITE-STR", [(48.8200, 7.6200), (48.7000, 7.6900), (48.5734, 7.7521)]),
        ]
        for hub_axis, hub_id, wps in metro_corridors:
            cargos_list = (
                [
                    (c_name, max(1, min(3, 3 - (c_i % 3))))
                    for c_i, c_name in enumerate(raw_cargos)
                ]
                if raw_cargos
                else [
                    (f"{cargo_label} Urgent ({veh_singular})", 3),
                    (f"{cargo_label} Prioritaire ({veh_singular})", 2),
                    (f"{cargo_label} Standard ({veh_singular})", 1),
                ]
            )
            custom_routes.append(
                {
                    "axis": hub_axis,
                    "warehouse_id": hub_id,
                    "waypoints": wps,
                    "end": wps[-1],
                    "cargos": cargos_list,
                }
            )

    return {
        "prefix": fallback_prefix,
        "plate_prefix": plate_pref,
        "driver_prefix": driver_pref,
        "urban_scatter": False,
        "lat_jitter": 0.006,
        "lng_jitter": 0.008,
        "routes": custom_routes,
        "minor_incidents": [
            (
                36,
                f"Déviation routière & attente créneau ({veh_singular})",
                f"Régie {dom_up}, déviation sur l'itinéraire principal (+36 min), recalcul GPS demandé.",
                f"Créneau {hub_label} réajustable automatiquement sous la limite d’alerte.",
            ),
            (
                42,
                f"Saturation accès {hub_label} & régulation créneau",
                f"File d'attente modérée à l'approche de {hub_label}, décalage horaire en cours.",
                f"Accueil secondaire disponible sur {hub_label} sans surcoût critique.",
            ),
        ],
        "severe_incidents": [
            (
                70,
                f"Incident critique {veh_singular} — {cargo_label} prioritaire menacé",
                f"Central {dom_up}, immobilisation imprévue sur l'axe principal (+70 min), assistance urgente requise.",
                f"Enjeu contractuel {hub_label} supérieur au seuil — Arbitrage humain requis.",
            ),
        ],
    }


def _interpolate_waypoints(
    waypoints: list[tuple[float, float]], progress: float
) -> tuple[float, float]:
    """Interpole la position GPS le long d'une chaîne de waypoints réels."""
    if not waypoints:
        return 46.60335, 1.88833
    if len(waypoints) == 1:
        return waypoints[0]

    clamped = max(0.0, min(1.0, progress))
    seg_count = len(waypoints) - 1
    scaled = clamped * seg_count
    seg_idx = min(seg_count - 1, int(scaled))
    local_t = scaled - seg_idx

    p1 = waypoints[seg_idx]
    p2 = waypoints[seg_idx + 1]
    lat = p1[0] + (p2[0] - p1[0]) * local_t
    lng = p1[1] + (p2[1] - p1[1]) * local_t
    return lat, lng


def build_domain_fleet(
    domain_key: str,
    count: int = 30,
    profile: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Construit une flotte de 30 véhicules étagée sur tous les corridors nationaux du métier."""
    spec = _resolve_spec_for_domain(domain_key, profile)
    routes = spec["routes"]
    n_routes = max(1, len(routes))
    j_lat = float(spec.get("lat_jitter", 0.005))
    j_lng = float(spec.get("lng_jitter", 0.006))
    vehicles: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        r_idx = (idx - 1) % n_routes
        route = routes[r_idx]
        cargo_name, prio = route["cargos"][(idx - 1) % len(route["cargos"])]
        waypoints = list(
            route.get("waypoints")
            or [route.get("center", (48.85, 2.35)), route["end"]]
        )
        end_pt = tuple(route.get("end") or waypoints[-1])

        slot = (idx - 1) // n_routes
        slots_on_route = ((count - 1 - r_idx) // n_routes) + 1
        base_p = 0.14 + 0.68 * ((slot + 0.5) / max(1, slots_on_route))
        progress = max(
            0.08, min(0.84, round(base_p + random.uniform(-0.05, 0.05), 4))
        )

        speed_factor = round(random.uniform(0.70, 1.35), 3)
        lat_offset = round(random.uniform(-j_lat, j_lat), 5)
        lng_offset = round(random.uniform(-j_lng, j_lng), 5)
        base_lat, base_lng = _interpolate_waypoints(waypoints, progress)
        lat = round(base_lat + lat_offset, 5)
        lng = round(base_lng + lng_offset, 5)

        vehicles.append(
            {
                "domain_key": domain_key,
                "truck_id": f"{spec['prefix']}-{idx:02d}",
                "license_plate": f"{spec['plate_prefix']}-{100 + idx:03d}-{(idx % 89) + 10:02d}",
                "driver_token": f"{spec['driver_prefix']}-{900 + idx:03d}",
                "axis": route["axis"],
                "warehouse_id": route["warehouse_id"],
                "cargo_type": cargo_name,
                "priority": prio,
                "urban_scatter": False,
                "lat_jitter": j_lat,
                "lng_jitter": j_lng,
                "waypoints": waypoints,
                "start": waypoints[0],
                "end": end_pt,
                "progress": progress,
                "speed_factor": speed_factor,
                "lat_offset": lat_offset,
                "lng_offset": lng_offset,
                "lat": lat,
                "lng": lng,
            }
        )
    return vehicles


def repair_clumped_demo_fleet_sync(
    target_container: Any = None,
    domain_key: str | None = None,
    profile: dict[str, Any] | None = None,
) -> int:
    """Relocalise sur leurs vrais corridors nationaux les véhicules démo figés sur d'anciens amas de dépôts."""
    c_cli = target_container if target_container is not None else container_client
    if c_cli is None:
        return 0
    try:
        hb = c_cli.read_item(
            item="SYSTEM_HEARTBEAT", partition_key="SYSTEM_HEARTBEAT"
        )
        if (
            isinstance(hb, dict)
            and str(hb.get("operation_mode") or "DEMO").upper() == "PRODUCTION"
        ):
            return 0
    except CosmosResourceNotFoundError:
        pass
    except Exception as hb_exc:  # noqa: BLE001
        print(f"ℹ️ [AUTO-REPAIR GÉO] Lecture SYSTEM_HEARTBEAT ignorée : {hb_exc}")

    prof = (
        profile
        if isinstance(profile, dict) and profile
        else _read_cosmos_domain_profile_direct()
    )
    dom_up = str(domain_key or prof.get("domain_key") or "FRET").upper().strip()
    rng_state = random.getstate()
    try:
        random.seed(4242)
        canonical_fleet = build_domain_fleet(dom_up, count=30, profile=prof)
    finally:
        random.setstate(rng_state)

    by_id = {str(v["truck_id"]).upper(): v for v in canonical_fleet}
    repaired = 0

    for tid_up, target_v in by_id.items():
        try:
            doc = c_cli.read_item(item=tid_up, partition_key=tid_up)
        except CosmosResourceNotFoundError:
            continue
        except Exception as read_exc:  # noqa: BLE001
            print(f"ℹ️ [AUTO-REPAIR GÉO] Lecture {tid_up} ignorée : {read_exc}")
            continue
        if not isinstance(doc, dict) or str(doc.get("origin") or "").upper() == "STATIC":
            continue

        cur_axis = str(doc.get("axis") or "").strip()
        cur_wh = str(doc.get("warehouse_id") or "").upper().strip()
        try:
            cur_lat = float(doc.get("latitude") or doc.get("lat") or 0.0)
            cur_lng = float(doc.get("longitude") or doc.get("lon") or doc.get("lng") or 0.0)
        except (TypeError, ValueError):
            cur_lat, cur_lng = 0.0, 0.0

        is_clumped_stub = bool(
            _CLUMPED_AXIS_SUFFIX_RE.search(cur_axis)
            or (cur_wh == "STANDARD_WH" and cur_lat > 49.0)
            or (dom_up == "MARITIME" and cur_lng > -4.80 and 48.30 <= cur_lat <= 48.55)
            or (dom_up != "MARITIME" and dom_up != "HELICO" and 43.15 <= cur_lat <= 43.345 and 5.05 <= cur_lng < 5.360)
        )
        if not is_clumped_stub:
            continue

        doc["latitude"] = target_v["lat"]
        doc["longitude"] = target_v["lng"]
        doc["lat"] = target_v["lat"]
        doc["lon"] = target_v["lng"]
        doc["axis"] = target_v["axis"]
        doc["warehouse_id"] = target_v["warehouse_id"]
        doc["route_points"] = [
            [float(target_v["lat"]), float(target_v["lng"])],
            [float(target_v["end"][0]), float(target_v["end"][1])],
        ]
        try:
            c_cli.upsert_item(doc)
            repaired += 1
        except Exception as ups_exc:  # noqa: BLE001
            print(f"⚠️ [AUTO-REPAIR GÉO] Mise à jour {tid_up} ignorée : {ups_exc}")

    if repaired > 0:
        print(
            f"🛠️ [AUTO-REPAIR GÉO] {repaired} véhicule(s) démo {dom_up} relocalisés sur les corridors nationaux."
        )
    return repaired


def _calibrate_delay_and_priority(
    vehicle: dict[str, Any],
    domain_key: str,
    profile: dict[str, Any] | None,
    base_delay: int,
    target_outcome: str,
) -> tuple[int, int]:
    """Calibre priorité et retard pour distinguer nettement AUTO_RESOLVED vs PENDING_HITL."""
    prof = profile or {}
    fin_rules = (
        prof.get("finops_rules") if isinstance(prof.get("finops_rules"), dict) else {}
    )
    raw_th = fin_rules.get("hitl_threshold_eur", prof.get("hitl_threshold_eur"))
    default_th = (
        450.0
        if domain_key == "HELICO"
        else (
            350.0
            if domain_key in {"MARITIME", "BTP", "ENERGIE", "SECURITE"}
            else 300.0
        )
    )
    try:
        hitl_th = float(raw_th) if raw_th is not None else default_th
    except (TypeError, ValueError):
        hitl_th = default_th

    raw_matrix = (
        prof.get("sla_matrix") if isinstance(prof.get("sla_matrix"), dict) else {}
    )
    p3_cfg = (
        raw_matrix.get("3")
        if isinstance(raw_matrix.get("3"), dict)
        else {"tolerance": 0.0, "per_min": 15.0, "fixed": 500.0}
    )
    p2_cfg = (
        raw_matrix.get("2")
        if isinstance(raw_matrix.get("2"), dict)
        else {"tolerance": 30.0, "per_min": 5.0, "fixed": 150.0}
    )
    p1_cfg = (
        raw_matrix.get("1")
        if isinstance(raw_matrix.get("1"), dict)
        else {"tolerance": 120.0, "per_min": 1.5, "fixed": 50.0}
    )

    if target_outcome == "hitl":
        tol3 = float(p3_cfg.get("tolerance", 0.0))
        rate3 = max(1.0, float(p3_cfg.get("per_min", 15.0)))
        fix3 = float(p3_cfg.get("fixed", 450.0))
        needed_min = max(1, math.ceil(max(0.0, (hitl_th + 90.0) - fix3) / rate3))
        delay_hitl = max(48, int(base_delay), int(tol3) + needed_min) + random.randint(
            0, 8
        )
        return 3, delay_hitl

    # Cas "auto" : dépasse la franchise SLA (déclenche LangGraph + Azure Maps) tout en restant <= seuil HITL
    chosen_prio = 2
    chosen_cfg = p2_cfg
    if float(p2_cfg.get("fixed", 140.0)) >= (hitl_th - 15.0):
        chosen_prio = 1
        chosen_cfg = p1_cfg

    tol = float(chosen_cfg.get("tolerance", 20.0))
    rate = max(0.5, float(chosen_cfg.get("per_min", 5.0)))
    fix = float(chosen_cfg.get("fixed", 150.0))

    min_trigger_delay = max(22, int(tol) + 5)
    if fix < hitl_th:
        max_auto_billable = max(4, int((hitl_th * 0.86 - fix) / rate))
        max_auto_delay = max(min_trigger_delay + 2, int(tol) + max_auto_billable)
    else:
        max_auto_delay = min_trigger_delay + 8

    low_bound = (
        max(min_trigger_delay, 32) if max_auto_delay >= 34 else min_trigger_delay
    )
    delay_auto = random.randint(low_bound, max(low_bound, max_auto_delay))
    return chosen_prio, delay_auto


def _pick_vehicle_for_action(
    fleet: list[dict[str, Any]],
    start_cursor: int,
    open_hitl_ids: set[str],
    *,
    prefer_p3: bool,
) -> tuple[dict[str, Any] | None, int]:
    """Sélectionne en round-robin un véhicule libre n'ayant pas déjà un arbitrage HITL ouvert."""
    now_mono = time.monotonic()
    deleted_ids = set(_RUNTIME_CACHE.get("deleted_vehicle_ids") or set())
    recently_resolved_ids = set(
        _RUNTIME_CACHE.get("recently_resolved_hitl_ids") or set()
    )
    active_fleet = [
        v
        for v in fleet
        if str(v["truck_id"]).upper() not in deleted_ids
        and str(v["truck_id"]).upper() not in open_hitl_ids
        and str(v["truck_id"]).upper() not in recently_resolved_ids
    ]
    if not active_fleet:
        return None, start_cursor
    n = len(active_fleet)

    for pass_idx in range(2):
        for offset in range(n):
            idx = (start_cursor + offset) % n
            cand = active_fleet[idx]
            tid = str(cand["truck_id"]).upper()
            if (
                now_mono - _RECENT_AI_VEHICLE_TS.get(tid, 0.0)
            ) < 190.0 and pass_idx == 0:
                continue
            prio = int(cand.get("priority") or 1)
            if pass_idx == 0:
                if prefer_p3 and prio < 3:
                    continue
                if not prefer_p3 and prio >= 3:
                    continue
            _RECENT_AI_VEHICLE_TS[tid] = now_mono
            return cand, (idx + 1) % n

    fallback = active_fleet[start_cursor % n]
    _RECENT_AI_VEHICLE_TS[str(fallback["truck_id"]).upper()] = now_mono
    return fallback, (start_cursor + 1) % n


def step_vehicle_telemetry(
    vehicle: dict[str, Any],
    domain_key: str,
    incident_rate: float = INCIDENT_RATE,
    profile: dict[str, Any] | None = None,
    force_severity: str | None = None,
) -> dict[str, Any]:
    """Fait progresser le véhicule et génère une trame nominale (0-token), AUTO ou HITL."""
    spec = _resolve_spec_for_domain(domain_key, profile)

    j_lat = float(vehicle.get("lat_jitter", spec.get("lat_jitter", 0.005)))
    j_lng = float(vehicle.get("lng_jitter", spec.get("lng_jitter", 0.006)))
    speed_factor = float(vehicle.get("speed_factor", 1.0))
    step_delta = random.uniform(0.012, 0.032) * speed_factor
    new_progress = float(vehicle.get("progress", 0.2)) + step_delta
    if new_progress > 0.88:
        new_progress = random.uniform(0.06, 0.24)
        vehicle["lat_offset"] = round(random.uniform(-j_lat, j_lat), 5)
        vehicle["lng_offset"] = round(random.uniform(-j_lng, j_lng), 5)
    vehicle["progress"] = new_progress

    waypoints = vehicle.get("waypoints") or [vehicle["start"], vehicle["end"]]
    base_lat, base_lng = _interpolate_waypoints(waypoints, new_progress)
    lat_offset = max(
        -j_lat * 1.15,
        min(
            j_lat * 1.15,
            float(vehicle.get("lat_offset", 0.0))
            + random.uniform(-j_lat * 0.2, j_lat * 0.2),
        ),
    )
    lng_offset = max(
        -j_lng * 1.15,
        min(
            j_lng * 1.15,
            float(vehicle.get("lng_offset", 0.0))
            + random.uniform(-j_lng * 0.2, j_lng * 0.2),
        ),
    )
    vehicle["lat_offset"] = round(lat_offset, 5)
    vehicle["lng_offset"] = round(lng_offset, 5)
    lat = round(base_lat + lat_offset, 5)
    lng = round(base_lng + lng_offset, 5)

    vehicle["lat"] = lat
    vehicle["lng"] = lng

    eff_priority = int(vehicle.get("priority") or 1)
    sim_target_outcome = ""

    normalized_mode = (force_severity or "").lower().strip()
    if not normalized_mode and incident_rate > 0 and random.random() < incident_rate:
        normalized_mode = "auto" if random.random() < 0.80 else "hitl"

    if normalized_mode in {"auto", "minor"}:
        sim_target_outcome = "auto"
        base_delay, incident_reason, voice_txt, wh_note = random.choice(
            spec["minor_incidents"]
        )
        eff_priority, delay_min = _calibrate_delay_and_priority(
            vehicle, domain_key, profile, int(base_delay), "auto"
        )
    elif normalized_mode in {"hitl", "severe"}:
        sim_target_outcome = "hitl"
        base_delay, incident_reason, voice_txt, wh_note = random.choice(
            spec["severe_incidents"]
        )
        eff_priority, delay_min = _calibrate_delay_and_priority(
            vehicle, domain_key, profile, int(base_delay), "hitl"
        )
    else:
        delay_min = 0
        incident_reason = "RAS"
        voice_txt = ""
        wh_note = ""

    now_iso = datetime.now(UTC).isoformat()
    return {
        "DomainKey": domain_key,
        "TruckId": vehicle["truck_id"],
        "LicensePlate": vehicle["license_plate"],
        "DriverToken": vehicle["driver_token"],
        "CurrentAxis": vehicle["axis"],
        "WarehouseId": vehicle["warehouse_id"],
        "CargoType": vehicle["cargo_type"],
        "Priority": eff_priority,
        "DelayMinutes": delay_min,
        "IncidentReason": incident_reason,
        "DriverVoiceTranscript": voice_txt,
        "WarehouseTextNote": wh_note,
        "SimTargetOutcome": sim_target_outcome,
        "Latitude": lat,
        "Longitude": lng,
        "Timestamp": now_iso,
    }


def _has_direct_eventhub_fallback() -> bool:
    return bool(DIRECT_EVENTHUB_CONN_STR or EVENTHUB_NAMESPACE_FQDN)


def _create_eventhub_producer(
    *, prefer_direct_eh: bool = False
) -> EventHubProducerClient:
    """Instancie le producteur Event Hubs (bascule directe Event Hubs si Fabric F2 est en pause)."""
    if prefer_direct_eh:
        if DIRECT_EVENTHUB_CONN_STR:
            kwargs_direct: dict[str, Any] = {"conn_str": DIRECT_EVENTHUB_CONN_STR}
            if "EntityPath=" not in DIRECT_EVENTHUB_CONN_STR and DIRECT_EVENTHUB_NAME:
                kwargs_direct["eventhub_name"] = DIRECT_EVENTHUB_NAME
            return EventHubProducerClient.from_connection_string(**kwargs_direct)
        if EVENTHUB_NAMESPACE_FQDN:
            from azure.identity.aio import DefaultAzureCredential as AsyncDefaultCred

            return EventHubProducerClient(
                fully_qualified_namespace=EVENTHUB_NAMESPACE_FQDN,
                eventhub_name=DIRECT_EVENTHUB_NAME,
                credential=AsyncDefaultCred(),
            )

    if EVENTSTREAM_CONN_STR:
        kwargs: dict[str, Any] = {"conn_str": EVENTSTREAM_CONN_STR}
        if "EntityPath=" not in EVENTSTREAM_CONN_STR and EVENTHUB_NAME:
            kwargs["eventhub_name"] = EVENTHUB_NAME
        return EventHubProducerClient.from_connection_string(**kwargs)

    if EVENTHUB_NAMESPACE_FQDN:
        from azure.identity.aio import DefaultAzureCredential as AsyncDefaultCred

        return EventHubProducerClient(
            fully_qualified_namespace=EVENTHUB_NAMESPACE_FQDN,
            eventhub_name=DIRECT_EVENTHUB_NAME,
            credential=AsyncDefaultCred(),
        )

    raise RuntimeError("Aucune configuration Event Hubs / Eventstream disponible.")


async def run_simulator() -> None:
    if not EVENTSTREAM_CONN_STR and not EVENTHUB_NAMESPACE_FQDN:
        print(
            "❌ [SIMULATEUR] Chaîne Eventstream/EventHub et EVENTHUB_NAMESPACE manquants."
        )
        return

    (
        current_domain,
        init_ai_enabled,
        current_profile,
        init_op_mode,
        init_fabric_stopped,
        init_fabric_only_paused,
        open_hitl_ids,
    ) = await asyncio.to_thread(get_active_domain_and_state, 0.0)
    if init_op_mode != "PRODUCTION":
        await asyncio.to_thread(
            repair_clumped_demo_fleet_sync, None, current_domain, current_profile
        )
    current_fingerprint = _compute_profile_fingerprint(current_domain, current_profile)
    fleet = build_domain_fleet(current_domain, count=30, profile=current_profile)

    nominal_cursor = 0
    auto_cursor = 0
    hitl_cursor = 0

    using_direct_eh = bool(init_fabric_only_paused and _has_direct_eventhub_fallback())
    producer = _create_eventhub_producer(prefer_direct_eh=using_direct_eh)

    active_hitl_interval, active_auto_interval = _resolve_dynamic_cadence_seconds(
        current_profile
    )
    active_max_open_hitl = _resolve_max_open_hitl(current_profile)
    active_total_paused = _is_sim_total_events_paused(current_profile)
    print(
        f"🚀 [SIMULATEUR] Démarré ({'Event Hubs direct' if using_direct_eh else (EVENTHUB_NAME or 'Eventstream')}) "
        f"| Métier : {current_domain} | GPS nominal : {SIM_INTERVAL_SECONDS:.0f}s "
        f"| Action AUTO : {f'1 / {active_auto_interval:.0f}s' if active_auto_interval > 0 else 'Off (Manuel)'} "
        f"| Arbitrage HITL : {f'1 / {active_hitl_interval:.0f}s' if active_hitl_interval > 0 else 'Off (Manuel)'} "
        f"(File HITL : {'sans limite' if active_max_open_hitl <= 0 else f'{active_max_open_hitl} max'})"
    )

    now_boot = time.monotonic()
    deleted_boot = set(_RUNTIME_CACHE.get("deleted_vehicle_ids") or set())
    existing_open_boot = open_hitl_ids - deleted_boot
    latest_hitl_ep_boot = float(_RUNTIME_CACHE.get("latest_open_hitl_epoch") or 0.0)

    if existing_open_boot and latest_hitl_ep_boot > 0.0 and active_hitl_interval > 0.0:
        age_sec = max(0.0, time.time() - latest_hitl_ep_boot)
        if age_sec < active_hitl_interval:
            last_hitl_ts = now_boot - age_sec
        else:
            last_hitl_ts = now_boot - max(0.0, active_hitl_interval - 25.0)
    else:
        last_hitl_ts = now_boot

    latest_auto_ep_boot = float(_RUNTIME_CACHE.get("latest_auto_epoch") or 0.0)
    for rec_auto_tid in set(_RUNTIME_CACHE.get("recent_auto_ids") or set()):
        _RECENT_AI_VEHICLE_TS[str(rec_auto_tid).upper()] = now_boot
    if latest_auto_ep_boot > 0.0 and active_auto_interval > 0.0:
        auto_age_sec = max(0.0, time.time() - latest_auto_ep_boot)
        if auto_age_sec < active_auto_interval:
            last_auto_ts = now_boot - auto_age_sec
        else:
            last_auto_ts = now_boot - max(0.0, active_auto_interval - 25.0)
    else:
        last_auto_ts = now_boot

    try:
        if (
            STARTUP_SHOWCASE_COUNT > 0
            and not existing_open_boot
            and active_hitl_interval > 0
            and not active_total_paused
            and init_op_mode != "PRODUCTION"
            and not init_fabric_stopped
            and (init_ai_enabled or CLOUD_HEADLESS_MODE)
        ):
            try:
                if SIM_BOOT_CONSUMER_GRACE_SECONDS > 0:
                    await asyncio.sleep(SIM_BOOT_CONSUMER_GRACE_SECONDS)
                showcase_batch = await producer.create_batch()
                v_hitl, hitl_cursor = _pick_vehicle_for_action(
                    fleet, hitl_cursor, open_hitl_ids, prefer_p3=True
                )
                if v_hitl is not None:
                    p_hitl = step_vehicle_telemetry(
                        v_hitl,
                        current_domain,
                        profile=current_profile,
                        force_severity="hitl",
                    )
                    showcase_batch.add(EventData(json.dumps(p_hitl, ensure_ascii=False)))
                    open_hitl_ids.add(str(v_hitl["truck_id"]).upper())
                    last_hitl_ts = time.monotonic()

                    await producer.send_batch(showcase_batch)
                    print(
                        f"⚡ [SIMULATEUR] Amorçage initial sur file vide : 1 Arbitrage HITL envoyé ({v_hitl['truck_id']})."
                    )
            except Exception as boot_exc:  # noqa: BLE001
                print(f"⚠️ [SIMULATEUR] Amorçage initial ignoré : {boot_exc}")
        elif existing_open_boot:
            print(
                f"🛡️ [SIMULATEUR ANTI-RAFALE] {len(existing_open_boot)} dossier(s) HITL déjà ouvert(s) en base au réveil — reprise cadencée sans rafale initiale."
            )

        while True:
            await asyncio.sleep(SIM_INTERVAL_SECONDS)
            try:
                (
                    latest_domain,
                    ai_enabled,
                    latest_profile,
                    operation_mode,
                    fabric_stopped,
                    fabric_only_paused,
                    open_hitl_ids,
                ) = await asyncio.to_thread(get_active_domain_and_state)

                want_direct_eh = bool(
                    fabric_only_paused and _has_direct_eventhub_fallback()
                )
                if want_direct_eh != using_direct_eh:
                    try:
                        await producer.close()
                    except Exception as close_exc:  # noqa: BLE001
                        print(f"ℹ️ [SIMULATEUR] Fermeture producteur ignorée : {close_exc}")
                    using_direct_eh = want_direct_eh
                    producer = _create_eventhub_producer(
                        prefer_direct_eh=using_direct_eh
                    )
                    print(
                        f"🔀 [SIMULATEUR] Bascule transport -> "
                        f"{'Event Hubs direct (Fabric 0 €/h)' if using_direct_eh else 'Flux Fabric Eventstream'}"
                    )

                latest_fingerprint = _compute_profile_fingerprint(
                    latest_domain, latest_profile
                )
                current_profile = latest_profile
                new_hitl_interval, new_auto_interval = _resolve_dynamic_cadence_seconds(
                    current_profile
                )
                active_max_open_hitl = _resolve_max_open_hitl(current_profile)
                new_total_paused = _is_sim_total_events_paused(current_profile)
                if new_total_paused != active_total_paused:
                    active_total_paused = new_total_paused
                    now_pause_sync = time.monotonic()
                    last_hitl_ts = now_pause_sync
                    last_auto_ts = now_pause_sync
                    print(
                        "⏸️ [SIMULATEUR] ARRÊT TOTAL activé (HITL, AUTO et trames GPS 0-token figés)."
                        if active_total_paused
                        else "▶️ [SIMULATEUR] Reprise totale des événements temps réel."
                    )
                if (
                    new_hitl_interval != active_hitl_interval
                    or new_auto_interval != active_auto_interval
                ):
                    now_reset = time.monotonic()
                    if new_hitl_interval != active_hitl_interval:
                        last_hitl_ts = now_reset
                    if new_auto_interval != active_auto_interval:
                        last_auto_ts = now_reset
                    active_hitl_interval = new_hitl_interval
                    active_auto_interval = new_auto_interval
                    print(
                        f"⏱️ [SIMULATEUR] Cadence mise à jour à chaud depuis Cosmos DB : "
                        f"HITL = {f'1 / {active_hitl_interval:.0f}s' if active_hitl_interval > 0 else 'Off (Manuel)'} | "
                        f"AUTO = {f'1 / {active_auto_interval:.0f}s' if active_auto_interval > 0 else 'Off (Manuel)'}"
                    )

                if latest_fingerprint != current_fingerprint:
                    print(
                        f"🔄 [SIMULATEUR] Changement de profil métier : "
                        f"{current_domain} -> {latest_domain} (30 véhicules régénérés)."
                    )
                    current_domain = latest_domain
                    current_profile = latest_profile
                    current_fingerprint = latest_fingerprint
                    fleet = build_domain_fleet(
                        current_domain, count=30, profile=current_profile
                    )
                    nominal_cursor = 0
                    auto_cursor = 0
                    hitl_cursor = 0
                    _RECENT_AI_VEHICLE_TS.clear()

                if operation_mode == "PRODUCTION" or fabric_stopped or active_total_paused:
                    continue

                if not ai_enabled and not CLOUD_HEADLESS_MODE:
                    continue

                now_mono = time.monotonic()
                due_hitl = active_hitl_interval > 0 and (now_mono - last_hitl_ts) >= (
                    active_hitl_interval - 1.0
                )
                due_auto = active_auto_interval > 0 and (now_mono - last_auto_ts) >= (
                    active_auto_interval - 1.0
                )

                payloads_to_send: list[dict[str, Any]] = []
                deleted_ids_now = set(_RUNTIME_CACHE.get("deleted_vehicle_ids") or set())
                active_open_now = open_hitl_ids - deleted_ids_now

                hitl_cap_reached = (
                    active_max_open_hitl > 0
                    and len(active_open_now) >= active_max_open_hitl
                )
                if due_hitl and hitl_cap_reached:
                    last_hitl_ts = now_mono
                    print(
                        f"🛡️ [SIMULATEUR HITL] Plafond actif atteint ({len(active_open_now)}/{active_max_open_hitl}) "
                        "— maintien des véhicules libres pour les flux AUTO et GPS 0-token."
                    )
                if due_hitl and not hitl_cap_reached:
                    last_hitl_ts = now_mono
                    v_hitl, hitl_cursor = _pick_vehicle_for_action(
                        fleet, hitl_cursor, active_open_now, prefer_p3=True
                    )
                    if v_hitl is not None:
                        payloads_to_send.append(
                            step_vehicle_telemetry(
                                v_hitl,
                                current_domain,
                                profile=current_profile,
                                force_severity="hitl",
                            )
                        )
                        new_hitl_id = str(v_hitl["truck_id"]).upper()
                        open_hitl_ids.add(new_hitl_id)
                        print(
                            f"🚨 [SIMULATEUR HITL] Nouvel arbitrage émis sur {new_hitl_id} "
                            f"({len(open_hitl_ids - deleted_ids_now)} dossier(s) actif(s) en file d'arbitrage)."
                        )
                    else:
                        print(
                            "ℹ️ [SIMULATEUR HITL] Tous les véhicules actifs du parc sont déjà en attente d'arbitrage humain."
                        )
                elif due_auto:
                    v_auto, auto_cursor = _pick_vehicle_for_action(
                        fleet, auto_cursor, active_open_now, prefer_p3=False
                    )
                    if v_auto is not None:
                        payloads_to_send.append(
                            step_vehicle_telemetry(
                                v_auto,
                                current_domain,
                                profile=current_profile,
                                force_severity="auto",
                            )
                        )
                    last_auto_ts = now_mono

                if not payloads_to_send:
                    # Trame GPS nominale (0-token) hors HITL ouvert, hors clôture récente et hors incident AUTO récent
                    auto_hold_sec = max(
                        AUTO_INCIDENT_HOLD_SECONDS, active_auto_interval * 1.5
                    )
                    recent_hitl_res = set(
                        _RUNTIME_CACHE.get("recently_resolved_hitl_ids") or set()
                    )
                    recent_auto_db = set(
                        _RUNTIME_CACHE.get("recent_auto_ids") or set()
                    )
                    for _ in range(len(fleet)):
                        v_nom = fleet[nominal_cursor % len(fleet)]
                        nominal_cursor = (nominal_cursor + 1) % len(fleet)
                        vid_up = str(v_nom["truck_id"]).upper()
                        in_recent_ai_hold = (
                            now_mono - _RECENT_AI_VEHICLE_TS.get(vid_up, -99999.0)
                        ) < auto_hold_sec
                        if (
                            vid_up not in open_hitl_ids
                            and vid_up not in deleted_ids_now
                            and vid_up not in recent_hitl_res
                            and vid_up not in recent_auto_db
                            and not in_recent_ai_hold
                        ):
                            payloads_to_send.append(
                                step_vehicle_telemetry(
                                    v_nom,
                                    current_domain,
                                    incident_rate=0.0,
                                    profile=current_profile,
                                    force_severity=None,
                                )
                            )
                            break

                if not payloads_to_send:
                    continue

                batch = await producer.create_batch()
                for pl in payloads_to_send:
                    batch.add(EventData(json.dumps(pl, ensure_ascii=False)))

                try:
                    await producer.send_batch(batch)
                except Exception as send_exc:
                    if not using_direct_eh and _has_direct_eventhub_fallback():
                        print(
                            f"⚠️ [SIMULATEUR] Repli automatique vers Event Hubs direct ({send_exc})"
                        )
                        try:
                            await producer.close()
                        except Exception as close_exc:  # noqa: BLE001
                            print(
                                f"ℹ️ [SIMULATEUR] Fermeture producteur repli ignorée : {close_exc}"
                            )
                        using_direct_eh = True
                        producer = _create_eventhub_producer(prefer_direct_eh=True)
                        retry_batch = await producer.create_batch()
                        for pl in payloads_to_send:
                            retry_batch.add(
                                EventData(json.dumps(pl, ensure_ascii=False))
                            )
                        await producer.send_batch(retry_batch)
                    else:
                        raise

                for pl in payloads_to_send:
                    outcome = pl.get("SimTargetOutcome") or "nominal"
                    hitl_lbl = (
                        f"{int(active_hitl_interval)}s"
                        if active_hitl_interval > 0
                        else "manuel"
                    )
                    auto_lbl = (
                        f"{int(active_auto_interval)}s"
                        if active_auto_interval > 0
                        else "manuel"
                    )
                    tag = (
                        f"🔴 [HITL {hitl_lbl}] {pl['IncidentReason']} (+{pl['DelayMinutes']}m)"
                        if outcome == "hitl"
                        else (
                            f"🟢 [AUTO {auto_lbl}] {pl['IncidentReason']} (+{pl['DelayMinutes']}m)"
                            if outcome == "auto"
                            else f"✅ [GPS 0-tok] Nominal (+{pl['DelayMinutes']}m)"
                        )
                    )
                    print(
                        f"📡 [{current_domain}] {pl['TruckId']} (P{pl['Priority']} • {pl['WarehouseId']}) -> {tag}"
                    )
            except Exception as exc:  # noqa: BLE001
                print(f"⚠️ [SIMULATEUR] Erreur de cycle Event Hub : {exc}")
    finally:
        try:
            await producer.close()
        except Exception as close_exc:  # noqa: BLE001
            print(f"ℹ️ [SIMULATEUR] Fermeture finale producteur ignorée : {close_exc}")


if __name__ == "__main__":
    try:
        asyncio.run(run_simulator())
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du Simulateur Télémétrique.")
