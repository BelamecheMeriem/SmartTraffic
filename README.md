# SmartTraffic — Gestion adaptative du trafic urbain (AIoT Edge · Fog · Cloud)

Projet homework du module **Systèmes Embarqués et IoT** — Master 2 I2A, Université M'Hamed Bougara – Boumerdès, année 2026-2027.
**Équipe n° 20 (ID20)** — Enseignant : Dr. Djerbi.

> État du dépôt : **Jalon 2** (architecture Edge/Fog/Cloud et premier prototype en simulation).


---

## 1. Le projet en bref

Les feux de circulation fonctionnent sur un cycle fixe, sans tenir compte du trafic réel : files de plus de 50 m aux heures de pointe, feu inchangé la nuit sans usager, aucune donnée pour les décideurs (APC, Travaux Publics).

**SmartTraffic** adapte la durée du feu vert au nombre de véhicules en attente, avec une architecture à trois couches :

| Couche | Rôle | Réalisation |
|---|---|---|
| **Edge** | Lit les capteurs, compte les véhicules en attente, commande les feux, **fonctionne sans réseau** (mode dégradé) | ESP32 simulé dans Wokwi (C++ / FreeRTOS) |
| **Fog** | Reçoit les demandes de l'Edge et **décide la durée du vert** (court / moyen / long) | Service Python (`fog/`) |
| **Cloud** | Supervise le trafic, détecte la congestion et **pilote la stratégie du Fog** ; tableau de bord web | Service Python + Flask (`cloud/`) |

Principe de fonctionnement : **une seule voie est verte à la fois** (ordre Nord → Est → Sud → Ouest), puis jaune, puis tout rouge, puis la voie suivante. Au début du tour d'une voie, l'Edge envoie au Fog le nombre de véhicules qui l'attendent ; le Fog renvoie la durée du vert.

---

## 2. Architecture et flux de données

```
        WOKWI (ESP32)                  BROKER MQTT                 PC / serveur
   ┌─────────────────────┐        (broker.emqx.io)         ┌──────────────────────┐
   │ 4 x HC-SR04, 4 x PIR│                                 │ FOG                   │
   │ LDR, 74HC595, LED   │── edge/carrefour1/demande ────▶ │ fog_decision_service  │
   │ FreeRTOS            │◀─ fog/carrefour1/decision ───── │ (décision du vert)    │
   │                     │                                 └──────────▲───────────┘
   │  EDGE               │── edge/carrefour1/mesures ──┐              │ config
   │                     │── edge/carrefour1/etat ─────┤   cloud/carrefour1/config
   └─────────────────────┘                             ▼              │ (retained)
                                                  ┌──────────────────┴───┐
                                                  │ CLOUD                 │
                                                  │ cloud_service + Flask │
                                                  │ http://localhost:5000 │
                                                  └───────────────────────┘
```

- **Edge → Fog** : une *demande* par tour de feu ; le Fog répond par une *décision*. Si le Fog ne répond pas (1 s, 2 essais), l'Edge applique sa **règle locale** (mode dégradé).
- **Edge → Cloud** : l'Edge publie ses *mesures* toutes les 5 s ; le Cloud les lit sur le broker.
- **Cloud → Fog** : en cas de congestion, le Cloud publie une *configuration* (durées de vert plus longues) que le Fog applique.

---

## 3. Structure du dépôt

```
SmartTraffic/
├── README.md
├── requirements.txt          # dépendances Python (Fog + Cloud)
├── .gitignore
├── edge/
│   ├── smarttraffic_edge_mqtt.ino   # firmware ESP32 (à copier dans Wokwi)
│   └── libraries.txt                # bibliothèque Wokwi : PubSubClient
├── fog/
│   ├── fog_decision_service.py
│   └── requirements.txt
├── cloud/
│   ├── cloud_service.py
│   └── requirements.txt


