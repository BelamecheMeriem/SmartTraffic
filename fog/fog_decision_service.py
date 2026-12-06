#!/usr/bin/env python3
"""
SmartTraffic - Fog : service de decision du vert + synchronisation Cloud
"""
import json
import os
import time
import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_HOST", "broker.emqx.io")
PORT = int(os.getenv("MQTT_PORT", "1883"))
PREFIX = "m2i2a/equipe20"
CLIENT_ID = "m2i2a-equipe20-fog-c1"

T_DEMANDE = f"{PREFIX}/edge/carrefour1/demande"
T_MESURES = f"{PREFIX}/edge/carrefour1/mesures"
T_ETAT = f"{PREFIX}/edge/carrefour1/etat"
T_DECISION = f"{PREFIX}/fog/carrefour1/decision"
T_CLOUD_CFG = f"{PREFIX}/cloud/carrefour1/config"  # Nouveau topic venant du Cloud

# Durees dynamiques (modifiables a distance par le Cloud)
DUREE_S = {"court": 5, "moyen": 10, "long": 15}
MODE_TRAFIC = "normal"
MODELE = "regle_v1"
LOG_FILE = "fog_log.jsonl"


def decider(attente: int, nuit: bool, pieton: bool) -> str:
    if attente <= 1:
        classe = "court"
    elif attente <= 4:
        classe = "moyen"
    else:
        classe = "long"
    if nuit and attente == 0:
        classe = "court"
    if pieton and classe == "court":
        classe = "moyen"
    return classe


def journaliser(type_msg: str, donnees: dict) -> None:
    ligne = {"recu_a": round(time.time(), 3), "type": type_msg, **donnees}
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(ligne, ensure_ascii=False) + "\n")


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"[FOG] connecte au broker {BROKER}:{PORT} (rc={rc})")
    # Abonnement aux topics Edge + au topic de configuration Cloud
    client.subscribe([(T_DEMANDE, 1), (T_MESURES, 0), (T_ETAT, 1), (T_CLOUD_CFG, 1)])


def on_message(client, userdata, msg):
    global DUREE_S, MODE_TRAFIC
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        print(f"[FOG] message ignore (JSON invalide) sur {msg.topic}")
        return

    if msg.topic == T_DEMANDE:
        t0 = time.perf_counter()
        try:
            seq = int(data["seq"])
            voie = str(data["voie"])
            attente = max(0, min(250, int(data["attente"])))
            nuit = bool(int(data.get("nuit", 0)))
            pieton = bool(int(data.get("pieton", 0)))
        except (KeyError, ValueError, TypeError):
            print("[FOG] demande invalide :", data)
            return
        classe = decider(attente, nuit, pieton)
        reponse = {
            "seq": seq,
            "voie": voie,
            "vert": classe,
            "duree_s": DUREE_S[classe],
            "modele": f"{MODELE}_{MODE_TRAFIC}"
        }
        client.publish(T_DECISION, json.dumps(reponse, separators=(",", ":")), qos=1)
        dt_ms = (time.perf_counter() - t0) * 1000
        print(f"[FOG] [{MODE_TRAFIC.upper()}] voie={voie} attente={attente} "
              f"-> vert {classe} ({DUREE_S[classe]} s) [{dt_ms:.2f} ms]")
        journaliser("demande", {**data, "vert": classe, "duree_s": DUREE_S[classe],
                                "mode": MODE_TRAFIC, "traitement_ms": round(dt_ms, 3)})

    elif msg.topic == T_CLOUD_CFG:
        # Reception d'une nouvelle strategie depuis le Cloud
        if "durees" in data and "mode" in data:
            DUREE_S.update(data["durees"])
            MODE_TRAFIC = data["mode"]
            print(f"[FOG] >>> MISE A JOUR CLOUD : mode='{MODE_TRAFIC}', durees={DUREE_S}")
            journaliser("config_cloud", data)

    elif msg.topic == T_MESURES:
        journaliser("mesures", data)

    elif msg.topic == T_ETAT:
        print(f"[FOG] etat de l'Edge : {data.get('etat')}")
        journaliser("etat", data)


def main():
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID)
    except AttributeError:
        client = mqtt.Client(client_id=CLIENT_ID)
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect(BROKER, PORT, keepalive=30)
    print("[FOG] service de decision demarre (Ctrl+C pour arreter)")
    client.loop_forever()


if __name__ == "__main__":
    main()
