#!/usr/bin/env python3
"""
SmartTraffic - Cloud : Supervision globale, detection de congestion et pilotage du Fog
"""
from collections import deque
import json
import os
import threading
import time
from flask import Flask, render_template_string
import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_HOST", "broker.emqx.io")
PORT = int(os.getenv("MQTT_PORT", "1883"))
PREFIX = "m2i2a/equipe20"
CLIENT_ID = "m2i2a-equipe20-cloud-c1"

T_MESURES = f"{PREFIX}/edge/carrefour1/mesures"
T_ETAT = f"{PREFIX}/edge/carrefour1/etat"
T_CLOUD_CFG = f"{PREFIX}/cloud/carrefour1/config"

# Etat global conserve dans le Cloud
etat_carrefour = {
    "statut": "inconnu",
    "mode_actuel": "normal",
    "derniere_maj": "Aucune donnee",
    "mesures": {},
    "moyenne_attente": 0.0,
    "historique": deque(maxlen=15)
}

historique_attente = deque(maxlen=6)  # Analyse sur les 6 derniers bilans (30 secondes)
mqtt_client = None


def analyser_et_piloter(client):
    """Intelligence macro du Cloud : ajuste la strategie du Fog selon la tendance"""
    if len(historique_attente) < 3:
        return

    moyenne = sum(historique_attente) / len(historique_attente)
    etat_carrefour["moyenne_attente"] = round(moyenne, 2)

    # Si en moyenne plus de 6 voitures attendent sur le carrefour -> Heure de pointe
    if moyenne >= 6.0 and etat_carrefour["mode_actuel"] != "pointe":
        etat_carrefour["mode_actuel"] = "pointe"
        cmd = {"mode": "pointe", "durees": {"court": 7, "moyen": 14, "long": 20}}
        client.publish(T_CLOUD_CFG, json.dumps(cmd), qos=1, retain=True)
        print(f"[CLOUD] Congestion detectee (moy={moyenne:.1f}) -> Passage en mode POINTE")

    # Si le trafic redevient fluide -> Retour au mode normal
    elif moyenne < 4.0 and etat_carrefour["mode_actuel"] != "normal":
        etat_carrefour["mode_actuel"] = "normal"
        cmd = {"mode": "normal", "durees": {"court": 5, "moyen": 10, "long": 15}}
        client.publish(T_CLOUD_CFG, json.dumps(cmd), qos=1, retain=True)
        print(f"[CLOUD] Trafic fluide (moy={moyenne:.1f}) -> Retour en mode NORMAL")


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"[CLOUD] Connecte au broker {BROKER}:{PORT}")
    client.subscribe([(T_MESURES, 0), (T_ETAT, 1)])


def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return

    if msg.topic == T_ETAT:
        etat_carrefour["statut"] = data.get("etat", "inconnu")

    elif msg.topic == T_MESURES:
        etat_carrefour["mesures"] = data
        etat_carrefour["derniere_maj"] = time.strftime("%H:%M:%S")
        
        total_attente = (
            data.get("attente_n", 0) + data.get("attente_s", 0) +
            data.get("attente_e", 0) + data.get("attente_o", 0)
        )
        historique_attente.append(total_attente)
        etat_carrefour["historique"].appendleft({
            "heure": etat_carrefour["derniere_maj"],
            "total_attente": total_attente,
            "voie_verte": data.get("voie_verte", "-"),
            "duree": data.get("duree_s", 0),
            "source": data.get("source", "-"),
            "rtt": data.get("rtt_ms", 0)
        })
        analyser_et_piloter(client)


def demarrer_mqtt():
    global mqtt_client
    try:
        mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID)
    except AttributeError:
        mqtt_client = mqtt.Client(client_id=CLIENT_ID)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.connect(BROKER, PORT, keepalive=30)
    mqtt_client.loop_forever()


# --- Serveur Web Flask pour la supervision ---
app = Flask(__name__)

HTML_DASHBOARD = """
<!DOCTYPE html>
<html lang="fr">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="3">
    <title>SmartTraffic Cloud - Supervision</title>
    <style>
        body { font-family: Arial, sans-serif; background: #0f172a; color: #f8fafc; margin: 20px; }
        .container { max-width: 900px; margin: auto; }
        .cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 15px; margin-bottom: 20px; }
        .card { background: #1e293b; padding: 15px; border-radius: 8px; border-left: 4px solid #38bdf8; }
        .badge-ok { color: #4ade80; font-weight: bold; }
        .badge-warn { color: #facc15; font-weight: bold; }
        table { width: 100%; border-collapse: collapse; background: #1e293b; border-radius: 8px; overflow: hidden; }
        th, td { padding: 10px; text-align: left; border-bottom: 1px solid #334155; }
        th { background: #334155; }
    </style>
</head>
<body>
<div class="container">
    <h1>🚦 SmartTraffic Cloud — Carrefour C1</h1>
    <div class="cards">
        <div class="card">
            <h3>État Edge (ESP32)</h3>
            <p class="{{ 'badge-ok' if etat.statut == 'en_ligne' else 'badge-warn' }}">{{ etat.statut.upper() }}</p>
            <small>Dernière maj : {{ etat.derniere_maj }}</small>
        </div>
        <div class="card">
            <h3>Stratégie Cloud → Fog</h3>
            <p class="{{ 'badge-warn' if etat.mode_actuel == 'pointe' else 'badge-ok' }}">MODE {{ etat.mode_actuel.upper() }}</p>
            <small>Attente moy. (30s) : {{ etat.moyenne_attente }} véh.</small>
        </div>
        <div class="card">
            <h3>Files d'attente actuelles</h3>
            <p>N: {{ etat.mesures.get('attente_n', 0) }} | S: {{ etat.mesures.get('attente_s', 0) }} | 
               E: {{ etat.mesures.get('attente_e', 0) }} | O: {{ etat.mesures.get('attente_o', 0) }}</p>
            <small>Nuit : {{ 'Oui' if etat.mesures.get('nuit') else 'Non' }} | Piéton : {{ 'Oui' if etat.mesures.get('pieton') else 'Non' }}</small>
        </div>
    </div>

    <h2>Historique récent (Télémétrie)</h2>
    <table>
        <tr><th>Heure</th><th>Attente Totale</th><th>Voie Verte</th><th>Durée Vert</th><th>Décideur</th><th>Latence Fog</th></tr>
        {% for row in etat.historique %}
        <tr>
            <td>{{ row.heure }}</td>
            <td>{{ row.total_attente }} véh.</td>
            <td>{{ row.voie_verte }}</td>
            <td>{{ row.duree }} s</td>
            <td>{{ row.source }}</td>
            <td>{{ row.rtt }} ms</td>
        </tr>
        {% endfor %}
    </table>
</div>
</body>
</html>
"""

@app.route("/")
def index():
    return render_template_string(HTML_DASHBOARD, etat=etat_carrefour)


if __name__ == "__main__":
    # Lancement du client MQTT en arriere-plan
    t = threading.Thread(target=demarrer_mqtt, daemon=True)
    t.start()
    # Lancement du serveur web sur le port fourni par Render (ou 5000 en local)
    port_web = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port_web)
