/*
 * SmartTraffic - Edge (ESP32 DevKit V1) - Jalon 2 - version MQTT
 *
 * Principe :
 *   - L'Edge lit les capteurs et compte les vehicules en attente sur chaque voie.
 *   - Quand vient le tour d'une voie, l'Edge ENVOIE une demande au Fog (MQTT) :
 *       "voie nord, 4 vehicules en attente, jour, pas de pieton"
 *   - Le FOG (IA) repond avec la duree du vert : court / moyen / long (+ duree en secondes).
 *   - L'Edge applique la duree recue. Si le Fog ne repond pas (coupure reseau, broker en panne),
 *     l'Edge decide seul avec la regle locale (mode degrade).
 *   - Toutes les 5 s, l'Edge publie aussi ses mesures (pour le stockage et le futur entrainement).
 *
 * Bibliotheque Wokwi a ajouter : PubSubClient (Library Manager).
 * Attention : PubSubClient publie en QoS 0 seulement. La fiabilite est assuree par le
 * mecanisme demande -> reponse avec delai d'attente (timeout), un nouvel essai, puis repli local.
 *
 * Taches FreeRTOS :
 *   acquisition (prio 3, 200 ms, reveillee par un TIMER via semaphore)
 *   traitement  (prio 2) | feux + decision (prio 2) | mqtt (prio 2) | communication (prio 1)
 * Echanges : files qMesures, qResultats, qPub (messages a publier), qDecision (reponse du Fog),
 *            mutex mutexP pour l'etat partage.
 */
#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>

#define NB_VOIES 4
enum Dir : uint8_t { NORD = 0, SUD = 1, EST = 2, OUEST = 3 };
enum Couleur : uint8_t { ROUGE = 0, JAUNE = 1, VERT = 2 };
const char* NOM_VOIE[NB_VOIES] = {"nord", "sud", "est", "ouest"};

// ---------- Reseau / MQTT ----------
#define WIFI_SSID   "Wokwi-GUEST"
#define WIFI_PASS   ""
#define WIFI_CANAL  6
#define MQTT_HOST   "broker.emqx.io"          // broker public (option A) : changer si besoin
#define MQTT_PORT   1883
#define CLIENT_ID   "m2i2a-equipe20-edge-c1"   // unique par equipe
#define PREFIX      "m2i2a/equipe20"           // prefixe obligatoire des topics
const char* T_DEMANDE  = PREFIX "/edge/carrefour1/demande";    // Edge -> Fog
const char* T_MESURES  = PREFIX "/edge/carrefour1/mesures";    // Edge -> Fog
const char* T_ETAT     = PREFIX "/edge/carrefour1/etat";       // Edge -> Fog (retained + LWT)
const char* T_DECISION = PREFIX "/fog/carrefour1/decision";    // Fog -> Edge

#define UTILISER_FOG     1      // 1 = decision par le Fog (scenario S2) ; 0 = decision locale (S3)
#define TIMEOUT_FOG_MS   1000   // attente de la reponse du Fog, par essai
#define NB_ESSAIS_FOG    2
#define DUREE_MIN_S      3      // securite : on borne toute duree recue
#define DUREE_MAX_S      30

// ---------- Broches (selon le document du circuit) ----------
const uint8_t TRIG[NB_VOIES] = {13, 18, 16, 23};   // N, S, E, O
const uint8_t ECHO[NB_VOIES] = {14, 19, 17, 34};
const uint8_t PIR [NB_VOIES] = { 4,  5, 22, 35};
#define LDR_PIN    36
#define DATA_PIN   25
#define CLOCK_PIN  26
#define LATCH_PIN  27
const uint8_t LED_SUD  [3] = {32, 33, 21};         // rouge, jaune, vert
const uint8_t LED_OUEST[3] = {15,  2, 12};
// 74HC595 : Q0 rouge N, Q1 jaune N, Q2 vert N, Q3 rouge E, Q4 jaune E, Q5 vert E

// ---------- Parametres ----------
const uint8_t ORDRE[NB_VOIES] = {NORD, EST, SUD, OUEST};
#define PERIODE_ACQ_MS  200
#define SEUIL_VEH_CM    150
#define DIST_MAX_CM     400
#define TIMEOUT_US      25000
#define MEDIANE_N       5
#define NB_ECH_FENETRE  5
#define SEUIL_NUIT      1000
#define SEUIL_JOUR      1500

const uint32_t DUREE_VERT_MS[3] = {5000, 10000, 15000};   // regle locale (repli)
#define DUREE_JAUNE_MS      2000
#define DUREE_TOUT_ROUGE_MS 1000
const char* NOM_CLASSE[3] = {"court", "moyen", "long"};

// ---------- Structures ----------
struct Mesure {
  uint32_t ts;
  int16_t  d[NB_VOIES];
  uint16_t ldr;
  bool     pir[NB_VOIES];
};

struct Resultat {
  uint32_t ts;
  uint8_t  veh[NB_VOIES];
  float    occ[NB_VOIES];
  bool     pieton, nuit;
  uint8_t  erreurs;
};

struct Partage {
  uint8_t attente[NB_VOIES];
  bool    present[NB_VOIES];
  bool    pieton[NB_VOIES];
  bool    nuit;
  int8_t  dirVerte;                      // -1 = tout rouge
  uint8_t decVoie, decN, decClasse, decDureeS;
  uint8_t decSource;                     // 0 = Edge (repli local), 1 = Fog
  uint16_t decRttMs;                     // delai demande -> reponse du Fog
};

struct MsgPub {                          // message a publier (le client MQTT n'est utilise que par tacheMqtt)
  char topic[80];
  char payload[520];
  bool retain;
};

struct DecisionMsg {
  uint32_t seq;
  uint8_t  classe;
  uint8_t  dureeS;
};

QueueHandle_t     qMesures, qResultats, qPub, qDecision;
SemaphoreHandle_t semTick, mutexP;
TimerHandle_t     timerAcq;
Partage           P;
volatile uint8_t  phaseCourante = 2;     // 0 vert, 1 jaune, 2 tout rouge
volatile bool     mqttOK = false;
const char* NOM_PHASE[3] = {"vert", "jaune", "tout_rouge"};
const char* NOM_SOURCE[2] = {"edge", "fog"};

WiFiClient   wifiClient;
PubSubClient mqtt(wifiClient);

void timerCb(TimerHandle_t) { xSemaphoreGive(semTick); }

// ---------- Utilitaires ----------
int16_t lireDistanceCm(uint8_t trig, uint8_t echo) {
  digitalWrite(trig, LOW);  delayMicroseconds(2);
  digitalWrite(trig, HIGH); delayMicroseconds(10);
  digitalWrite(trig, LOW);
  unsigned long d = pulseIn(echo, HIGH, TIMEOUT_US);
  if (d == 0) return -1;
  return (int16_t)(d * 0.0343 / 2.0);
}

int16_t mediane(const int16_t* buf, int n) {
  int16_t t[MEDIANE_N];
  memcpy(t, buf, n * sizeof(int16_t));
  for (int i = 1; i < n; i++) {
    int16_t k = t[i]; int j = i - 1;
    while (j >= 0 && t[j] > k) { t[j + 1] = t[j]; j--; }
    t[j + 1] = k;
  }
  return t[n / 2];
}

void appliquerFeux(const uint8_t etat[NB_VOIES]) {
  uint8_t b = (1 << etat[NORD]) | (1 << (3 + etat[EST]));
  digitalWrite(LATCH_PIN, LOW);
  shiftOut(DATA_PIN, CLOCK_PIN, MSBFIRST, b);
  digitalWrite(LATCH_PIN, HIGH);
  for (int c = 0; c < 3; c++) {
    digitalWrite(LED_SUD[c],   etat[SUD]   == c);
    digitalWrite(LED_OUEST[c], etat[OUEST] == c);
  }
}

// Extraction simple dans un JSON compact (sans espaces) : {"cle":123,"autre":"texte"}
bool extraireInt(const char* s, const char* cle, long& val) {
  char pat[24]; snprintf(pat, sizeof(pat), "\"%s\":", cle);
  const char* p = strstr(s, pat);
  if (!p) return false;
  val = atol(p + strlen(pat));
  return true;
}
bool extraireStr(const char* s, const char* cle, char* out, size_t n) {
  char pat[24]; snprintf(pat, sizeof(pat), "\"%s\":\"", cle);
  const char* p = strstr(s, pat);
  if (!p) return false;
  p += strlen(pat);
  size_t i = 0;
  while (*p && *p != '"' && i < n - 1) out[i++] = *p++;
  out[i] = 0;
  return true;
}

// ---------- Regle locale (repli si le Fog ne repond pas) ----------
uint8_t iaDecider(uint8_t n, bool nuit, bool pieton) {
  uint8_t c;
  if (n <= 1)      c = 0;
  else if (n <= 4) c = 1;
  else             c = 2;
  if (nuit && n == 0) c = 0;
  if (pieton && c < 1) c = 1;
  return c;
}

// ---------- MQTT : reception de la decision du Fog ----------
void onMessage(char* topic, byte* payload, unsigned int len) {
  if (strcmp(topic, T_DECISION) != 0) return;
  char buf[256];
  if (len >= sizeof(buf)) len = sizeof(buf) - 1;
  memcpy(buf, payload, len); buf[len] = 0;

  long seq, dur; char vert[10];
  if (!extraireInt(buf, "seq", seq) || !extraireInt(buf, "duree_s", dur) ||
      !extraireStr(buf, "vert", vert, sizeof(vert))) return;

  DecisionMsg d;
  d.seq    = (uint32_t)seq;
  d.dureeS = (uint8_t)constrain(dur, DUREE_MIN_S, DUREE_MAX_S);   // ne jamais faire confiance a la valeur recue
  d.classe = !strcmp(vert, "long") ? 2 : (!strcmp(vert, "moyen") ? 1 : 0);
  xQueueOverwrite(qDecision, &d);
}

void envoyerDemande(uint32_t seq, uint8_t voie, uint8_t n, bool nuit, bool pieton) {
  MsgPub m;
  strlcpy(m.topic, T_DEMANDE, sizeof(m.topic));
  snprintf(m.payload, sizeof(m.payload),
    "{\"seq\":%lu,\"ts\":%lu,\"carrefour\":\"C1\",\"voie\":\"%s\",\"attente\":%u,\"nuit\":%d,\"pieton\":%d}",
    (unsigned long)seq, (unsigned long)(millis() / 1000), NOM_VOIE[voie], n, nuit, pieton);
  m.retain = false;
  xQueueSend(qPub, &m, 0);
}

bool attendreDecision(uint32_t seq, DecisionMsg& out, uint32_t timeoutMs) {
  uint32_t t0 = millis();
  while (millis() - t0 < timeoutMs) {
    DecisionMsg d;
    if (xQueueReceive(qDecision, &d, pdMS_TO_TICKS(50)) == pdTRUE && d.seq == seq) {
      out = d;
      return true;
    }
  }
  return false;
}

// ---------- Tache 1 : acquisition ----------
void tacheAcquisition(void*) {
  for (;;) {
    xSemaphoreTake(semTick, portMAX_DELAY);
    Mesure m;
    m.ts = millis() / 1000;
    for (int v = 0; v < NB_VOIES; v++) {
      m.d[v]   = lireDistanceCm(TRIG[v], ECHO[v]);
      m.pir[v] = digitalRead(PIR[v]);
    }
    m.ldr = analogRead(LDR_PIN);
    if (xQueueSend(qMesures, &m, 0) != pdTRUE)
      Serial.println("[ACQ] file pleine : mesure perdue");
  }
}

// ---------- Tache 2 : traitement ----------
void tacheTraitement(void*) {
  int16_t buf[NB_VOIES][MEDIANE_N];
  int16_t last[NB_VOIES];
  bool    prev[NB_VOIES];
  uint8_t cnt[NB_VOIES], occ[NB_VOIES];
  for (int v = 0; v < NB_VOIES; v++) {
    last[v] = DIST_MAX_CM; prev[v] = false; cnt[v] = 0; occ[v] = 0;
    for (int i = 0; i < MEDIANE_N; i++) buf[v][i] = DIST_MAX_CM;
  }
  int idx = 0;
  bool nuit = false, piet = false;
  uint8_t n = 0, err = 0;

  for (;;) {
    Mesure m;
    xQueueReceive(qMesures, &m, portMAX_DELAY);

    bool p[NB_VOIES];
    for (int v = 0; v < NB_VOIES; v++) {
      // HC-SR04 : pas d'echo (-1) = rien dans la portee = voie LIBRE (ce n'est pas une panne).
      // Valeur impossible (< 2 cm) = erreur : on garde la derniere valeur valide.
      if (m.d[v] < 0)       last[v] = DIST_MAX_CM;
      else if (m.d[v] < 2)  err++;
      else                  last[v] = (m.d[v] > DIST_MAX_CM) ? DIST_MAX_CM : m.d[v];
      buf[v][idx] = last[v];
      p[v] = mediane(buf[v], MEDIANE_N) < SEUIL_VEH_CM;
    }
    idx = (idx + 1) % MEDIANE_N;

    if (m.ldr < SEUIL_NUIT) nuit = true;
    else if (m.ldr > SEUIL_JOUR) nuit = false;

    xSemaphoreTake(mutexP, portMAX_DELAY);
    int8_t dir = P.dirVerte;
    for (int v = 0; v < NB_VOIES; v++) {
      if (v == dir) {
        prev[v] = false;
      } else {
        if (p[v] && !prev[v]) { cnt[v]++; if (P.attente[v] < 250) P.attente[v]++; }
        prev[v] = p[v];
        if (m.pir[v]) P.pieton[v] = true;
      }
      P.present[v] = p[v];
      if (p[v]) occ[v]++;
      if (m.pir[v]) piet = true;
    }
    P.nuit = nuit;
    xSemaphoreGive(mutexP);

    if (++n >= NB_ECH_FENETRE) {
      Resultat r;
      r.ts = m.ts;
      for (int v = 0; v < NB_VOIES; v++) {
        r.veh[v] = cnt[v];
        r.occ[v] = occ[v] / (float)n;
        cnt[v] = 0; occ[v] = 0;
      }
      r.pieton = piet; r.nuit = nuit; r.erreurs = err;
      xQueueOverwrite(qResultats, &r);
      n = 0; err = 0; piet = false;
    }
  }
}

// ---------- Tache 3 : feux + decision (Fog d'abord, repli local) ----------
void tacheFeux(void*) {
  uint8_t etat[NB_VOIES];
  for (int v = 0; v < NB_VOIES; v++) etat[v] = ROUGE;
  appliquerFeux(etat);
  uint8_t k = 0;
  uint32_t seq = 0;

  for (;;) {
    uint8_t d = ORDRE[k];

    // a) ce qui attend sur la voie d ; on la declare ouverte
    xSemaphoreTake(mutexP, portMAX_DELAY);
    uint8_t n = P.attente[d];
    if (n == 0 && P.present[d]) n = 1;
    bool pieton = P.pieton[d];
    bool nuit   = P.nuit;
    P.attente[d] = 0;
    P.pieton[d]  = false;
    P.dirVerte   = d;
    xSemaphoreGive(mutexP);

    // b) decision : demande au Fog (MQTT), sinon regle locale
    uint8_t  classe = 0, source = 0;
    uint8_t  dureeS = 0;
    uint16_t rtt = 0;
    bool ok = false;
    if (UTILISER_FOG && mqttOK) {
      for (int essai = 0; essai < NB_ESSAIS_FOG && !ok && mqttOK; essai++) {
        xQueueReset(qDecision);
        seq++;
        uint32_t t0 = millis();
        envoyerDemande(seq, d, n, nuit, pieton);
        DecisionMsg dm;
        if (attendreDecision(seq, dm, TIMEOUT_FOG_MS)) {
          classe = dm.classe; dureeS = dm.dureeS; source = 1;
          rtt = (uint16_t)(millis() - t0);
          ok = true;
        }
      }
    }
    if (!ok) {
      classe = iaDecider(n, nuit, pieton);
      dureeS = DUREE_VERT_MS[classe] / 1000;
      source = 0;
    }

    xSemaphoreTake(mutexP, portMAX_DELAY);
    P.decVoie = d; P.decN = n; P.decClasse = classe; P.decDureeS = dureeS;
    P.decSource = source; P.decRttMs = rtt;
    xSemaphoreGive(mutexP);

    Serial.printf("[FEUX] voie=%s attente=%u pieton=%d nuit=%d source=%s rtt=%ums -> vert %s (%u s)\n",
                  NOM_VOIE[d], n, pieton, nuit, NOM_SOURCE[source], rtt, NOM_CLASSE[classe], dureeS);

    // c) vert sur d, rouge sur les autres
    for (int v = 0; v < NB_VOIES; v++) etat[v] = ROUGE;
    etat[d] = VERT;  appliquerFeux(etat);  phaseCourante = 0;
    vTaskDelay(pdMS_TO_TICKS((uint32_t)dureeS * 1000));

    // d) jaune
    etat[d] = JAUNE; appliquerFeux(etat);  phaseCourante = 1;
    vTaskDelay(pdMS_TO_TICKS(DUREE_JAUNE_MS));

    // e) tout rouge, puis voie suivante
    etat[d] = ROUGE; appliquerFeux(etat);  phaseCourante = 2;
    xSemaphoreTake(mutexP, portMAX_DELAY);
    P.dirVerte = -1;
    xSemaphoreGive(mutexP);
    vTaskDelay(pdMS_TO_TICKS(DUREE_TOUT_ROUGE_MS));

    k = (k + 1) % NB_VOIES;
  }
}

// ---------- Tache 4 : MQTT (seule tache qui touche au client) ----------
void tacheMqtt(void*) {
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setCallback(onMessage);
  mqtt.setBufferSize(700);
  uint32_t dernierEssai = 0;

  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      mqttOK = false;
      Serial.println("[MQTT] connexion WiFi...");
      WiFi.begin(WIFI_SSID, WIFI_PASS, WIFI_CANAL);
      uint32_t t0 = millis();
      while (WiFi.status() != WL_CONNECTED && millis() - t0 < 10000) vTaskDelay(pdMS_TO_TICKS(200));
      if (WiFi.status() == WL_CONNECTED) Serial.println("[MQTT] WiFi connecte");
      else vTaskDelay(pdMS_TO_TICKS(1000));
      continue;
    }

    if (!mqtt.connected()) {
      mqttOK = false;
      if (millis() - dernierEssai > 3000) {
        dernierEssai = millis();
        Serial.printf("[MQTT] connexion au broker %s ... ", MQTT_HOST);
        // message "dernier souhait" (LWT) : le broker publie "hors_ligne" si l'Edge disparait
        if (mqtt.connect(CLIENT_ID, NULL, NULL, T_ETAT, 1, true, "{\"etat\":\"hors_ligne\"}")) {
          Serial.println("OK");
          mqtt.subscribe(T_DECISION, 1);
          mqtt.publish(T_ETAT, "{\"etat\":\"en_ligne\"}", true);
          xQueueReset(qPub);                  // on jette les anciens messages
          mqttOK = true;
        } else {
          Serial.printf("echec (rc=%d)\n", mqtt.state());
        }
      }
    } else {
      mqtt.loop();
      MsgPub m;
      while (xQueueReceive(qPub, &m, 0) == pdTRUE) mqtt.publish(m.topic, m.payload, m.retain);
      mqttOK = true;
    }
    vTaskDelay(pdMS_TO_TICKS(20));
  }
}

// ---------- Tache 5 : communication (mesures toutes les 5 s) ----------
void tacheCom(void*) {
  for (;;) {
    vTaskDelay(pdMS_TO_TICKS(5000));
    Resultat r;
    if (xQueuePeek(qResultats, &r, 0) != pdTRUE) continue;
    xSemaphoreTake(mutexP, portMAX_DELAY);
    Partage c = P;
    xSemaphoreGive(mutexP);

    MsgPub m;
    strlcpy(m.topic, T_MESURES, sizeof(m.topic));
    m.retain = false;
    snprintf(m.payload, sizeof(m.payload),
      "{\"ts\":%lu,\"carrefour\":\"C1\","
      "\"veh_n\":%u,\"veh_s\":%u,\"veh_e\":%u,\"veh_o\":%u,"
      "\"occ_n\":%.2f,\"occ_s\":%.2f,\"occ_e\":%.2f,\"occ_o\":%.2f,"
      "\"attente_n\":%u,\"attente_s\":%u,\"attente_e\":%u,\"attente_o\":%u,"
      "\"pieton\":%d,\"nuit\":%d,"
      "\"voie_verte\":\"%s\",\"n_decision\":%u,\"vert\":\"%s\",\"duree_s\":%u,"
      "\"source\":\"%s\",\"rtt_ms\":%u,\"phase\":\"%s\",\"erreurs\":%u}",
      (unsigned long)r.ts,
      r.veh[NORD], r.veh[SUD], r.veh[EST], r.veh[OUEST],
      r.occ[NORD], r.occ[SUD], r.occ[EST], r.occ[OUEST],
      c.attente[NORD], c.attente[SUD], c.attente[EST], c.attente[OUEST],
      r.pieton, r.nuit,
      NOM_VOIE[c.decVoie], c.decN, NOM_CLASSE[c.decClasse], c.decDureeS,
      NOM_SOURCE[c.decSource], c.decRttMs, NOM_PHASE[phaseCourante], r.erreurs);
    Serial.println(m.payload);
    if (mqttOK) xQueueSend(qPub, &m, 0);
  }
}

void setup() {
  Serial.begin(115200);
  for (int v = 0; v < NB_VOIES; v++) {
    pinMode(TRIG[v], OUTPUT);
    pinMode(ECHO[v], INPUT);
    pinMode(PIR[v],  INPUT);
  }
  pinMode(DATA_PIN, OUTPUT);
  pinMode(CLOCK_PIN, OUTPUT);
  pinMode(LATCH_PIN, OUTPUT);
  for (int c = 0; c < 3; c++) {
    pinMode(LED_SUD[c], OUTPUT);
    pinMode(LED_OUEST[c], OUTPUT);
  }

  memset(&P, 0, sizeof(P));
  P.dirVerte = -1;

  qMesures   = xQueueCreate(10, sizeof(Mesure));
  qResultats = xQueueCreate(1,  sizeof(Resultat));
  qPub       = xQueueCreate(6,  sizeof(MsgPub));
  qDecision  = xQueueCreate(1,  sizeof(DecisionMsg));
  semTick    = xSemaphoreCreateBinary();
  mutexP     = xSemaphoreCreateMutex();

  xTaskCreate(tacheTraitement,  "traitement", 4096, NULL, 2, NULL);
  xTaskCreate(tacheFeux,        "feux",       4096, NULL, 2, NULL);
  xTaskCreate(tacheMqtt,        "mqtt",       6144, NULL, 2, NULL);
  xTaskCreate(tacheCom,         "com",        6144, NULL, 1, NULL);
  xTaskCreate(tacheAcquisition, "acq",        4096, NULL, 3, NULL);

  timerAcq = xTimerCreate("tick", pdMS_TO_TICKS(PERIODE_ACQ_MS), pdTRUE, NULL, timerCb);
  xTimerStart(timerAcq, 0);
  Serial.println("[SmartTraffic] Edge MQTT demarre : decision du vert par le Fog, repli local si coupure");
}

void loop() {
  vTaskDelay(portMAX_DELAY);
}