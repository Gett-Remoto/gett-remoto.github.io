import base64
import json
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo
from tuya_connector import TuyaOpenAPI

import historial

socket.setdefaulttimeout(20)

# ====== CONFIGURACIÓN (las claves vienen de GitHub, no se escriben acá) ======
ACCESS_ID  = os.environ["TUYA_ACCESS_ID"]
ACCESS_KEY = os.environ["TUYA_ACCESS_KEY"]
ENDPOINT   = "https://openapi.tuyaus.com"
UIDS       = [u.strip() for u in os.environ["TUYA_UIDS"].split(",") if u.strip()]
DIAS_LOG   = 7      # cuántos días atrás guarda Tuya los eventos (se suman al historial propio)
HORAS_BARRIDO = 72  # cada cuántas horas se piden los eventos de TODAS las cámaras (Tuya guarda 7 días)
HILOS      = 5      # consultas en paralelo (si Tuya da error de límite, bajalo a 2)
LOGOS      = ["logo-blanco.png", "logo.png", "logo.svg", "logo.jpg", "logo.jpeg"]
# ==============================================================================

print("1. Conectando a Tuya...")
api = TuyaOpenAPI(ENDPOINT, ACCESS_ID, ACCESS_KEY)
api.connect()
print("2. Conectado.")

# Contador de consultas: el plan de Tuya tiene cuota limitada
import threading
_lock, CONSULTAS_API = threading.Lock(), [0]
_get = api.get
def _get_contado(*a, **k):
    with _lock:
        CONSULTAS_API[0] += 1
    return _get(*a, **k)
api.get = _get_contado

# ---------- Paso 1: lista de dispositivos ----------
items = []
for uid in UIDS:
    homes = api.get(f"/v1.0/users/{uid}/homes")
    if not homes.get("success"):
        print("Error en homes:", homes)
        continue
    for h in homes["result"]:
        resp = api.get(f"/v1.0/homes/{h['home_id']}/devices")
        if not resp.get("success"):
            print("Error en devices:", resp)
            continue
        for d in resp["result"]:
            items.append((d, h.get("name", "")))
print(f"3. Dispositivos encontrados: {len(items)}. Consultando detalle...")

if not items:
    raise SystemExit("No se encontró ningún dispositivo. Revisá las claves y los UID.")

# ---------- Paso 2: detalle de cada uno ----------
def a_ms(t):
    t = int(t or 0)
    if t == 0:
        return None
    return t if t > 10**12 else t * 1000

def leer_status(d):
    st = d.get("status")
    if isinstance(st, list) and st:
        return {s["code"]: s["value"] for s in st}
    r = api.get(f"/v1.0/devices/{d['id']}/status")
    if r.get("success"):
        return {s["code"]: s["value"] for s in r["result"]}
    return {}

AHORA = int(time.time() * 1000)
HIST = historial.cargar()
# Barrido completo (eventos de TODAS las cámaras) cada HORAS_BARRIDO; en las demás corridas
# solo las que cambiaron de estado o nunca se consultaron, para no gastar cuota de la API de Tuya.
BARRIDO = AHORA - HIST.get("ultimo_barrido", 0) > HORAS_BARRIDO * 3600 * 1000
print(f"   Modo: {'barrido completo de eventos' if BARRIDO else 'solo con cambios'}")

def traer_eventos(dev_id):
    """Eventos online(1)/offline(2) desde la última consulta (máx. DIAS_LOG días atrás)."""
    previo = HIST["dispositivos"].get(dev_id, {})
    ini = max(AHORA - DIAS_LOG * 86400 * 1000, previo.get("consultado", 0) - 3600 * 1000)
    eventos, fila = [], None
    for _ in range(20):                                   # paginado (100 por página)
        params = {"type": "1,2", "start_time": ini, "end_time": AHORA, "query_type": 1, "size": 100}
        if fila:
            params["start_row_key"] = fila
        r = api.get(f"/v1.0/devices/{dev_id}/logs", params)
        if not r.get("success"):
            return None
        res = r.get("result") or {}
        eventos += [(a_ms(l["event_time"]), int(l["event_id"])) for l in res.get("logs") or []
                    if l.get("event_id") in (1, 2, "1", "2")]
        fila = res.get("next_row_key")
        if not res.get("has_next") or not fila:
            break
    return eventos

def procesar(par):
    d, locacion = par
    online = bool(d.get("online"))
    st = leer_status(d)

    sd_total = sd_pct = None
    sd_estado = st.get("sd_status")
    nums = [int(x) for x in re.findall(r"\d+", str(st.get("sd_storge", "")))]
    if len(nums) >= 3 and nums[0] > 0:
        sd_total = round(nums[0] / 1024 / 1024, 1)       # asumo KB -> GB
        sd_pct = round(nums[1] * 100 / nums[0])

    tipo, detalle = "OK", ""
    if not online:
        tipo, detalle = "Internet", "Sin conexión (internet o energía del local)"
    elif sd_estado == 5:
        tipo, detalle = "SD", "Sin tarjeta SD"
    elif sd_estado == 2:
        tipo, detalle = "SD", "SD anormal / dañada"
    elif sd_estado == 3 or (sd_pct is not None and sd_pct >= 98):
        tipo, detalle = "SD", "SD llena"
    elif sd_estado == 4:
        tipo, detalle = "SD", "SD formateando"

    eventos = None
    previo = HIST["dispositivos"].get(d.get("id"), {})
    if BARRIDO or previo.get("online") != online or not previo.get("consultado"):
        try:
            eventos = traer_eventos(d["id"])
        except Exception:
            eventos = None

    return eventos, {
        "nombre": d.get("name", ""),
        "id": d.get("id", ""),
        "modelo": d.get("product_name") or d.get("model", ""),
        "locacion": locacion,
        "online": online,
        "ip": d.get("ip", ""),
        "ultima": a_ms(d.get("update_time")),
        "corte": None,
        "sd_total": sd_total,
        "sd_pct": sd_pct,
        "tipo": tipo,
        "detalle": detalle,
    }

camaras, consultas = [], 0
with ThreadPoolExecutor(max_workers=HILOS) as ex:
    for i, (eventos, c) in enumerate(ex.map(procesar, items), 1):
        dev = historial.sumar_eventos(HIST, c, eventos or [], AHORA)
        if eventos is not None:
            dev["consultado"] = AHORA
            dev.setdefault("cubierto", AHORA - DIAS_LOG * 86400 * 1000)   # desde cuándo hay datos
            consultas += 1
        dev["online"] = c["online"]
        if c["sd_pct"] is not None:             # % de SD ocupado: una muestra por día (la última)
            dia = AHORA // 86400000
            muestras = [p for p in dev.get("sd", []) if p[0] // 86400000 != dia]
            dev["sd"] = (muestras + [[AHORA, c["sd_pct"]]])[-180:]
        if not c["online"]:
            cortes = [t for t, e in dev["ev"] if e == historial.OFFLINE]
            c["corte"] = max(cortes) if cortes else None
        camaras.append(c)
        if i % 50 == 0:
            print(f"   {i}/{len(items)}")
print(f"   Eventos consultados para {consultas} dispositivos.")
print(f"   Consultas a la API de Tuya en esta corrida: {CONSULTAS_API[0]}")
if BARRIDO:
    HIST["ultimo_barrido"] = AHORA
historial.guardar(HIST)
STATS = historial.calcular(HIST, camaras, AHORA)
print(f"Estadísticas: {STATS['total_cortes']} cortes en historial, {STATS['cam_patron']} cámaras con patrón.")

total = len(camaras)
on = sum(1 for c in camaras if c["online"])
off = total - on
sd = sum(1 for c in camaras if c["tipo"] == "SD")
pct = round(on * 100 / total, 1) if total else 0
print(f"Total: {total} | Online: {on} | Offline: {off} | Disponibilidad: {pct}% | Problemas de SD: {sd}")

# ---------- Ficha por cámara: eventos de los últimos días + historial de SD ----------
VENTANA_MIN = 31 * 1440
BASE_MIN = AHORA // 60000 - VENTANA_MIN
FICHAS = {}
for c in camaras:
    d = HIST["dispositivos"].get(c["id"], {})
    ev = d.get("ev", [])
    rec = [[t // 60000 - BASE_MIN, e] for t, e in ev if t // 60000 >= BASE_MIN]
    antes = [[0, e] for t, e in ev if t // 60000 < BASE_MIN][-1:]     # estado al empezar la ventana
    FICHAS[c["id"]] = {"ev": antes + rec, "sd": d.get("sd", []),
                       "desde": d.get("cubierto") or (ev[0][0] if ev else None)}
FICHAS_JSON = json.dumps({"base": BASE_MIN, "c": FICHAS}, separators=(",", ":"))
print(f"Fichas: {len(FICHAS)} cámaras, {len(FICHAS_JSON) // 1024} KB.")

# ---------- Logo ----------
logo_html = '<span class="logo-txt">gett</span>'
for nombre in LOGOS:
    if os.path.exists(nombre):
        ext = os.path.splitext(nombre)[1].lower().strip(".")
        mime = "svg+xml" if ext == "svg" else ("jpeg" if ext in ("jpg", "jpeg") else ext)
        with open(nombre, "rb") as f:
            b64 = base64.b64encode(f.read()).decode()
        logo_html = f'<img src="data:image/{mime};base64,{b64}" alt="Gett">'
        print(f"Logo cargado: {nombre}")
        break
else:
    print("Aviso: no encontré logo.png en la carpeta, uso texto 'gett'.")

# ---------- Paso 3: generar HTML ----------
HTML = """<!DOCTYPE html>
<html lang="es"><head><meta charset="utf-8"><title>Gett Remoto</title>
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#1f1650">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root{
  --bg:#f4f5f9;--card:#fff;--ink:#16162e;--ink2:#51566e;--mut:#8f94aa;--line:#e6e7ef;--line2:#f0f1f6;
  --brand:#1f1650;--acc:#ff7a00;
  --ok:#16a34a;--ok-ink:#15803d;--ok-soft:#e7f6ec;
  --bad:#dc2626;--bad-ink:#b91c1c;--bad-soft:#fdeceb;
  --warn:#d97706;--warn-ink:#b45309;--warn-soft:#fdf3e1;
  --pat:#5b47c7;--pat-soft:#eeebfc;
  --r:14px;--sh:0 1px 2px rgba(22,22,46,.04),0 2px 6px rgba(22,22,46,.04);
}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;font:14px/1.45 Inter,"Segoe UI",system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--ink);font-variant-numeric:tabular-nums}
b{font-weight:600}

/* ---------- Navegación ---------- */
.side{position:fixed;top:0;bottom:0;left:0;width:232px;background:var(--brand);display:flex;flex-direction:column;padding:22px 12px 16px;z-index:20}
.brand{display:flex;align-items:center;gap:10px;padding:2px 12px 28px}
.brand b{padding-bottom:6px}
.brand img{height:36px;display:block}
.logo-txt{font-size:28px;font-weight:700;font-style:italic;color:#fff;letter-spacing:-1px}
.brand b{color:var(--acc);font-weight:600;font-size:15px}
.nav{display:flex;flex-direction:column;gap:2px}
.nav a{display:flex;align-items:center;gap:12px;padding:10px 12px;border-radius:10px;color:#bdb8e3;cursor:pointer;font-weight:500;font-size:14px;transition:background .15s,color .15s;-webkit-tap-highlight-color:transparent}
.nav a svg{width:18px;height:18px;flex:none}
.nav a:hover{background:rgba(255,255,255,.06);color:#fff}
.nav a.act{background:rgba(255,255,255,.11);color:#fff}
.nav a.act svg{color:var(--acc)}
.nav .cnt{margin-left:auto;font-size:11.5px;font-weight:600;min-width:22px;text-align:center;padding:1px 7px;border-radius:999px;background:rgba(255,255,255,.12);color:#fff}
.nav .cnt.r{background:var(--bad)}
.nav .cnt.a{background:var(--acc)}
.nav .cnt:empty{display:none}
.nav .s{display:none}
.side .foot{margin-top:auto;padding:14px 12px 0;color:#8f89c4;font-size:12px;border-top:1px solid rgba(255,255,255,.08);line-height:1.5}
.side .foot b{color:#d9d5f5;font-weight:500;display:block}
.mtop{display:none}

/* ---------- Contenido ---------- */
main{margin-left:232px;padding:30px 36px 56px;max-width:1660px}
.head{display:flex;align-items:flex-end;justify-content:space-between;gap:12px 20px;margin-bottom:22px;flex-wrap:wrap}
h1{margin:0;font-size:24px;font-weight:700;letter-spacing:-.4px}
.sub{color:var(--ink2);margin:4px 0 0;font-size:14px;max-width:900px}
section > .sub{margin:-8px 0 18px}
.stamp{display:inline-flex;align-items:center;gap:8px;font-size:12.5px;color:var(--ink2);background:var(--card);border:1px solid var(--line);padding:6px 12px;border-radius:999px;white-space:nowrap}
.stamp i{width:7px;height:7px;border-radius:50%;background:var(--ok);box-shadow:0 0 0 3px var(--ok-soft)}
h2{font-size:16px;font-weight:600;margin:30px 0 12px;letter-spacing:-.1px}
h2 + .sub{margin:-6px 0 14px}

.kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-bottom:22px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:16px 18px;box-shadow:var(--sh);min-width:0}
.kpi .l{color:var(--ink2);font-size:13px;font-weight:500}
.kpi .v{font-size:30px;font-weight:700;margin-top:6px;letter-spacing:-.6px;line-height:1.15}
.kpi .bar{height:6px;background:var(--line2);border-radius:6px;margin-top:12px;overflow:hidden}
.kpi .bar i{display:block;height:100%;border-radius:6px}
.ok{color:var(--ok-ink)}.bad{color:var(--bad-ink)}.warn{color:var(--warn-ink)}
.mut{color:var(--mut)}
.mini{color:var(--mut);font-size:12.5px;margin-top:6px}

.filtros{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px}
input,select{height:38px;padding:0 14px;font:inherit;font-size:13.5px;background:var(--card);color:var(--ink);border:1px solid var(--line);border-radius:10px;outline:none;transition:border-color .15s,box-shadow .15s}
input{flex:1;min-width:260px;padding-left:38px;background:var(--card) url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='16' height='16' fill='none' stroke='%238f94aa' stroke-width='2' stroke-linecap='round' viewBox='0 0 24 24'%3E%3Ccircle cx='11' cy='11' r='7'/%3E%3Cpath d='m20 20-3.5-3.5'/%3E%3C/svg%3E") no-repeat 13px 50%}
select{-webkit-appearance:none;appearance:none;padding-right:34px;cursor:pointer;background:var(--card) url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' fill='none' stroke='%2351566e' stroke-width='2.2' stroke-linecap='round' viewBox='0 0 24 24'%3E%3Cpath d='m6 9 6 6 6-6'/%3E%3C/svg%3E") no-repeat right 12px center}
input:focus,select:focus{border-color:var(--acc);box-shadow:0 0 0 3px var(--acc-soft,#fff1e3)}
#cuenta{color:var(--mut);margin:4px 2px 10px;font-size:12.5px}

.wrap{background:var(--card);border:1px solid var(--line);border-radius:var(--r);overflow:auto;max-height:70vh;box-shadow:var(--sh)}
table{width:100%;border-collapse:separate;border-spacing:0;font-size:13.5px}
th{background:#fafbfd;color:var(--ink2);font-weight:600;font-size:11.5px;text-transform:uppercase;letter-spacing:.45px;text-align:left;padding:11px 14px;position:sticky;top:0;z-index:1;white-space:nowrap;cursor:pointer;user-select:none;border-bottom:1px solid var(--line)}
th:hover{color:var(--ink)}
th .fl{color:var(--acc)}
td{padding:11px 14px;border-bottom:1px solid var(--line2);white-space:nowrap}
tbody tr:last-child td{border-bottom:0}
tbody tr:hover td{background:#fafaff}
td:first-child{font-weight:500}

.chip{display:inline-flex;align-items:center;gap:6px;padding:2px 10px;border-radius:999px;font-size:12px;font-weight:600;line-height:1.6;white-space:nowrap}
.c-on{background:var(--ok-soft);color:var(--ok-ink)}
.c-off{background:var(--bad-soft);color:var(--bad-ink)}
.c-sd{background:var(--warn-soft);color:var(--warn-ink)}
.chip.c-pat{background:var(--pat-soft);color:var(--pat)}
.c-on::before,.c-off::before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor;flex:none}

.card{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:18px 20px;margin-bottom:14px;box-shadow:var(--sh);min-width:0}
.card h3{margin:0 0 14px;font-size:14.5px;font-weight:600}
.grid2{display:grid;grid-template-columns:minmax(0,3fr) minmax(0,2fr);gap:14px}
.ley{display:flex;gap:16px;font-size:12.5px;color:var(--ink2);margin-bottom:10px;flex-wrap:wrap}
.ley i{display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:6px}
.horas{display:flex;align-items:flex-end;gap:3px;height:180px;border-bottom:1px solid var(--line);margin-bottom:24px}
.horas .h{flex:1;display:flex;gap:1px;align-items:flex-end;height:100%;position:relative}
.horas .h b{flex:1;border-radius:3px 3px 0 0;min-height:1px}
.horas .h span{position:absolute;bottom:-20px;left:-4px;right:-4px;text-align:center;font-size:11px;color:var(--mut)}
.tr{display:flex;align-items:center;gap:10px;margin:8px 0;font-size:13px}
.tr .n{width:80px;color:var(--ink2);flex:none;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.tr .b{flex:1;background:var(--line2);border-radius:6px;height:16px;overflow:hidden;min-width:0}
.tr .b i{display:block;height:100%;background:var(--pat);border-radius:6px}
.tr .c{width:44px;text-align:right;font-weight:600}
.calor{display:grid;grid-template-columns:38px repeat(24,minmax(0,1fr));gap:2px;font-size:11px;color:var(--ink2)}
.calor div{height:22px;border-radius:3px;display:flex;align-items:center;justify-content:center}
.lectura{border-left:4px solid var(--acc);background:linear-gradient(90deg,#fffaf5,var(--card) 240px)}
.lectura p{margin:0 0 12px;line-height:1.6;font-size:14px;max-width:1100px;color:#2c2f45}
.lectura p b.t{display:block;color:var(--ink);margin-bottom:2px}
.lectura p:last-child{margin-bottom:0}

/* ---------- Tablet ---------- */
@media(max-width:1200px){.grid2{grid-template-columns:minmax(0,1fr)}.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}}

/* ---------- Celular ---------- */
@media(max-width:860px){
  .mtop{display:flex;position:sticky;top:0;z-index:15;background:var(--brand);height:56px;padding:0 16px;align-items:center;justify-content:space-between;color:#bdb8e3;font-size:12px}
  .mtop .brand{padding:0;align-items:center}
  .mtop .brand img{height:26px}
  .side{top:auto;width:auto;right:0;flex-direction:row;padding:6px 4px calc(6px + env(safe-area-inset-bottom));box-shadow:0 -4px 16px rgba(22,22,46,.12)}
  .side > .brand,.side .foot{display:none}
  .nav{flex-direction:row;width:100%;gap:0}
  .nav a{flex:1;flex-direction:column;gap:4px;padding:7px 2px;font-size:10.5px;font-weight:500;position:relative;border-radius:8px;min-width:0}
  .nav a svg{width:21px;height:21px}
  .nav a.act{background:none}
  .nav a.act span.s{color:#fff;font-weight:600}
  .nav .l{display:none}.nav .s{display:block;white-space:nowrap}
  .nav .cnt{position:absolute;top:1px;left:calc(50% + 5px);margin:0;font-size:10px;min-width:18px;padding:0 5px;line-height:16px}
  main{margin-left:0;padding:20px 16px calc(96px + env(safe-area-inset-bottom))}
  .head .stamp{display:none}
  h1{font-size:21px}
  .kpis{gap:10px;margin-bottom:18px}
  .kpi{padding:13px 14px}
  .kpi .v{font-size:25px}
  .kpi .l{font-size:12.5px}
  .filtros input{min-width:0;flex-basis:100%}
  .filtros select{flex:1 1 40%;min-width:0}
  .card{padding:16px}
  .calor{grid-template-columns:30px repeat(24,minmax(0,1fr));gap:1px;font-size:9.5px}
  .calor div{height:16px}
  .tr .n{width:110px!important}
  /* las tablas pasan a tarjetas */
  .wrap{max-height:none;overflow:visible;background:none;border:0;box-shadow:none;border-radius:0}
  .wrap table,.wrap tbody,.wrap tr,.wrap td{display:block;width:100%}
  .wrap thead{display:none}
  .wrap tr{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:6px 14px;margin-bottom:10px;box-shadow:var(--sh)}
  .wrap td{display:flex;justify-content:space-between;align-items:baseline;gap:14px;padding:6px 0;border:0;white-space:normal!important;min-width:0!important;text-align:right;word-break:break-word}
  .wrap td::before{content:attr(data-l);color:var(--mut);font-size:12px;text-align:left;flex:none;max-width:45%}
  .wrap td:first-child{font-weight:600;font-size:15px;text-align:left;padding:8px 0;border-bottom:1px solid var(--line2);margin-bottom:4px}
  .wrap td:first-child::before{display:none}
  .wrap td > .v{min-width:0}
  .wrap td.largo{display:block;text-align:left}
  .wrap td.largo::before{display:block;max-width:none;margin-bottom:3px}
  .wrap .chip{white-space:normal;line-height:1.35;padding:3px 10px;text-align:left}
  #tb td:nth-child(2),#tb td:nth-child(6),#tb td:nth-child(9){display:none}
  .wrap td[colspan]{justify-content:center}.wrap td[colspan]::before{display:none}
  tbody tr:hover td{background:none}
}
/* ---------- Ficha de cámara ---------- */
.lnk{color:inherit;cursor:pointer;text-decoration:underline dotted var(--mut);text-underline-offset:3px}
.lnk:hover{color:var(--brand)}
.fbus{display:flex;gap:8px;margin-bottom:8px}
.fbus input{flex:1;min-width:0;font:inherit;font-size:15px;padding:12px 14px;border:1px solid var(--line);border-radius:12px;background:var(--card)}
.fbus button{font:inherit;font-weight:600;padding:0 20px;border:0;border-radius:12px;background:var(--brand);color:#fff;cursor:pointer}
.fchips{display:flex;gap:8px;flex-wrap:wrap;margin:12px 0 16px;align-items:center}
.fchip{border:1px solid var(--line);background:var(--card);border-radius:999px;padding:6px 12px;cursor:pointer;font-size:13px;display:inline-flex;gap:7px;align-items:center}
.fchip.sel{border-color:var(--brand);box-shadow:0 0 0 2px var(--pat-soft)}
.fchip i{width:8px;height:8px;border-radius:50%;flex:none}
.fhead{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap;align-items:flex-start}
.fhead .t{font-size:19px;font-weight:700;letter-spacing:-.3px}
.fmeta{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px 18px;margin-top:14px;font-size:13.5px}
.fmeta b{display:block;font-size:11.5px;color:var(--mut);font-weight:600;text-transform:uppercase;letter-spacing:.03em;margin-bottom:2px}
.fkpis{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:12px;margin-bottom:14px}
.fkpis .kpi .v{font-size:24px}
.fdiag p{margin:0 0 6px;padding:8px 12px;border-radius:8px;background:var(--pat-soft)}
.fdiag p.r{background:var(--bad-soft)}.fdiag p.a{background:var(--warn-soft)}.fdiag p.v{background:var(--ok-soft)}
.fgrid{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.fsvg text{font-size:10px;fill:var(--mut)}
.qtop{display:grid;grid-template-columns:200px 1fr;gap:22px;align-items:center}
.qg{text-align:center}.qg .n{font-size:40px;font-weight:700;line-height:1;margin-top:-44px}.qg .t{font-weight:600;margin-top:4px}
.qk{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}.qk div{background:var(--line2);border-radius:10px;padding:10px 12px}
.qk b{display:block;font-size:19px}.qk span{font-size:12px;color:var(--ink2)}
.qt p{margin:0 0 6px;padding:8px 12px;border-radius:8px;background:var(--warn-soft)}.qt p.r{background:var(--bad-soft)}.qt p.v{background:var(--ok-soft)}.qt p.n{background:var(--line2)}
@media(max-width:860px){.qtop{grid-template-columns:1fr}.qk{grid-template-columns:repeat(2,minmax(0,1fr))}}
.fheat{display:grid;grid-template-columns:44px repeat(24,minmax(0,1fr));gap:2px;font-size:10px}
.fheat div{height:20px;border-radius:3px;display:flex;align-items:center;justify-content:center;font-weight:600}
.fheat.fbig div{height:34px;font-size:11.5px}
.fheat .l{background:none!important;color:var(--mut);justify-content:flex-start;font-weight:500;height:auto!important}
.fheat .l.c{justify-content:center;font-size:10px}
@media(max-width:860px){.fheat{grid-template-columns:30px repeat(24,minmax(0,1fr));gap:1px;font-size:8px}.fheat.fbig div{height:26px;font-size:8.5px}.fheat .l.c{font-size:7.5px}}
.ffr{display:grid;grid-template-columns:auto 1fr 26px 1fr 26px;gap:10px 10px;align-items:center;font-size:13px}
.ffr .fb{height:14px;background:var(--line2);border-radius:7px;overflow:hidden}.ffr .fb i{display:block;height:100%;border-radius:7px}
.ffr .fn{font-weight:600;text-align:right}
@media(max-width:1200px){.fkpis{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media(max-width:860px){.fgrid{grid-template-columns:1fr}.fkpis{grid-template-columns:repeat(2,minmax(0,1fr))}}
</style></head><body>

<div class="mtop"><div class="brand">__LOGO__<b>Remoto</b></div><div>Datos al __FECHA__</div></div>

<div class="side">
  <div class="brand">__LOGO__<b>Remoto</b></div>
  <nav class="nav">
    <a id="v-todas" class="act" onclick="vista('todas')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m16 10 4.6-2.3a1 1 0 0 1 1.4.9v6.8a1 1 0 0 1-1.4.9L16 14"/><rect x="2" y="6" width="14" height="12" rx="2"/></svg><span class="l">Todas las cámaras</span><span class="s">Cámaras</span></a>
    <a id="v-off" onclick="vista('off')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 2l20 20M8.5 16.4a5 5 0 0 1 7 0M5 12.9a10 10 0 0 1 5.2-2.8M19 12.9a10 10 0 0 0-2.3-1.6M2 8.8a15 15 0 0 1 4.2-2.7M22 8.8A15 15 0 0 0 10.7 5M12 20h.01"/></svg><span class="l">Offline</span><span class="s">Offline</span><span class="cnt r" id="nOff"></span></a>
    <a id="v-sd" onclick="vista('sd')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 2h9l5 5v13a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2zM9 6v3M12 6v3M15 7v2"/></svg><span class="l">Problemas de SD</span><span class="s">SD</span><span class="cnt a" id="nSd"></span></a>
    <a id="v-stats" onclick="vista('stats')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 3v18h18M8 17v-5M13 17V8M18 17v-3"/></svg><span class="l">Estadísticas</span><span class="s">Estadísticas</span></a>
    <a id="v-ficha" onclick="vista('ficha')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/></svg><span class="l">Buscar cámara</span><span class="s">Buscar</span></a>
  </nav>
  <div class="foot"><b>Datos al __FECHA__</b>Se actualiza a pedido</div>
</div>

<main>
  <div class="head">
    <div><h1 id="titulo">Todas las cámaras</h1><p class="sub" id="subtit">Estado de cada cámara por punto de venta</p></div>
    <span class="stamp"><i></i>Datos al __FECHA__</span>
  </div>

  <section id="secCam">
  <div class="kpis">
    <div class="kpi"><div class="l">Total de cámaras</div><div class="v" id="kTotal"></div></div>
    <div class="kpi"><div class="l">Online</div><div class="v ok" id="kOn"></div></div>
    <div class="kpi"><div class="l">Offline</div><div class="v bad" id="kOff"></div></div>
    <div class="kpi"><div class="l">Disponibilidad</div><div class="v" id="kPct"></div>
      <div class="bar"><i id="kBar"></i></div></div>
  </div>
  <div class="filtros">
    <input id="q" placeholder="Buscar por nombre, ID, modelo o locación...">
    <select id="fEstado"><option value="">Estado: todos</option><option value="on">Online</option><option value="off">Offline</option></select>
    <select id="fTipo"><option value="">Error: todos</option><option value="OK">Sin error</option><option value="Internet">Internet</option><option value="SD">SD</option></select>
    <select id="fModelo"><option value="">Modelo: todos</option></select>
  </div>
  <div id="cuenta"></div>
  <div class="wrap"><table><thead><tr>
    <th data-k="nombre" onclick="ordenar('nombre')">Nombre<span class="fl"></span></th>
    <th data-k="id" onclick="ordenar('id')">ID dispositivo<span class="fl"></span></th>
    <th data-k="modelo" onclick="ordenar('modelo')">Modelo<span class="fl"></span></th>
    <th data-k="locacion" onclick="ordenar('locacion')">Locación (app)<span class="fl"></span></th>
    <th data-k="online" onclick="ordenar('online')">Estado<span class="fl"></span></th>
    <th data-k="ip" onclick="ordenar('ip')">Internet<span class="fl"></span></th>
    <th data-k="corte" onclick="ordenar('corte')">Sin conexión desde<span class="fl"></span></th>
    <th data-k="dias" onclick="ordenar('dias')">Días offline<span class="fl"></span></th>
    <th data-k="ultima" onclick="ordenar('ultima')">Última actividad<span class="fl"></span></th>
    <th data-k="sd_total" onclick="ordenar('sd_total')">Memoria SD<span class="fl"></span></th>
    <th data-k="tipo" onclick="ordenar('tipo')">Error<span class="fl"></span></th>
  </tr></thead><tbody id="tb"></tbody></table></div>
  </section>

  <section id="secStats" hidden>
  <p class="sub" id="sDesde"></p>
  <div class="card lectura"><h3>Lectura de los datos</h3><div id="sAnalisis"></div></div>
  <div class="kpis">
    <div class="kpi"><div class="l">Cortes reales (10 min o más)</div><div class="v" id="sCortes"></div><div class="mini" id="sVueltas"></div></div>
    <div class="kpi"><div class="l">Tiempo típico en volver</div><div class="v" id="sMed"></div><div class="mini" id="sRap"></div></div>
    <div class="kpi"><div class="l">Cortes por horario del local</div><div class="v warn" id="sNoct"></div><div class="mini">se apaga de noche y vuelve al abrir</div></div>
    <div class="kpi"><div class="l">Cámaras con patrón repetido</div><div class="v" id="sPat"></div><div class="mini" id="sMicro"></div></div>
  </div>
  <div class="grid2">
    <div class="card"><h3>¿A qué hora se cortan y a qué hora vuelven? <span class="mut" style="font-weight:400;font-size:12.5px">(cortes de 10 min o más)</span></h3>
      <div class="ley"><span><i style="background:#dc2626"></i>Se desconecta</span><span><i style="background:#16a34a"></i>Vuelve a conectarse</span></div>
      <div id="gHoras" class="horas"></div></div>
    <div class="card"><h3>¿Cuánto tardan en volver?</h3><div id="gTramos"></div></div>
  </div>
  <div class="card"><h3>Desconexiones por día y hora</h3><div id="gCalor"></div></div>
  <h2>Sucursales con problema de internet o energía</h2>
  <p class="sub">Sucursales donde las cámaras se caen <b>todas a la vez</b> (con menos de 3 minutos de diferencia). Cuando pasa seguido, el problema es del local y no de la cámara.</p>
  <div class="wrap" style="max-height:52vh"><table><thead><tr>
    <th>Locación</th><th>Cámaras</th><th>Cortes juntos</th><th>% de coincidencia</th>
    <th>En horario de atención</th><th>De noche</th><th>Micro-cortes juntos</th><th>Ahora</th><th>Diagnóstico</th>
  </tr></thead><tbody id="sucTb"></tbody></table></div>
  <h2>Por cámara</h2>
  <div class="filtros">
    <input id="sq" placeholder="Buscar por nombre o locación...">
    <select id="sPatF"><option value="">Patrón: todos</option><option value="1">Con patrón</option><option value="off">Offline ahora</option></select>
  </div>
  <div class="wrap"><table><thead><tr>
    <th data-s="nombre">Nombre<span class="fl"></span></th>
    <th data-s="loc">Locación<span class="fl"></span></th>
    <th data-s="dias">Días offline<span class="fl"></span></th>
    <th data-s="cortes">Cortes (10 min o más)<span class="fl"></span></th>
    <th data-s="micro">Micro-cortes<span class="fl"></span></th>
    <th data-s="vueltas">Volvió sola / reconectada<span class="fl"></span></th>
    <th data-s="med">Tiempo típico en volver<span class="fl"></span></th>
    <th data-s="max">Corte más largo<span class="fl"></span></th>
    <th data-s="hora">Hora más frecuente de corte<span class="fl"></span></th>
    <th data-s="noct">Cortes nocturnos<span class="fl"></span></th>
    <th data-s="patron">Patrón detectado<span class="fl"></span></th>
  </tr></thead><tbody id="stb"></tbody></table></div>
  </section>

  <section id="secFicha" hidden>
  <div class="fbus"><input id="fq" placeholder="ID de cámara, número de local (ej. GR 4920) o nombre"><button onclick="buscarFicha()">Buscar</button></div>
  <div class="mini">También podés tocar el nombre de cualquier cámara en las tablas para abrir su ficha.</div>
  <div class="fchips" id="fchips"></div>
  <div id="ficha"></div>
  </section>

</main>

<script>
const DATA = __DATA__;
const STATS = __STATS__;
const FICHAS = __FICHAS__;
const $ = id => document.getElementById(id);
// En el celular las tablas se ven como tarjetas: cada celda lleva el nombre de su columna
function etiquetar(tb){
  const ths = [...tb.closest('table').querySelectorAll('thead th')].map(th => th.childNodes[0].textContent.trim());
  tb.querySelectorAll('tr').forEach(tr => [...tr.children].forEach((td, i) => {
    td.dataset.l = ths[i] || '';
    if (td.childNodes.length > 1) td.innerHTML = '<span class="v">' + td.innerHTML + '</span>';
    if (td.textContent.length > 60) td.classList.add('largo');
  }));
}
document.querySelectorAll('tbody').forEach(tb => new MutationObserver(() => etiquetar(tb)).observe(tb, {childList: true}));
const fmt = ms => ms ? new Date(ms).toLocaleString('es-AR', {hourCycle: 'h23'}) : '<span class="mut">—</span>';

// --- Contador de días offline (se calcula en vivo al abrir la página) ---
const FILA = {}; STATS.filas.forEach(f => FILA[f.id] = f);
function diasDesde(ms){ return ms ? (Date.now() - ms) / 86400000 : null; }
DATA.forEach(d => {
  const f = FILA[d.id] || {};
  const desde = d.online ? null : (d.corte || f.desde);
  d.dias = d.online ? null : diasDesde(desde);
  d.aprox = !d.online && !d.corte && !!f.aprox;
});
STATS.filas.forEach(f => f.dias = f.online ? null : diasDesde(f.desde));
function fmtDias(v, aprox){
  if (v === null || v === undefined) return '<span class="mut">—</span>';
  const d = Math.floor(v), h = Math.floor((v - d) * 24);
  const txt = (aprox ? '≥ ' : '') + (d ? d + ' d ' : '') + h + ' h';
  const cls = v >= 7 ? 'bad' : (v >= 2 ? 'warn' : '');
  return '<b class="' + cls + '">' + txt + '</b>';
}
function fmtMin(m){
  if (m === null || m === undefined) return '<span class="mut">—</span>';
  if (m < 60) return m + ' min';
  if (m < 1440) return (m / 60).toFixed(1).replace('.0', '') + ' h';
  return (m / 1440).toFixed(1).replace('.0', '') + ' días';
}

// --- KPIs (siempre sobre el total, no cambian con los filtros) ---
const total = DATA.length, on = DATA.filter(d => d.online).length, off = total - on;
const pct = total ? on * 100 / total : 0;
const col = pct >= 95 ? 'ok' : (pct >= 90 ? 'warn' : 'bad');
const colHex = pct >= 95 ? '#16a34a' : (pct >= 90 ? '#d97706' : '#dc2626');
$('kTotal').textContent = total;
$('kOn').textContent = on;
$('kOff').textContent = off;
$('kPct').textContent = pct.toFixed(1) + '%';
$('kPct').className = 'v ' + col;
$('kBar').style.width = pct + '%';
$('kBar').style.background = colHex;

// --- Filtros ---
[...new Set(DATA.map(d => d.modelo))].sort().forEach(m => {
  const o = document.createElement('option'); o.value = m; o.textContent = m; $('fModelo').appendChild(o);
});
// Orden por defecto: offline primero, cortes más recientes arriba
DATA.sort((a, b) => (a.online - b.online) || ((b.corte || b.ultima || 0) - (a.corte || a.ultima || 0)));

// --- Orden por columna (1er click A-Z, 2do click Z-A, 3er click vuelve al orden original) ---
let sortK = null, sortD = 1;
function ordenar(k){
  if (sortK !== k) { sortK = k; sortD = 1; }
  else if (sortD === 1) { sortD = -1; }
  else { sortK = null; sortD = 1; }
  pintar();
}
function vacio(v){ return v === null || v === undefined || v === ''; }
function cmp(a, b){
  const x = a[sortK], y = b[sortK];
  if (vacio(x) && vacio(y)) return 0;
  if (vacio(x)) return 1;     // los vacíos siempre al final
  if (vacio(y)) return -1;
  if (typeof x === 'string') return x.localeCompare(y, 'es', {numeric: true, sensitivity: 'base'}) * sortD;
  return (Number(x) - Number(y)) * sortD;
}

const VISTAS = {
  todas: ['Todas las cámaras', 'Estado de cada cámara por punto de venta'],
  off:   ['Cámaras offline', 'Cámaras sin conexión en este momento'],
  sd:    ['Problemas de SD', 'Cámaras con la tarjeta de memoria faltante, llena o dañada'],
  stats: ['Estadísticas de conexión', 'Cortes, horarios y patrones de cada cámara y sucursal'],
  ficha: ['Buscar cámara', 'Toda la información de una cámara: cortes, horarios, memoria y diagnóstico'],
};
$('nOff').textContent = DATA.filter(d => !d.online).length || '';
$('nSd').textContent = DATA.filter(d => d.tipo === 'SD').length || '';
function marcar(n){
  ['todas','off','sd','stats','ficha'].forEach(x => $('v-' + x).classList.toggle('act', x === n));
}
function vista(n){
  if (!VISTAS[n]) n = 'todas';
  $('titulo').textContent = VISTAS[n][0];
  $('subtit').textContent = VISTAS[n][1];
  try { history.replaceState(null, '', n === 'todas' ? location.pathname : '#' + n); } catch (e) {}
  window.scrollTo(0, 0);
  $('secStats').hidden = n !== 'stats';
  $('secFicha').hidden = n !== 'ficha';
  $('secCam').hidden = n === 'stats' || n === 'ficha';
  if (n === 'stats' || n === 'ficha') { marcar(n); if (n === 'ficha') setTimeout(() => $('fq').focus(), 0); return; }
  $('q').value = ''; $('fModelo').value = '';
  $('fEstado').value = (n === 'off') ? 'off' : '';
  $('fTipo').value = (n === 'sd') ? 'SD' : '';
  marcar(n); pintar();
}

function pintar(){
  const t = $('q').value.toLowerCase(), e = $('fEstado').value, ti = $('fTipo').value, mo = $('fModelo').value;
  const r = DATA.filter(d =>
    (d.nombre+' '+d.id+' '+d.modelo+' '+d.locacion).toLowerCase().includes(t) &&
    (!e || (e === 'on') === d.online) && (!ti || d.tipo === ti) && (!mo || d.modelo === mo));
  if (sortK) r.sort(cmp);
  document.querySelectorAll('th[data-k]').forEach(th => {
    th.querySelector('.fl').textContent = th.dataset.k === sortK ? (sortD === 1 ? ' ▲' : ' ▼') : '';
  });
  $('cuenta').textContent = r.length + ' de ' + DATA.length + ' cámaras';
  $('tb').innerHTML = r.map(d => {
    const estado = d.online ? '<span class="chip c-on">Online</span>' : '<span class="chip c-off">Offline</span>';
    const internet = d.online ? 'Conectada' + (d.ip ? ' <span class="mut">(' + d.ip + ')</span>' : '') : '<span class="bad">Sin conexión</span>';
    const corte = d.online ? '<span class="mut">—</span>' : (d.corte ? fmt(d.corte) : '<span class="mut">sin dato en historial</span>');
    const sd = d.sd_total ? d.sd_total + ' GB (' + d.sd_pct + '% usado)' : '<span class="mut">sin dato</span>';
    const err = d.tipo === 'OK' ? '<span class="chip c-on">OK</span>'
      : '<span class="chip ' + (d.tipo === 'SD' ? 'c-sd' : 'c-off') + '">' + d.tipo + ': ' + d.detalle + '</span>';
    return `<tr><td><a class="lnk" onclick="abrirFicha('${d.id}')">${d.nombre}</a></td><td>${d.id}</td><td>${d.modelo}</td><td>${d.locacion}</td>
      <td>${estado}</td><td>${internet}</td><td>${corte}</td><td>${fmtDias(d.dias, d.aprox)}</td><td>${fmt(d.ultima)}</td><td>${sd}</td><td>${err}</td></tr>`;
  }).join('');
}
['q','fEstado','fTipo','fModelo'].forEach(id => $(id).addEventListener('input', () => { marcar(null); pintar(); }));
pintar();

// ================= Estadísticas =================
const DIAS_SEM = ['Lun','Mar','Mié','Jue','Vie','Sáb','Dom'];
$('sDesde').textContent = STATS.hist_desde
  ? 'Historial acumulado desde el ' + new Date(STATS.hist_desde).toLocaleDateString('es-AR') + '. Cuantos más días pasen, más confiables son los números.'
  : 'Todavía no hay historial: se empieza a juntar en la próxima actualización.';
$('sAnalisis').innerHTML = (STATS.analisis || []).map(([t, x]) => `<p><b class="t">${t}</b>${x}</p>`).join('');
$('sucTb').innerHTML = (STATS.sucursales || []).map(s => `<tr><td>${s.loc}</td><td>${s.camaras}</td>
  <td><b>${s.juntos}</b> <span class="mut">de ${s.eventos}</span></td><td>${s.pct}%</td>
  <td>${s.dia || '<span class="mut">0</span>'}</td><td>${s.noche || '<span class="mut">0</span>'}</td><td>${s.micro || '<span class="mut">0</span>'}</td>
  <td>${s.ahora_off ? '<span class="chip c-off">Todas offline</span>' : '<span class="chip c-on">Online</span>'}</td>
  <td><span class="chip ${s.diag.startsWith('Internet') ? 'c-off' : (s.diag.startsWith('Todas') ? 'c-sd' : 'c-pat')}">${s.diag}</span></td></tr>`).join('')
  || '<tr><td colspan="9" class="mut">Sin sucursales con cortes simultáneos repetidos.</td></tr>';
$('sCortes').textContent = STATS.total_cortes;
$('sVueltas').textContent = STATS.total_vueltas + ' volvieron a conectarse';
$('sMed').innerHTML = fmtMin(STATS.mediana);
$('sRap').textContent = STATS.pct_rapidas === null ? '' : STATS.pct_rapidas + '% vuelve en menos de 1 hora';
$('sNoct').textContent = STATS.nocturnos;
$('sPat').textContent = STATS.cam_patron;
$('sMicro').textContent = STATS.micro + ' micro-cortes (< 10 min)';

(function(){
  const mx = Math.max(1, ...STATS.hora_off, ...STATS.hora_on);
  $('gHoras').innerHTML = STATS.hora_off.map((v, h) =>
    `<div class="h" title="${String(h).padStart(2,'0')} h: ${v} cortes, ${STATS.hora_on[h]} vueltas">` +
    `<b style="height:${v*100/mx}%;background:#dc2626"></b><b style="height:${STATS.hora_on[h]*100/mx}%;background:#16a34a"></b>` +
    `<span>${h % 3 === 0 ? String(h).padStart(2,'0') : ''}</span></div>`).join('');
  const mt = Math.max(1, ...STATS.tramos.map(t => t[1]));
  $('gTramos').innerHTML = STATS.tramos.map(([n, v]) =>
    `<div class="tr"><span class="n">${n}</span><span class="b"><i style="width:${v*100/mt}%"></i></span><span class="c">${v}</span></div>`).join('');
  const mc = Math.max(1, ...STATS.calor.flat());
  let html = '<div></div>' + [...Array(24).keys()].map(h => `<div>${h % 3 === 0 ? String(h).padStart(2,'0') : ''}</div>`).join('');
  STATS.calor.forEach((fila, i) => {
    html += `<div>${DIAS_SEM[i]}</div>` + fila.map((v, h) =>
      `<div title="${DIAS_SEM[i]} ${String(h).padStart(2,'0')} h: ${v} cortes" style="background:rgba(211,47,47,${v ? 0.08 + 0.92 * v / mc : 0.03})"></div>`).join('');
  });
  $('gCalor').innerHTML = '<div class="calor">' + html + '</div>';
})();

let sK = 'cortes', sD = -1;
document.querySelectorAll('th[data-s]').forEach(th => th.addEventListener('click', () => {
  const k = th.dataset.s;
  if (sK !== k) { sK = k; sD = -1; } else sD = -sD;
  pintarStats();
}));
function pintarStats(){
  const t = $('sq').value.toLowerCase(), p = $('sPatF').value;
  const r = STATS.filas.filter(f => (f.nombre + ' ' + f.loc).toLowerCase().includes(t) &&
    (!p || (p === '1' ? f.patron : !f.online)));
  r.sort((a, b) => {
    const x = a[sK], y = b[sK];
    if (vacio(x) && vacio(y)) return 0; if (vacio(x)) return 1; if (vacio(y)) return -1;
    return (typeof x === 'string' ? x.localeCompare(y, 'es', {numeric: true}) : x - y) * sD;
  });
  document.querySelectorAll('th[data-s]').forEach(th => th.querySelector('.fl').textContent = th.dataset.s === sK ? (sD === 1 ? ' ▲' : ' ▼') : '');
  $('stb').innerHTML = r.map(f => `<tr><td><a class="lnk" onclick="abrirFicha('${f.id}')">${f.nombre}</a></td><td>${f.loc}</td><td>${fmtDias(f.dias, f.aprox)}</td>
    <td>${f.cortes}</td><td>${f.micro || '<span class="mut">0</span>'}</td><td>${f.vueltas}</td><td>${fmtMin(f.med)}</td><td>${fmtMin(f.max)}</td>
    <td>${f.hora === null ? '<span class="mut">—</span>' : String(f.hora).padStart(2,'0') + ' h <span class="mut">(' + f.hora_pct + '%)</span>'}</td>
    <td>${f.noct || '<span class="mut">0</span>'}</td>
    <td>${f.patron ? '<span class="chip c-pat">' + f.patron + '</span>' : '<span class="mut">—</span>'}</td></tr>`).join('');
}
['sq','sPatF'].forEach(id => $(id).addEventListener('input', pintarStats));
pintarStats();

// ================= Buscar cámara (ficha) =================
const MIN = 60000, HR = 3600000, DIA = 86400000, GEN = STATS.generado;
const TZ = 'America/Argentina/Buenos_Aires';
const POR_ID = {}; DATA.forEach(d => POR_ID[d.id] = d);
const fF = (t, o) => new Date(t).toLocaleString('es-AR', Object.assign({timeZone: TZ, day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23'}, o || {})).replace(',', '');
const fD = t => new Date(t).toLocaleDateString('es-AR', {timeZone: TZ, day: '2-digit', month: '2-digit'});
const horaAR = t => (new Date(t - 3 * HR)).getUTCHours();
const durF = m => m < 60 ? Math.max(0, Math.round(m)) + ' min' : m < 1440 ? (m / 60).toFixed(1).replace('.0', '') + ' h' : (m / 1440).toFixed(1).replace('.0', '') + ' días';
const NOCHE = [19,20,21,22,23,0,1,2,3], MANANA = [6,7,8,9,10,11,12];
const esNoct = (a, b) => b && NOCHE.includes(horaAR(a)) && MANANA.includes(horaAR(b)) && (b - a) >= 4 * HR && (b - a) <= 18 * HR;

function eventosDe(id){
  const f = FICHAS.c[id]; if (!f) return [];
  return f.ev.map(([m, e]) => [(FICHAS.base + m) * MIN, e]);
}
function episodiosDe(ev, d){
  const eps = []; let ini = null;
  for (const [t, e] of ev) {
    if (e === 2 && ini === null) ini = t;
    else if (e === 1 && ini !== null) { eps.push([ini, t]); ini = null; }
  }
  if (ini !== null) eps.push([ini, null]);
  // Offline ahora sin evento de corte en la ventana: cortada desde antes
  if (d && !d.online && !(eps.length && eps[eps.length - 1][1] === null))
    eps.push([d.corte || (FICHAS.base * MIN), null]);
  return eps;
}

function normal(s){ return s.toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[-_.]/g, ' ').replace(/ +/g, ' ').trim(); }
function buscarFicha(){
  const raw = $('fq').value.trim(), q = normal(raw);
  $('fchips').innerHTML = ''; $('ficha').innerHTML = '';
  if (!q) return;
  let m = DATA.filter(d => d.id.toLowerCase() === raw.toLowerCase());
  if (!m.length) {
    // Si la búsqueda tiene un número (ej. "GR 4920"), ese número tiene que estar entero, no como parte de otro
    const nums = q.match(/[0-9]+/g) || [], txt = q.replace(/[0-9]+/g, ' ').split(' ').filter(w => w.length > 1 && w !== 'gr');
    m = DATA.filter(d => {
      const h = normal(d.locacion + ' ' + d.nombre + ' ' + d.id);
      return nums.every(n => new RegExp('(^|[^0-9])' + n + '(?![0-9])').test(h)) && txt.every(w => h.includes(w));
    });
  }
  if (!m.length) { $('ficha').innerHTML = '<div class="card mut">No encontré ninguna cámara con "' + raw.replace(/</g, '&lt;') + '".</div>'; return; }
  m.sort((a, b) => a.locacion.localeCompare(b.locacion, 'es', {numeric: true}) || a.nombre.localeCompare(b.nombre, 'es'));
  const locs = new Set(m.map(d => d.locacion.trim()));
  if (m.length > 1) {
    const tit = locs.size === 1 ? m.length + ' cámaras en ' + [...locs][0] + ':' : m.length + ' cámaras encontradas:';
    $('fchips').innerHTML = '<span class="mut">' + tit + '</span>' + m.slice(0, 40).map(d =>
      `<span class="fchip" data-id="${d.id}"><i style="background:${d.online ? 'var(--ok)' : 'var(--bad)'}"></i>${locs.size > 1 ? '<span class="mut">' + d.locacion + ' ·</span> ' : ''}${d.nombre}</span>`).join('')
      + (m.length > 40 ? '<span class="mut">… y ' + (m.length - 40) + ' más, afiná la búsqueda</span>' : '');
    $('fchips').querySelectorAll('.fchip').forEach(ch => ch.onclick = () => mostrarFicha(ch.dataset.id));
  }
  mostrarFicha((m.find(d => !d.online) || m[0]).id);   // primero una offline, si hay
}
function abrirFicha(id){
  const d = POR_ID[id]; if (!d) return;
  vista('ficha'); $('fq').value = d.locacion.trim(); buscarFicha(); mostrarFicha(id);
}
$('fq').addEventListener('keydown', e => { if (e.key === 'Enter') buscarFicha(); });

function mostrarFicha(id){
  const d = POR_ID[id], st = FILA[id] || {}, f = FICHAS.c[id] || {ev: [], sd: []};
  $('fchips').querySelectorAll('.fchip').forEach(ch => ch.classList.toggle('sel', ch.dataset.id === id));
  const ev = eventosDe(id), eps = episodiosDe(ev, d), d30 = GEN - 30 * DIA;
  const e30 = eps.filter(([a, b]) => (b || GEN) > d30);
  const largo = ([a, b]) => ((b || GEN) - a) >= 10 * MIN;
  const reales = e30.filter(largo), micro = e30.length - reales.length;
  const offMin = e30.reduce((s, [a, b]) => s + ((b || GEN) - Math.max(a, d30)) / MIN, 0);
  const cubre = Math.min(30 * 1440, f.desde ? (GEN - Math.max(f.desde, d30)) / MIN : 30 * 1440);
  const disp = cubre > 0 ? Math.max(0, 100 - offMin / cubre * 100) : null;
  const cerr = reales.filter(e => e[1]).map(([a, b]) => (b - a) / MIN).sort((x, y) => x - y);
  const med = cerr.length ? cerr[Math.floor(cerr.length / 2)] : null;
  const hOff = Array(24).fill(0), hOn = Array(24).fill(0);
  reales.forEach(([a, b]) => { if (a >= d30) hOff[horaAR(a)]++; if (b) hOn[horaAR(b)]++; });
  const noct = reales.filter(([a, b]) => esNoct(a, b)).length;
  const ult = eps[eps.length - 1];
  const onDesde = d.online ? (ult && ult[1]) : null;
  const offDesde = d.online ? null : (ult ? ult[0] : d.corte);
  const sd = f.sd || [];

  const diag = [];
  if (!d.online) {
    const m = (GEN - offDesde) / MIN;
    diag.push(['r', `Está <b>offline hace ${durF(m)}</b>` + (med ? `; sus cortes suelen durar ${durF(med)}` : '') + (m > 1440 ? '. <b>No volvió sola</b>: hay que contactar al local.' : '.')]);
  }
  if (reales.length >= 3 && noct / reales.length >= .5) diag.push(['a', `${noct} de ${reales.length} cortes empiezan de noche y vuelven a la mañana: parece que <b>cortan la luz o el internet al cerrar el local</b>.`]);
  if (micro >= 8) diag.push(['a', `Tuvo <b>${micro} micro-cortes</b> (menos de 10 min) en 30 días: señal de <b>wifi o internet inestable</b>.`]);
  if (st.patron && !/noche|Micro/.test(st.patron)) diag.push(['a', 'Patrón detectado en todo el historial: <b>' + st.patron + '</b>.']);
  if (d.tipo === 'SD') diag.push(['r', '<b>' + d.detalle + '</b>' + (/llena/i.test(d.detalle) ? ': no está grabando lo nuevo, hay que formatearla o cambiarla.' : '.')]);
  else if (sd.length >= 4 && d.sd_pct >= 80) {
    const a = sd[Math.max(0, sd.length - 8)], b = sd[sd.length - 1], ritmo = (b[1] - a[1]) / Math.max(1, (b[0] - a[0]) / DIA);
    if (ritmo > 0.3) diag.push(['a', `La SD está al ${d.sd_pct}% y sube ~${ritmo.toFixed(1)}% por día: se llenaría en unos ${Math.ceil((98 - d.sd_pct) / ritmo)} días.`]);
  }
  if (!diag.length) diag.push(['v', d.online ? 'Sin problemas a la vista en los últimos 30 días.' : 'Sin más datos.']);

  const col = d.online ? 'c-on' : 'c-off';
  $('ficha').innerHTML = `
  <div class="card"><div class="fhead"><div><div class="t">${d.nombre}</div><div class="mut">${d.locacion} · ${d.modelo}</div></div>
    <span class="chip ${col}" style="font-size:13px;padding:4px 12px">${d.online ? 'Online' : 'Offline'}</span></div>
    <div class="fmeta">
      <div><b>ID de cámara</b>${d.id}</div>
      <div><b>${d.online ? 'Online desde' : 'Sin conexión desde'}</b>${d.online ? (onDesde ? fF(onDesde) : '<span class="mut">más de 30 días</span>') : (offDesde ? fF(offDesde) : '<span class="mut">sin dato</span>')}</div>
      <div><b>Memoria SD</b>${d.sd_total ? d.sd_pct + '% de ' + d.sd_total + ' GB' : '<span class="mut">sin dato</span>'}${d.tipo === 'SD' ? ' · <span class="bad">' + d.detalle + '</span>' : ''}</div>
      <div><b>Última actividad</b>${d.ultima ? fF(d.ultima) : '—'}</div>
      <div><b>Historial desde</b>${f.desde ? fD(f.desde) : '—'}</div>
    </div></div>
  <div class="fkpis">
    <div class="kpi"><div class="l">Cortes (30 días)</div><div class="v">${reales.length}</div><div class="mini">de 10 min o más</div></div>
    <div class="kpi"><div class="l">Micro-cortes</div><div class="v">${micro}</div><div class="mini">menos de 10 min</div></div>
    <div class="kpi"><div class="l">Tiempo online</div><div class="v ${disp === null ? '' : disp >= 95 ? 'ok' : disp >= 80 ? 'warn' : 'bad'}">${disp === null ? '—' : disp.toFixed(1) + '%'}</div><div class="mini">últimos 30 días</div></div>
    <div class="kpi"><div class="l">Tiempo offline</div><div class="v">${durF(offMin)}</div><div class="mini">en total</div></div>
    <div class="kpi"><div class="l">Corte típico</div><div class="v">${med === null ? '—' : durF(med)}</div><div class="mini">duración mediana</div></div>
    <div class="kpi"><div class="l">Volvió sola</div><div class="v">${cerr.length}</div><div class="mini">veces</div></div>
  </div>
  <div class="card fdiag"><h3>Diagnóstico</h3>${diag.map(([c, t]) => '<p class="' + c + '">' + t + '</p>').join('')}</div>
  ${calidadInternet(id, d, f)}
  <div class="card"><h3>Línea de tiempo · últimos 30 días</h3>
    <div class="ley"><span><i style="background:#16a34a"></i>Online</span><span><i style="background:#dc2626"></i>Offline</span><span><i style="background:#e6e7ef"></i>Sin datos</span><span class="mut">cada fila es un día, de 0 a 24 h</span></div>
    ${lineaTiempo(eps, f.desde)}</div>
  <div class="card"><h3>¿En qué horario suele estar offline?</h3>
    <div class="mini" style="margin:-8px 0 12px">% del tiempo que estuvo <b>sin conexión</b> en cada hora · últimos 30 días</div>
    ${mapaOffline(eps, f.desde)}</div>
  <div class="card"><h3>Memoria SD</h3>${graficoSD(sd)}</div>
  <div class="card"><h3>Últimos cortes</h3><div class="wrap" style="max-height:none"><table><thead><tr><th>Se cortó</th><th>Volvió</th><th>Duró</th><th>Tipo</th></tr></thead><tbody>
    ${eps.slice(-15).reverse().map(([a, b]) => { const m = ((b || GEN) - a) / MIN;
      return `<tr><td>${fF(a)}</td><td>${b ? fF(b) : '<b class="bad">sigue offline</b>'}</td><td>${durF(m)}</td><td class="mut">${m < 10 ? 'Micro-corte' : esNoct(a, b) ? 'Noche (cierre del local)' : 'Corte'}</td></tr>`; }).join('')
      || '<tr><td colspan="4" class="mut">Sin cortes registrados en los últimos 31 días.</td></tr>'}
  </tbody></table></div></div>`;
}

function lineaTiempo(eps, desde){
  const W = 1000, rh = 10, gap = 4, n = 30, x0 = 44, ancho = W - x0;
  const hoy = Math.floor((GEN - 3 * HR) / DIA) * DIA + 3 * HR;       // 00:00 de hoy (hora argentina)
  let s = `<svg class="fsvg" viewBox="0 0 ${W} ${n * (rh + gap) + 16}" width="100%">`;
  for (let i = 0; i < n; i++) {
    const a = hoy - (n - 1 - i) * DIA, b = a + DIA, y = i * (rh + gap), X = t => x0 + (t - a) / DIA * ancho;
    s += `<text x="0" y="${y + 9}">${fD(a)}</text><rect x="${x0}" y="${y}" width="${ancho}" height="${rh}" rx="2" fill="#16a34a" opacity=".85"/>`;
    if (desde && desde > a) s += `<rect x="${x0}" y="${y}" width="${(Math.min(desde, b) - a) / DIA * ancho}" height="${rh}" fill="#e6e7ef"/>`;
    eps.forEach(([p, q]) => { const s1 = Math.max(p, a, desde || 0), e1 = Math.min(q || GEN, b, GEN);
      if (e1 > s1) s += `<rect x="${X(s1)}" y="${y}" width="${Math.max(1.5, (e1 - s1) / DIA * ancho)}" height="${rh}" fill="#dc2626"><title>${fF(p)} → ${q ? fF(q) : 'sigue'}</title></rect>`; });
    if (b > GEN) s += `<rect x="${X(GEN)}" y="${y}" width="${(b - GEN) / DIA * ancho}" height="${rh}" fill="#f0f1f6"/>`;
  }
  const yb = n * (rh + gap) + 11;
  [0, 6, 12, 18, 24].forEach(h => s += `<text x="${x0 + h / 24 * ancho - (h === 24 ? 16 : 0)}" y="${yb}">${String(h).padStart(2, '0')} h</text>`);
  return s + '</svg>';
}
function barrasHora(a, b){
  // Franjas del día: más fácil de leer que 24 barritas
  const FR = [['Madrugada', '0 a 6 h', 0], ['Mañana', '6 a 12 h', 6], ['Tarde', '12 a 18 h', 12], ['Noche', '18 a 24 h', 18]];
  const suma = (v, i) => v.slice(i, i + 6).reduce((x, y) => x + y, 0);
  const fo = FR.map(f => suma(a, f[2])), fv = FR.map(f => suma(b, f[2]));
  const to = fo.reduce((x, y) => x + y, 0), tv = fv.reduce((x, y) => x + y, 0);
  if (!to && !tv) return '<div class="mut">Sin cortes de 10 min o más en los últimos 30 días.</div>';
  const mx = Math.max(1, ...fo, ...fv);
  const top = (v, t) => { const i = v.indexOf(Math.max(...v)); return t ? FR[i][0].toLowerCase() + ' (' + FR[i][1] + ')' : null; };
  const hTop = v => { const m = Math.max(...v); return m ? v.indexOf(m) : null; };
  let frase = to ? `Se corta más seguido a la <b>${top(fo, to)}</b>` : 'Sin cortes';
  frase += tv ? ` y vuelve más seguido a la <b>${top(fv, tv)}</b>.` : '.';
  const ho = hTop(a), hv = hTop(b);
  const det = [ho !== null ? `hora con más cortes: <b>${String(ho).padStart(2, '0')} h</b> (${a[ho]} de ${to})` : '',
               hv !== null ? `hora con más vueltas: <b>${String(hv).padStart(2, '0')} h</b> (${b[hv]} de ${tv})` : ''].filter(Boolean).join(' · ');
  const barra = (v, c) => `<span class="fb"><i style="width:${v * 100 / mx}%;background:${c}"></i></span><span class="fn">${v}</span>`;
  return `<p style="margin:0 0 4px;font-size:14px">${frase}</p><div class="mini" style="margin:0 0 14px">${det}</div>
    <div class="ffr"><span></span><span class="mut">Se cortó</span><span></span><span class="mut">Volvió</span><span></span>
    ${FR.map((f, i) => `<span><b>${f[0]}</b><br><span class="mut">${f[1]}</span></span>${barra(fo[i], '#dc2626')}${barra(fv[i], '#16a34a')}`).join('')}</div>`;
}

// ================= Calidad de internet (desde el historial de conexión) =================
// Ningún modelo reporta la señal wifi a Tuya: se mide con los cortes y micro-cortes registrados.
function metricasRed(id, d){
  const f = FICHAS.c[id];
  if (!f || !f.desde) return null;
  const hoy0 = Math.floor((GEN - 3 * HR) / DIA) * DIA + 3 * HR, ini = hoy0 - 13 * DIA;
  if (GEN - Math.max(f.desde, ini) < 2 * DIA) return null;                 // menos de 2 días de datos
  const eps = episodiosDe(eventosDe(id), d);
  const dias = [...Array(14)].map((_, i) => ({a: ini + i * DIA, m: 0, h: 0, ok: ini + (i + 1) * DIA > f.desde}));
  const hMicro = Array(24).fill(0);
  let largos = 0, offMs = 0;
  eps.forEach(([p, q]) => {
    const fin = q || GEN, dur = fin - p;
    if (fin <= ini) return;
    if (dur < 10 * MIN && p >= ini) { const k = Math.floor((p - ini) / DIA); if (dias[k]) dias[k].m++; hMicro[horaAR(p)]++; }
    if (dur >= HR && p >= ini) largos++;
    dias.forEach(x => { const a = Math.max(p, x.a), b = Math.min(fin, x.a + DIA, GEN); if (b > a) { x.h += (b - a) / HR; offMs += b - a; } });
  });
  const cubre = GEN - Math.max(f.desde, ini), nd = cubre / DIA;
  const micro = dias.reduce((a, x) => a + x.m, 0), mPD = micro / nd, on = Math.max(0, 100 - offMs / cubre * 100);
  const s1 = dias.slice(0, 7).reduce((a, x) => a + x.m, 0), s2 = dias.slice(7).reduce((a, x) => a + x.m, 0);
  const score = Math.max(0, Math.min(100, Math.round(100 - mPD * 4 - largos / nd * 14 * 3 - (100 - on) * 1.5)));
  return {dias, hMicro, largos, mPD, on, s1, s2, score, micro};
}
let FLOTA_RED = null;
function flotaRed(){
  if (FLOTA_RED) return FLOTA_RED;
  const ms = DATA.map(x => metricasRed(x.id, x)).filter(Boolean);
  const med = v => { const o = v.slice().sort((a, b) => a - b); return o.length ? o[Math.floor(o.length / 2)] : 0; };
  return FLOTA_RED = {n: ms.length, score: med(ms.map(m => m.score)), mPD: ms.reduce((a, m) => a + m.mPD, 0) / Math.max(1, ms.length)};
}
function calidadInternet(id, d, f){
  const m = metricasRed(id, d);
  const tit = '<h3>Calidad de internet</h3><div class="mini" style="margin:-6px 0 14px">últimos 14 días · medida con los cortes y micro-cortes de la cámara, comparada con el resto de la flota</div>';
  if (!m) {
    const apto = !!(f && f.ev && f.ev.length) || d.sd_total != null;
    return '<div class="card qt">' + tit + (apto
      ? '<p class="n">Todavía no hay suficientes días de historial para esta cámara. Se completa sola con las próximas actualizaciones.</p>'
      : '<p class="n">El modelo <b>' + d.modelo + '</b> no es apto para medir la calidad de internet: no reporta su historial de conexión.</p>') + '</div>';
  }
  const fl = flotaRed();
  const col = m.score >= 80 ? 'var(--ok)' : m.score >= 55 ? 'var(--warn)' : 'var(--bad)', txt = m.score >= 80 ? 'Estable' : m.score >= 55 ? 'Inestable' : 'Mala';
  const ang = m.score / 100 * Math.PI;
  const gauge = `<svg viewBox="0 0 200 110" width="190"><path d="M15 100 A85 85 0 0 1 185 100" fill="none" stroke="#f0f1f6" stroke-width="16" stroke-linecap="round"/>`
    + (m.score > 0 ? `<path d="M15 100 A85 85 0 0 1 ${(100 - 85 * Math.cos(ang)).toFixed(1)} ${(100 - 85 * Math.sin(ang)).toFixed(1)}" fill="none" stroke="${col}" stroke-width="16" stroke-linecap="round"/>` : '') + '</svg>';
  const poco = m.s1 + m.s2 < 4 || Math.max(m.s1, m.s2) < 7;
  const tend = poco ? 0 : Math.round((m.s2 - m.s1) / Math.max(1, m.s1) * 100);
  const tendTxt = poco ? '<span class="mut">sin cambios</span>' : tend > 15 ? `<span class="bad">▲ peor ${tend}%</span>` : tend < -15 ? `<span class="ok">▼ mejor ${-tend}%</span>` : '<span class="mut">pareja</span>';

  // Tendencias y lógica de horario, en texto corto
  const t = [], hh = h => String(h).padStart(2, '0');
  const p1 = m.s1 / 7, p2 = m.s2 / 7;
  if (!poco && tend > 15) t.push(['r', `Los micro-cortes <b>van en aumento</b>: de ${p1.toFixed(1)} a ${p2.toFixed(1)} por día (última semana vs la anterior). La conexión está empeorando.`]);
  else if (!poco && tend < -15) t.push(['v', `Los micro-cortes <b>van bajando</b>: de ${p1.toFixed(1)} a ${p2.toFixed(1)} por día. La conexión está mejorando.`]);
  else if (m.micro) t.push(['n', `Los micro-cortes se mantienen parejos (~${m.mPD.toFixed(1)} por día).`]);
  // Racha: desde qué día cambió
  const conDato = m.dias.filter(x => x.ok);
  const salto = conDato.findIndex((x, i) => i >= 2 && x.m >= 3 && conDato.slice(i).every(y => y.m >= 2));
  if (salto > 0 && tend > 15) t.push(['a', `El cambio arrancó el <b>${fD(conDato[salto].a)}</b>: desde ese día tiene micro-cortes todos los días. Conviene preguntar al local si tocaron el router o movieron la cámara.`]);
  // Horario de los micro-cortes
  if (m.micro >= 6) {
    const fr = [['la madrugada (0 a 6 h)', 0], ['la mañana (6 a 12 h)', 6], ['la tarde (12 a 18 h)', 12], ['la noche (18 a 24 h)', 18]].map(([n, h]) => [n, m.hMicro.slice(h, h + 6).reduce((a, b) => a + b, 0), h]);
    fr.sort((a, b) => b[1] - a[1]);
    const bh = m.hMicro.slice(fr[0][2], fr[0][2] + 6), pico = fr[0][2] + bh.indexOf(Math.max(...bh));
    if (fr[0][1] / m.micro >= .45) t.push(['a', `Los micro-cortes se concentran a <b>${fr[0][0]}</b> (${Math.round(fr[0][1] * 100 / m.micro)}%), sobre todo cerca de las <b>${hh(pico)} h</b>: puede ser la hora de más uso del wifi del local o algo que se enciende a esa hora.`]);
    else t.push(['n', 'Los micro-cortes no siguen un horario fijo: pasan a cualquier hora.']);
  }
  if (fl.mPD > 0 && m.mPD > fl.mPD * 2 && m.mPD >= 2) t.push(['r', `Tiene <b>${(m.mPD / fl.mPD).toFixed(1)} veces más micro-cortes</b> que el promedio de la flota: probable wifi débil o router que se reinicia.`]);
  if (m.largos >= 3) t.push(['a', `Tuvo <b>${m.largos} cortes de más de 1 hora</b>: eso suele ser luz o internet del local caído, no la señal.`]);
  else if (m.micro && m.largos <= 1) t.push(['v', 'Casi no tiene cortes largos: la luz del local no parece ser el problema.']);
  if (!t.length) t.push(['v', 'Conexión estable: sin micro-cortes ni cortes largos en los últimos 14 días.']);
  if (m.on < 50) t.splice(0, t.length, ['r', `Estuvo <b>offline el ${Math.round(100 - m.on)}%</b> de estos 14 días${d.online ? '' : ' y sigue sin conexión'}: con tan poco tiempo online no se puede medir la calidad del internet. Primero hay que lograr que vuelva a conectarse.`]);

  // Gráfico día por día
  const W = 1000, H = 150, x0 = 8, bw = (W - x0) / 14, mx = Math.max(4, ...m.dias.map(x => x.m)), mh = Math.max(6, ...m.dias.map(x => x.h));
  let g = `<svg class="fsvg" viewBox="0 0 ${W} ${H + 22}" width="100%">`;
  m.dias.forEach((x, i) => {
    const X = x0 + i * bw;
    if (!x.ok) { g += `<rect x="${X + bw * .1}" y="${H - 6}" width="${bw * .8}" height="6" rx="3" fill="#e6e7ef"/>`; }
    else {
      const a = x.m / mx * (H - 20), b = Math.min(24, x.h) / mh * (H - 20), hs = x.h >= 1 ? Math.round(x.h) + 'h' : x.h > 0.05 ? Math.round(x.h * 60) + 'm' : '';
      if (x.m) g += `<rect x="${X + bw * .12}" y="${H - a}" width="${bw * .36}" height="${a}" rx="3" fill="#f59e0b"><title>${fD(x.a)}: ${x.m} micro-cortes</title></rect><text x="${X + bw * .3}" y="${H - a - 4}" text-anchor="middle" style="fill:#b45309;font-weight:600">${x.m}</text>`;
      if (b > 0.5) g += `<rect x="${X + bw * .52}" y="${H - b}" width="${bw * .36}" height="${b}" rx="3" fill="#dc2626"><title>${fD(x.a)}: ${x.h.toFixed(1)} h offline</title></rect><text x="${X + bw * .7}" y="${H - b - 4}" text-anchor="middle" style="fill:#b91c1c;font-weight:600">${hs}</text>`;
    }
    g += `<text x="${X + bw / 2}" y="${H + 15}" text-anchor="middle">${fD(x.a)}</text>`;
  });
  const yf = H - fl.mPD / mx * (H - 20);
  if (fl.mPD > 0 && yf > 10) g += `<line x1="${x0}" x2="${W}" y1="${yf}" y2="${yf}" stroke="#a5b4fc" stroke-width="2" stroke-dasharray="6 4"/>`;
  g += '</svg>';

  return `<div class="card qt">${tit}
    <div class="qtop"><div class="qg">${gauge}<div class="n" style="color:${col}">${m.score}</div><div class="t" style="color:${col}">${txt}</div><div class="mini">la flota promedia ${fl.score}</div></div>
      <div><div class="qk">
        <div><b>${m.mPD.toFixed(1)} <small class="mut" style="font-size:12px;font-weight:400">(flota ${fl.mPD.toFixed(1)})</small></b><span>micro-cortes por día</span></div>
        <div><b>${m.largos}</b><span>cortes de más de 1 h</span></div>
        <div><b>${m.on.toFixed(1)}%</b><span>tiempo online</span></div>
        <div><b>${tendTxt}</b><span>micro-cortes vs semana anterior</span></div>
      </div><div class="mini" style="margin-top:10px">Puntaje de 0 a 100: baja con cada micro-corte, cada corte largo y el tiempo offline. 80 o más es una conexión estable. Las cámaras no informan la señal wifi, por eso se mide así.</div></div></div>
    <div class="ley" style="margin-top:16px"><span><i style="background:#f59e0b"></i>Micro-cortes (menos de 10 min)</span><span><i style="background:#dc2626"></i>Tiempo offline</span><span><i style="background:#a5b4fc"></i>Promedio de micro-cortes de la flota</span><span><i style="background:#e6e7ef"></i>Sin datos</span></div>
    ${g}
    <div style="margin-top:10px">${t.map(([c, x]) => '<p class="' + c + '">' + x + '</p>').join('')}</div></div>`;
}
function mapaOffline(eps, desde){
  // Minutos offline / minutos con datos, por hora del día y por día de la semana × hora
  const ini = Math.max(GEN - 30 * DIA, desde || 0);
  const offH = Array(24).fill(0), covH = Array(24).fill(0);
  const offW = [...Array(7)].map(() => Array(24).fill(0)), covW = [...Array(7)].map(() => Array(24).fill(0));
  let t = Math.floor(ini / HR) * HR;
  for (; t < GEN; t += HR) {
    const a = Math.max(t, ini), b = Math.min(t + HR, GEN); if (b <= a) continue;
    const loc = new Date(a - 3 * HR), h = loc.getUTCHours(), w = (loc.getUTCDay() + 6) % 7;
    let o = 0; eps.forEach(([p, q]) => { const x = Math.max(p, a), y = Math.min(q || GEN, b); if (y > x) o += y - x; });
    covH[h] += b - a; offH[h] += o; covW[w][h] += b - a; offW[w][h] += o;
  }
  const pct = (o, c) => c ? Math.round(o * 100 / c) : null;
  const pH = offH.map((o, h) => pct(o, covH[h]));
  if (pH.every(v => v === null)) return '<div class="mut">Sin datos suficientes.</div>';
  const color = v => v === null ? '#f4f5f9' : v <= 2 ? '#d9f2e1' : `rgba(220,38,38,${(0.15 + 0.85 * Math.sqrt(v / 100)).toFixed(2)})`;
  const tinta = v => v !== null && v >= 40 ? '#fff' : (v !== null && v <= 2 ? '#15803d' : '#16162e');
  const hh = h => String(h).padStart(2, '0');
  // Frase: horario más largo que anda bien (<= 5 % offline) y horas peores
  let mejor = [0, 0], cur = null;
  for (let k = 0; k < 48; k++) { const v = pH[k % 24]; if (v !== null && v <= 5) { if (cur === null) cur = k; if (k - cur + 1 > mejor[1] - mejor[0] && k - cur + 1 <= 24) mejor = [cur, k + 1]; } else cur = null; }
  const peores = pH.map((v, h) => [h, v]).filter(x => x[1] !== null && x[1] > 5).sort((a, b) => b[1] - a[1]).slice(0, 3);
  const prom = Math.round(offH.reduce((a, b) => a + b, 0) * 100 / Math.max(1, covH.reduce((a, b) => a + b, 0)));
  let frase = '';
  if (mejor[1] - mejor[0] >= 24) frase = 'Anduvo bien <b>todo el día</b>: casi no estuvo offline en ninguna hora.';
  else {
    frase = mejor[1] > mejor[0] ? `Anda bien de <b>${hh(mejor[0] % 24)} a ${hh(mejor[1] % 24)} h</b> (offline 5% del tiempo o menos).` : 'No hay ningún horario en que ande bien de forma pareja.';
    if (peores.length) frase += ` Donde más se cae: ${peores.map(([h, v]) => `<b>${hh(h)} h</b> (${v}%)`).join(', ')}.`;
  }
  const celda = (v, big, tit) => `<div title="${tit}" style="background:${color(v)};color:${tinta(v)}">${v === null ? '' : (big || v >= 10 ? v : '')}</div>`;
  let html = `<p style="margin:0 0 12px;font-size:14px">${frase} <span class="mut">En promedio estuvo offline el ${prom}% del tiempo.</span></p>`;
  html += '<div class="fheat fbig"><div class="l"></div>' + pH.map((_, h) => `<div class="l c">${hh(h)}</div>`).join('');
  html += '<div class="l"><b>Todos</b></div>' + pH.map((v, h) => celda(v, true, hh(h) + ' h: ' + (v === null ? 'sin datos' : v + '% offline'))).join('') + '</div>';
  html += '<div class="mini" style="margin:14px 0 6px">Por día de la semana</div><div class="fheat">';
  ['Lun','Mar','Mié','Jue','Vie','Sáb','Dom'].forEach((d, w) => {
    html += `<div class="l">${d}</div>` + offW[w].map((o, h) => { const v = pct(o, covW[w][h]); return celda(v, false, d + ' ' + hh(h) + ' h: ' + (v === null ? 'sin datos' : v + '% offline')); }).join('');
  });
  html += '</div><div class="ley" style="margin-top:12px"><span><i style="background:#d9f2e1"></i>Online (anda bien)</span><span><i style="background:rgba(220,38,38,.45)"></i>Offline parte de la hora</span><span><i style="background:#dc2626"></i>Offline casi toda la hora</span><span class="mut">el número es el % de tiempo offline</span></div>';
  return html;
}
function graficoSD(p){
  if (!p.length) return '<div class="mut">Todavía no hay historial de memoria. Se guarda un dato por día desde el 11/12/2026, así que el gráfico se va armando solo.</div>';
  const W = 480, H = 140, x0 = 30, t0 = p[0][0], t1 = Math.max(p[p.length - 1][0], t0 + DIA);
  const X = t => x0 + (t - t0) / (t1 - t0) * (W - x0 - 8), Y = v => 8 + (H - 8) * (1 - v / 100);
  let s = `<svg class="fsvg" viewBox="0 0 ${W} ${H + 16}" width="100%">`;
  [0, 50, 100].forEach(v => s += `<line x1="${x0}" x2="${W}" y1="${Y(v)}" y2="${Y(v)}" stroke="#f0f1f6"/><text x="0" y="${Y(v) + 3}">${v}%</text>`);
  s += `<line x1="${x0}" x2="${W}" y1="${Y(98)}" y2="${Y(98)}" stroke="#dc2626" stroke-dasharray="4 3"/><text x="${W - 34}" y="${Y(98) - 4}" style="fill:#dc2626">llena</text>`;
  if (p.length > 1) s += `<polyline fill="none" stroke="#5b47c7" stroke-width="2.2" points="${p.map(([t, v]) => X(t) + ',' + Y(v)).join(' ')}"/>`;
  p.forEach(([t, v]) => s += `<circle cx="${X(t)}" cy="${Y(v)}" r="3" fill="#5b47c7"><title>${fD(t)}: ${v}%</title></circle>`);
  s += `<text x="${x0}" y="${H + 12}">${fD(t0)}</text><text x="${W - 34}" y="${H + 12}">${fD(t1)}</text>`;
  return s + '</svg><div class="mini">% ocupado, un dato por día' + (p.length < 5 ? ' · se empezó a guardar hace poco, se va completando con cada actualización' : '') + '</div>';
}
vista(location.hash.slice(1));
</script></body></html>"""

fecha = datetime.now(ZoneInfo("America/Argentina/Cordoba")).strftime("%d/%m/%Y %H:%M")
salida = (HTML.replace("__STATS__", json.dumps(STATS, ensure_ascii=False))
              .replace("__DATA__", json.dumps(camaras, ensure_ascii=False))
              .replace("__FICHAS__", FICHAS_JSON)
              .replace("__FECHA__", fecha)
              .replace("__LOGO__", logo_html))
with open("buscador.html", "w", encoding="utf-8") as f:
    f.write(salida)

print("Listo: buscador.html generado")