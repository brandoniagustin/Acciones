"""Acciones: screener con rendimiento y riesgo de las acciones argentinas (panel líder y panel general).

Corre una vez por día, después del cierre. Fuentes:
  - BYMA (datos públicos): paneles líder y general, series históricas diarias ajustadas (plazo 24 hs)
    y ficha técnica de cada especie (emisor y capitalización).
  - Dólar cable (CCL) histórico: AL30 / AL30C del repo dolar-mep-ccl del sitio.
  - MSCI Merval histórico: repo Merval-Rofex20 del sitio (para beta y correlación).

Salida:
  data/acciones.json  -> una fila por acción con todas las métricas (lo que lee la tabla)
  data/series.json    -> cierres diarios alineados de los últimos ~2 años (para gráficos y la ficha)
"""
import csv, io, json, math, os, sys, time
from datetime import datetime, timedelta, timezone
import requests

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(RAIZ, "data")
AR = timezone(timedelta(hours=-3))

BYMA = "https://open.bymadata.com.ar/vanoms-be-core/rest/api/bymadata/free/"
HIST = BYMA + "chart/historical-series/history"
CCL_URL = "https://raw.githubusercontent.com/brandoniagustin/dolar-mep-ccl/main/data/series.json"
MERVAL_URL = "https://raw.githubusercontent.com/brandoniagustin/Merval-Rofex20/Merval-Rofex20/indices/data/merval_historico.csv"

# Nombre corto y sector. Lo que no esté acá usa el nombre del emisor que informa BYMA y sector "Otros".
INFO = {
    "GGAL": ("Grupo Galicia", "Bancos"), "BMA": ("Banco Macro", "Bancos"), "BBAR": ("BBVA Argentina", "Bancos"),
    "SUPV": ("Supervielle", "Bancos"), "BPAT": ("Banco Patagonia", "Bancos"), "BHIP": ("Banco Hipotecario", "Bancos"),
    "GBAN": ("Banco Ciudad", "Bancos"), "VALO": ("Grupo Valores", "Servicios financieros"), "BYMA": ("BYMA", "Servicios financieros"),
    "A3": ("A3 Mercados", "Servicios financieros"), "MTR": ("Matba Rofex", "Servicios financieros"),
    "YPFD": ("YPF", "Petróleo y gas"), "PAMP": ("Pampa Energía", "Energía"), "TGSU2": ("TGS", "Petróleo y gas"),
    "TGNO4": ("TGN", "Petróleo y gas"), "CEPU": ("Central Puerto", "Energía"), "EDN": ("Edenor", "Energía"),
    "TRAN": ("Transener", "Energía"), "CECO2": ("Central Costanera", "Energía"), "DGCU2": ("Distribuidora Gas Cuyana", "Petróleo y gas"),
    "DGCE": ("Distribuidora Gas Centro", "Petróleo y gas"), "METR": ("Metrogas", "Petróleo y gas"), "CAPX": ("Capex", "Petróleo y gas"),
    "CGPA2": ("Camuzzi Gas Pampeana", "Petróleo y gas"), "EDSH": ("Edesa Holding", "Energía"), "GCDI": ("GCDI", "Construcción"),
    "PATA": ("Importadora y Exportadora de la Patagonia", "Consumo"),
    "TXAR": ("Ternium Argentina", "Materiales"), "ALUA": ("Aluar", "Materiales"), "LOMA": ("Loma Negra", "Materiales"),
    "HAVA": ("Havanna", "Consumo"), "MOLI": ("Molinos Río de la Plata", "Consumo"), "MOLA": ("Molinos Agro", "Agro"),
    "LEDE": ("Ledesma", "Agro"), "SAMI": ("San Miguel", "Agro"), "CRES": ("Cresud", "Agro"), "AGRO": ("Agrometal", "Agro"),
    "MORI": ("Morixe", "Consumo"), "INTR": ("Compañía Introductora", "Consumo"), "GRIM": ("Grimoldi", "Consumo"),
    "LONG": ("Longvie", "Consumo"), "CARC": ("Carboclor", "Materiales"), "FERR": ("Ferrum", "Materiales"),
    "SEMI": ("Molinos Juan Semino", "Consumo"), "CADO": ("Carlos Casado", "Agro"), "INVJ": ("Inversora Juramento", "Agro"),
    "COME": ("Sociedad Comercial del Plata", "Holdings"), "MIRG": ("Mirgor", "Industria"), "BOLT": ("Boldt", "Industria"),
    "CTIO": ("Consultatio", "Inmobiliarias"), "IRSA": ("IRSA", "Inmobiliarias"), "REGE": ("García Reguera", "Inmobiliarias"),
    "TECO2": ("Telecom Argentina", "Telecomunicaciones"), "CVH": ("Cablevisión Holding", "Telecomunicaciones"),
    "HARG": ("Holcim Argentina", "Materiales"), "AUSO": ("Autopistas del Sol", "Infraestructura"), "OEST": ("Grupo Concesionario del Oeste", "Infraestructura"),
    "CELU": ("Celulosa Argentina", "Materiales"), "RICH": ("Laboratorios Richmond", "Salud"), "DYCA": ("Dycasa", "Construcción"),
    "FIPL": ("Fiplasto", "Materiales"), "GAMI": ("Boldt Gaming", "Industria"), "GARO": ("Garovaglio y Zorraquín", "Holdings"),
    "IEB": ("IEB Construcciones", "Construcción"), "POLL": ("Polledo", "Construcción"), "RIGO": ("Rigolleau", "Materiales"),
    "ROSE": ("Instituto Rosenbusch", "Salud"), "PATR": ("Patricios", "Holdings"), "DOME": ("Domec", "Consumo"),
    "HSAT": ("Hispasat", "Telecomunicaciones"), "ECOG": ("Ecogas", "Petróleo y gas"), "RAGH": ("Raghsa", "Inmobiliarias"), "CVHB": ("Cablevisión Holding B", "Telecomunicaciones"),
    "BRIO": ("Banco Santander Argentina", "Bancos"), "EDLH": ("Edelap Holding", "Energía"), "GCLA": ("Grupo Clarín", "Medios"),
    "ESME": ("Esmeralda", "Otros"), "MOLI5": ("Molinos Río de la Plata", "Consumo"), "REIT": ("Reit Arg", "Inmobiliarias"),
    "ATGS": ("Antigua Grupo", "Otros"), "HSIM": ("Hidroeléctrica Simón", "Energía"), "COUR": ("Colorín", "Materiales"),
}


def ahora():
    return datetime.now(AR)


S = requests.Session()
S.headers.update({"User-Agent": "Mozilla/5.0 (Mercado Contado - Acciones)", "Origin": "https://open.bymadata.com.ar"})


def pedir(metodo, url, **kw):
    """GET/POST con reintentos; BYMA a veces falla con la cadena de certificados."""
    for verificar in (True, False):
        for intento in range(3):
            try:
                r = S.request(metodo, url, timeout=30, verify=verificar, **kw)
                if r.ok:
                    return r
            except requests.exceptions.SSLError:
                break
            except Exception as e:
                print("Reintento", url, e)
                time.sleep(1.5)
    return None


def json_de(metodo, url, **kw):
    r = pedir(metodo, url, **kw)
    try:
        return r.json() if r is not None else None
    except ValueError:
        return None


def paneles():
    cuerpo = {"excludeZeroPxAndQty": False, "T2": False, "T1": True, "T0": False}
    lider = (json_de("POST", BYMA + "leading-equity", json=cuerpo) or {}).get("data") or []
    general, pag = [], 1
    while True:
        j = json_de("POST", BYMA + "general-equity", json={**cuerpo, "page_number": pag}) or {}
        general += j.get("data") or []
        total = (j.get("content") or {}).get("page_count") or 1
        if pag >= total or pag >= 10:
            break
        pag += 1
    out = {}
    for panel, filas in (("lider", lider), ("general", general)):
        for x in filas:
            if x.get("denominationCcy") != "ARS" or x["symbol"] in out:
                continue
            out[x["symbol"]] = {"panel": panel, "monto_hoy": x.get("volumeAmount") or 0,
                                "previo": x.get("previousClosingPrice"), "ultimo": x.get("trade") or x.get("closingPrice")}
    return out


def dia(ts):
    return datetime.fromtimestamp(ts, AR).strftime("%Y-%m-%d")


def historia(ticker, desde, hasta):
    j = json_de("GET", HIST, params={"symbol": ticker + " 24HS", "resolution": "D", "from": desde, "to": hasta})
    if not j or j.get("s") != "ok" or not j.get("t"):
        return {}
    out = {}
    n = len(j["t"])
    o, h, l, v = (j.get(k) or [None] * n for k in ("o", "h", "l", "v"))
    for i, (t, c) in enumerate(zip(j["t"], j["c"])):
        if c and c > 0:
            out[dia(t)] = (c, v[i] or 0, o[i] or c, h[i] or c, l[i] or c)
    return out


def ficha(ticker):
    j = json_de("POST", BYMA + "bnown/fichatecnica/especies/general", json={"symbol": ticker}) or {}
    d = (j.get("data") or [{}])[0] or {}
    return {"emisor": d.get("emisor"), "cap": d.get("capitalizacion"), "lider": d.get("lider")}


def ccl_hist():
    j = json_de("GET", CCL_URL) or []
    return {x["fecha"]: x["al30"] / x["al30c"] for x in j if x.get("al30") and x.get("al30c")}


def merval_hist():
    r = pedir("GET", MERVAL_URL)
    if r is None:
        return {}
    return {f["fecha"]: float(f["cierre"]) for f in csv.DictReader(io.StringIO(r.text)) if f.get("cierre")}


# ---------- métricas ----------

def rend(c, n):
    """Rendimiento de las últimas n ruedas (None si no hay historia suficiente)."""
    if len(c) <= n or not c[-1 - n]:
        return None
    return c[-1] / c[-1 - n] - 1


def rend_desde(fechas, c, fecha):
    """Rendimiento desde el último cierre anterior o igual a 'fecha'."""
    base = None
    for f, x in zip(fechas, c):
        if f <= fecha:
            base = x
        else:
            break
    return c[-1] / base - 1 if base else None


def desvio(xs):
    n = len(xs)
    if n < 2:
        return None
    m = sum(xs) / n
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))


def caida_max(c):
    pico, peor = c[0], 0.0
    for x in c:
        pico = max(pico, x)
        peor = min(peor, x / pico - 1)
    return peor


def beta_corr(ra, rb):
    n = len(ra)
    if n < 40:
        return None, None
    ma, mb = sum(ra) / n, sum(rb) / n
    cov = sum((a - ma) * (b - mb) for a, b in zip(ra, rb)) / (n - 1)
    va = sum((a - ma) ** 2 for a in ra) / (n - 1)
    vb = sum((b - mb) ** 2 for b in rb) / (n - 1)
    if va <= 0 or vb <= 0:
        return None, None
    return cov / vb, cov / math.sqrt(va * vb)


def a_valor(dic, fechas):
    """Lleva una serie por fecha a las fechas pedidas, usando el último dato disponible (hasta 5 días atrás)."""
    out, claves, i, ult = [], sorted(dic), 0, None
    for f in fechas:
        while i < len(claves) and claves[i] <= f:
            ult = claves[i]
            i += 1
        ok = ult and (datetime.strptime(f, "%Y-%m-%d") - datetime.strptime(ult, "%Y-%m-%d")).days <= 5
        out.append(dic[ult] if ok else None)
    return out


def rsi(c, n=14):
    """RSI de Wilder sobre los cierres."""
    if len(c) <= n:
        return None
    sub = baj = 0.0
    for a, b in zip(c[:n], c[1:n + 1]):
        sub += max(b - a, 0)
        baj += max(a - b, 0)
    sub, baj = sub / n, baj / n
    for a, b in zip(c[n:], c[n + 1:]):
        sub = (sub * (n - 1) + max(b - a, 0)) / n
        baj = (baj * (n - 1) + max(a - b, 0)) / n
    return 100.0 if baj == 0 else 100 - 100 / (1 + sub / baj)


def r4(x, d=4):
    return None if x is None else round(x, d)


def metricas(fechas, cierres, montos, ccl, merval, anio_ant):
    """fechas/cierres/montos: solo los días en que hay precio. ccl/merval: alineados con fechas."""
    c, n = cierres, len(cierres)
    usd = [x / k if k else None for x, k in zip(c, ccl)]
    m = {"precio": round(c[-1], 4), "fecha": fechas[-1]}
    for clave, ruedas in (("d", 1), ("s", 5), ("m", 21), ("t", 63), ("a12", 252)):
        m["r_" + clave] = r4(rend(c, ruedas))
        cu = [x for x in usd if x]
        m["u_" + clave] = r4(rend(cu, ruedas)) if usd[-1] else None
    m["r_ytd"] = r4(rend_desde(fechas, c, anio_ant))
    pares = [(f, u) for f, u in zip(fechas, usd) if u]
    m["u_ytd"] = r4(rend_desde([p[0] for p in pares], [p[1] for p in pares], anio_ant)) if pares and usd[-1] else None
    # riesgo sobre el último año (o lo que haya, mínimo 60 ruedas)
    v = min(n, 253)
    cv, fv, mv = c[-v:], fechas[-v:], merval[-v:]
    ret = [math.log(b / a) for a, b in zip(cv, cv[1:])]
    sd = desvio(ret) if len(ret) >= 59 else None
    m["vol"] = r4(sd * math.sqrt(252)) if sd else None
    m["dd"] = r4(caida_max(cv)) if v >= 60 else None
    ra, rb = [], []
    for i in range(1, len(cv)):
        if mv[i] and mv[i - 1]:
            ra.append(math.log(cv[i] / cv[i - 1]))
            rb.append(math.log(mv[i] / mv[i - 1]))
    b, co = beta_corr(ra, rb)
    m["beta"], m["corr"] = r4(b, 2), r4(co, 2)
    m["max52"], m["min52"] = round(max(cv), 4), round(min(cv), 4)
    m["dist_max"] = r4(c[-1] / max(cv) - 1)
    ult = montos[-20:]
    m["monto20"] = round(sum(ult) / len(ult)) if ult else 0
    m["ruedas"] = n
    m["spark"] = [round(x, 2) for x in c[-126:]]
    m["rsi"] = r4(rsi(c), 1)
    m["vs_ma50"] = r4(c[-1] / (sum(c[-50:]) / 50) - 1) if n >= 50 else None
    m["vs_ma200"] = r4(c[-1] / (sum(c[-200:]) / 200) - 1) if n >= 200 else None
    return m


def main():
    hasta = int(time.time())
    desde = hasta - 760 * 86400
    hoy = ahora()
    anio_ant = f"{hoy.year - 1}-12-31"

    pan = paneles()
    if len(pan) < 30:
        print("BYMA no devolvió los paneles: se deja lo anterior.")
        return 1
    ccl, merval = ccl_hist(), merval_hist()
    print(f"Paneles: {len(pan)} especies en pesos · CCL {len(ccl)} días · Merval {len(merval)} días")

    hist = {}
    for t in pan:
        h = historia(t, desde, hasta)
        if h:
            hist[t] = h
        time.sleep(0.25)
    if not hist.get("GGAL"):
        print("No hay historia de GGAL: algo falló, se deja lo anterior.")
        return 1
    ultima = max(max(h) for h in hist.values())

    filas, series, velas = [], {}, {}
    for t, h in hist.items():
        p = pan[t]
        fechas = sorted(h)
        vols = [h[f][1] for f in fechas]
        # universo: panel líder siempre; panel general solo si tiene negociación regular
        con_op_ano = sum(1 for x in vols[-250:] if x > 0)
        con_op_mes = sum(1 for x in vols[-20:] if x > 0)
        if p["panel"] != "lider" and (con_op_ano < 120 or con_op_mes < 5 or len(fechas) < 60):
            continue
        if (datetime.strptime(ultima, "%Y-%m-%d") - datetime.strptime(fechas[-1], "%Y-%m-%d")).days > 10:
            continue
        # solo los días con negociación (los días sin operaciones repiten el precio y bajarían la volatilidad)
        fop = [f for f in fechas if h[f][1] > 0] or fechas
        if fechas[-1] not in fop:
            fop.append(fechas[-1])
        cier = [h[f][0] for f in fop]
        montos = [h[f][0] * h[f][1] for f in fop]
        m = metricas(fop, cier, montos, a_valor(ccl, fop), a_valor(merval, fop), anio_ant)
        fi = ficha(t)
        time.sleep(0.2)
        nom, sector = INFO.get(t, (None, "Otros"))
        if not nom and not fi.get("emisor"):
            continue        # sin ficha en BYMA: no es una acción común (fideicomisos y otras especies)
        if not nom:
            e = (fi.get("emisor") or t).title()
            for suf in (" S.A.", " S.A", " Sa", " Saic", " S.A.I.C.", " Saicyf"):
                e = e.replace(suf, "")
            nom = e.strip()
        m.update({"t": t, "nombre": nom, "sector": sector, "panel": p["panel"], "monto_hoy": p["monto_hoy"],
                  "cap": fi.get("cap") or None, "op_pct": round(con_op_ano / min(250, len(vols)), 2)})
        filas.append(m)
        series[t] = {f: h[f][0] for f in fechas}
        dec = 2 if cier[-1] < 100 else 1
        velas[t] = {"t": t, "fechas": fop, "o": [round(h[f][2], dec) for f in fop], "h": [round(h[f][3], dec) for f in fop],
                    "l": [round(h[f][4], dec) for f in fop], "c": [round(h[f][0], dec) for f in fop], "v": [h[f][1] for f in fop]}

    filas.sort(key=lambda x: (x["panel"] != "lider", -(x["monto20"] or 0)))
    # referencias: Merval y CCL en el mismo período
    ref = {}
    fm = sorted(merval)
    if fm:
        cm = [merval[f] for f in fm]
        ref["merval"] = {"valor": cm[-1], "fecha": fm[-1],
                         **{"r_" + k: r4(rend(cm, n)) for k, n in (("d", 1), ("s", 5), ("m", 21), ("t", 63), ("a12", 252))},
                         "r_ytd": r4(rend_desde(fm, cm, anio_ant))}
    fc = sorted(ccl)
    if fc:
        cc = [ccl[f] for f in fc]
        ref["ccl"] = {"valor": round(cc[-1], 2), "fecha": fc[-1],
                      **{"r_" + k: r4(rend(cc, n)) for k, n in (("d", 1), ("s", 5), ("m", 21), ("t", 63), ("a12", 252))},
                      "r_ytd": r4(rend_desde(fc, cc, anio_ant))}

    salida = {"actualizado": hoy.strftime("%Y-%m-%dT%H:%M%z"), "ultima_rueda": ultima, "anio_base": anio_ant,
              "fuente": "BYMA (series diarias ajustadas, 24 hs, y ficha técnica), CCL AL30/AL30C y MSCI Merval del sitio",
              "referencias": ref, "acciones": filas}
    todas = sorted({f for s in series.values() for f in s})
    ser = {"fechas": todas, "cierres": {t: [s.get(f) for f in todas] for t, s in series.items()},
           "merval": a_valor(merval, todas), "ccl": [r4(x, 2) for x in a_valor(ccl, todas)]}
    os.makedirs(DATA, exist_ok=True)
    with open(os.path.join(DATA, "acciones.json"), "w", encoding="utf-8") as fh:
        json.dump(salida, fh, ensure_ascii=False, separators=(",", ":"))
    with open(os.path.join(DATA, "series.json"), "w", encoding="utf-8") as fh:
        json.dump(ser, fh, ensure_ascii=False, separators=(",", ":"))
    # velas diarias de cada acción, para la ficha técnica (se borran las de acciones que salieron del universo)
    dv = os.path.join(DATA, "velas")
    os.makedirs(dv, exist_ok=True)
    for f in os.listdir(dv):
        if f.endswith(".json") and f[:-5] not in velas:
            os.remove(os.path.join(dv, f))
    for t, x in velas.items():
        with open(os.path.join(dv, t + ".json"), "w", encoding="utf-8") as fh:
            json.dump(x, fh, ensure_ascii=False, separators=(",", ":"))
    lid = sum(1 for f in filas if f["panel"] == "lider")
    print(f"Listo: {len(filas)} acciones ({lid} del panel líder), última rueda {ultima}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
