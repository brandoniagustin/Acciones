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
import csv, io, json, math, os, shutil, sys, time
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
    "GBAN": ("Naturgy BAN", "Petróleo y gas"), "VALO": ("Banco de Valores", "Bancos"), "BYMA": ("BYMA", "Servicios financieros"),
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
    "FIPL": ("Fiplasto", "Materiales"), "GAMI": ("B-Gaming", "Consumo"), "GARO": ("Garovaglio y Zorraquín", "Holdings"),
    "IEB": ("IEB Construcciones", "Construcción"), "POLL": ("Polledo", "Construcción"), "RIGO": ("Rigolleau", "Materiales"),
    "ROSE": ("Instituto Rosenbusch", "Salud"), "PATR": ("Patricios", "Holdings"), "DOME": ("Domec", "Consumo"),
    "HSAT": ("Holdsat", "Otros"), "ECOG": ("Ecogas Inversiones", "Petróleo y gas"), "RAGH": ("Raghsa", "Inmobiliarias"), "CVHB": ("Cablevisión Holding B", "Telecomunicaciones"),
    "BRIO": ("Banco Santander Argentina", "Bancos"), "EDLH": ("Edesal Holding", "Energía"), "GCLA": ("Grupo Clarín", "Medios"),
    "ESME": ("Esmeralda", "Otros"), "MOLI5": ("Molinos Río de la Plata", "Consumo"),
    "ATGS": ("Antigua Grupo", "Otros"), "HSIM": ("Hidroeléctrica Simón", "Energía"), "COUR": ("Continental Urbana", "Inmobiliarias"),
}


# CEDEARs: nombres y sectores (los que no figuran usan el ticker y el sector "Exterior")
ETF = {"SPY": "S&P 500", "IVV": "S&P 500", "RSP": "S&P 500 equiponderado", "QQQ": "Nasdaq 100", "DIA": "Dow Jones", "IWM": "Russell 2000", "IJH": "S&P 400 Mid Cap", "IVW": "S&P 500 Growth", "IVE": "S&P 500 Value", "VIG": "Dividendos crecientes", "ACWI": "Acciones globales", "EFA": "Países desarrollados", "VEA": "Países desarrollados", "IEUR": "Europa", "EEM": "Emergentes", "IEMG": "Emergentes", "EWZ": "Brasil", "ILF": "Latinoamérica", "FXI": "China grandes empresas", "CQQQ": "China tecnología", "EWJ": "Japón", "EWY": "Corea del Sur", "INDA": "India", "XLK": "Sector tecnología", "XLF": "Sector financiero", "XLE": "Sector energía", "XLV": "Sector salud", "XLY": "Consumo discrecional", "XLP": "Consumo básico", "XLI": "Sector industrial", "XLU": "Servicios públicos", "XLB": "Materiales", "XLC": "Comunicaciones", "XLRE": "Real estate", "SMH": "Semiconductores", "IBB": "Biotecnología", "CIBR": "Ciberseguridad", "ITA": "Aeroespacial y defensa", "ARKK": "ARK Innovation", "ICLN": "Energía limpia", "URA": "Uranio", "COPX": "Mineras de cobre", "XME": "Metales y minería", "REMX": "Tierras raras", "GDX": "Mineras de oro", "GLD": "Oro", "SLV": "Plata", "USO": "Petróleo", "DBA": "Agro", "GSG": "Commodities", "IBIT": "Bitcoin", "ETHA": "Ethereum", "VXX": "Volatilidad (VIX)", "SH": "S&P 500 inverso", "PSQ": "Nasdaq 100 inverso", "SPXL": "S&P 500 apalancado x3", "TQQQ": "Nasdaq 100 apalancado x3"}
NOM = {"AAPL": "Apple", "MSFT": "Microsoft", "NVDA": "Nvidia", "GOOGL": "Alphabet", "AMZN": "Amazon", "META": "Meta", "TSLA": "Tesla", "AVGO": "Broadcom", "AMD": "AMD", "INTC": "Intel", "MU": "Micron", "ORCL": "Oracle", "IBM": "IBM", "CSCO": "Cisco", "QCOM": "Qualcomm", "TSM": "TSMC", "ASML": "ASML", "ADBE": "Adobe", "CRM": "Salesforce", "NFLX": "Netflix", "PLTR": "Palantir", "PANW": "Palo Alto", "UBER": "Uber", "SHOP": "Shopify", "SPOT": "Spotify", "PYPL": "PayPal", "SQ": "Block", "XYZ": "Block", "COIN": "Coinbase", "MSTR": "Strategy", "RBLX": "Roblox", "SNOW": "Snowflake", "MELI": "MercadoLibre", "GLOB": "Globant", "NU": "Nu Holdings", "DESP": "Despegar", "STNE": "StoneCo", "PAGS": "PagSeguro", "JMIA": "Jumia", "BABA": "Alibaba", "JD": "JD.com", "BIDU": "Baidu", "PDD": "PDD", "SE": "Sea", "VIST": "Vista Energy", "PBR": "Petrobras", "VALE": "Vale", "ITUB": "Itaú", "BBD": "Bradesco", "ERJ": "Embraer", "XOM": "Exxon Mobil", "CVX": "Chevron", "SLB": "Schlumberger", "OXY": "Occidental", "SHEL": "Shell", "BP": "BP", "JPM": "JPMorgan", "BAC": "Bank of America", "C": "Citigroup", "WFC": "Wells Fargo", "GS": "Goldman Sachs", "MS": "Morgan Stanley", "V": "Visa", "MA": "Mastercard", "AXP": "American Express", "BRKB": "Berkshire Hathaway", "KO": "Coca-Cola", "PEP": "PepsiCo", "MCD": "McDonald's", "SBUX": "Starbucks", "WMT": "Walmart", "COST": "Costco", "PG": "Procter & Gamble", "NKE": "Nike", "DIS": "Disney", "HD": "Home Depot", "JNJ": "Johnson & Johnson", "PFE": "Pfizer", "MRK": "Merck", "ABBV": "AbbVie", "LLY": "Eli Lilly", "MRNA": "Moderna", "UNH": "UnitedHealth", "BA": "Boeing", "CAT": "Caterpillar", "GE": "GE Aerospace", "F": "Ford", "GM": "General Motors", "T": "AT&T", "VZ": "Verizon", "GOLD": "Barrick", "NEM": "Newmont", "HMY": "Harmony Gold", "AU": "AngloGold", "RIO": "Rio Tinto", "BHP": "BHP", "ANF": "Abercrombie & Fitch", "SNDK": "SanDisk", "NBIS": "Nebius", "CRWV": "CoreWeave", "IREN": "IREN", "HUT": "Hut 8", "RGTI": "Rigetti", "VST": "Vistra", "SATL": "Satellogic", "BB": "BlackBerry", "ARM": "Arm", "SMCI": "Super Micro", "DELL": "Dell", "HPQ": "HP", "TXN": "Texas Instruments", "AMAT": "Applied Materials", "LRCX": "Lam Research", "NOW": "ServiceNow", "INTU": "Intuit", "ABNB": "Airbnb", "SAP": "SAP", "SONY": "Sony", "TM": "Toyota", "NVO": "Novo Nordisk", "AZN": "AstraZeneca", "LMT": "Lockheed Martin", "RTX": "RTX", "DE": "Deere", "MMM": "3M", "ZM": "Zoom", "HOOD": "Robinhood", "SOFI": "SoFi", "B": "Barrick", "ARCO": "Arcos Dorados", "OKLO": "Oklo", "ONDS": "Ondas", "NTRA": "Natera", "KEP": "Korea Electric", "TWLO": "Twilio"}
SECTOR_CD = {"AAPL": "Tecnología", "MSFT": "Tecnología", "NVDA": "Tecnología", "GOOGL": "Tecnología", "AMZN": "Tecnología", "META": "Tecnología", "AVGO": "Tecnología", "AMD": "Tecnología", "INTC": "Tecnología", "MU": "Tecnología", "ORCL": "Tecnología", "IBM": "Tecnología", "CSCO": "Tecnología", "QCOM": "Tecnología", "TSM": "Tecnología", "ASML": "Tecnología", "ADBE": "Tecnología", "CRM": "Tecnología", "PLTR": "Tecnología", "PANW": "Tecnología", "SHOP": "Tecnología", "SNOW": "Tecnología", "SNDK": "Tecnología", "NBIS": "Tecnología", "CRWV": "Tecnología", "ARM": "Tecnología", "SMCI": "Tecnología", "DELL": "Tecnología", "HPQ": "Tecnología", "TXN": "Tecnología", "AMAT": "Tecnología", "LRCX": "Tecnología", "NOW": "Tecnología", "INTU": "Tecnología", "SAP": "Tecnología", "SONY": "Tecnología", "ZM": "Tecnología", "BB": "Tecnología", "RGTI": "Tecnología", "GLOB": "Tecnología", "IREN": "Tecnología", "HUT": "Tecnología", "WDC": "Tecnología", "XROX": "Tecnología", "MCD": "Consumo", "SBUX": "Consumo", "WMT": "Consumo", "COST": "Consumo", "PG": "Consumo", "NKE": "Consumo", "DIS": "Consumo", "DISN": "Consumo", "KO": "Consumo", "PEP": "Consumo", "HD": "Consumo", "ANF": "Consumo", "ABNB": "Consumo", "TSLA": "Consumo", "TM": "Consumo", "F": "Consumo", "GM": "Consumo", "ARCO": "Consumo", "NFLX": "Consumo", "SPOT": "Consumo", "RBLX": "Consumo", "UBER": "Consumo", "MELI": "Consumo", "BABA": "Consumo", "JD": "Consumo", "PDD": "Consumo", "SE": "Consumo", "JMIA": "Consumo", "DESP": "Consumo", "JPM": "Servicios financieros", "BAC": "Servicios financieros", "C": "Servicios financieros", "WFC": "Servicios financieros", "GS": "Servicios financieros", "MS": "Servicios financieros", "V": "Servicios financieros", "MA": "Servicios financieros", "AXP": "Servicios financieros", "BRKB": "Servicios financieros", "PYPL": "Servicios financieros", "SQ": "Servicios financieros", "XYZ": "Servicios financieros", "COIN": "Servicios financieros", "HOOD": "Servicios financieros", "SOFI": "Servicios financieros", "NU": "Servicios financieros", "ITUB": "Servicios financieros", "BBD": "Servicios financieros", "STNE": "Servicios financieros", "PAGS": "Servicios financieros", "MSTR": "Servicios financieros", "JNJ": "Salud", "PFE": "Salud", "MRK": "Salud", "ABBV": "Salud", "LLY": "Salud", "MRNA": "Salud", "UNH": "Salud", "NVO": "Salud", "AZN": "Salud", "XOM": "Energía", "CVX": "Energía", "SLB": "Energía", "OXY": "Energía", "SHEL": "Energía", "BP": "Energía", "PBR": "Energía", "VIST": "Energía", "VST": "Energía", "OKLO": "Energía", "GPRK": "Energía", "VALE": "Materiales y minería", "GOLD": "Materiales y minería", "B": "Materiales y minería", "NEM": "Materiales y minería", "HMY": "Materiales y minería", "AU": "Materiales y minería", "RIO": "Materiales y minería", "BHP": "Materiales y minería", "MP": "Materiales y minería", "BA": "Industria", "CAT": "Industria", "GE": "Industria", "MMM": "Industria", "LMT": "Industria", "RTX": "Industria", "DE": "Industria", "ERJ": "Industria", "SATL": "Industria", "ASTS": "Industria", "T": "Telecomunicaciones", "VZ": "Telecomunicaciones", "BIDU": "Telecomunicaciones"}
# ticker en BYMA -> ticker de la acción original en Yahoo Finance, cuando no coinciden
YAHOO = {"BRKB": "BRK-B", "DISN": "DIS", "GOLD": "B", "SQ": "XYZ"}
YAHOO_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{}?interval=1d&range=2y"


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


def cedears_panel():
    """Panel de CEDEARs de BYMA: especie en pesos con su precio en cable (C) del día."""
    cuerpo = {"excludeZeroPxAndQty": False, "T2": False, "T1": True, "T0": False}
    d = json_de("POST", BYMA + "cedears", json=cuerpo) or {}
    filas = d.get("data") if isinstance(d, dict) else d
    filas = filas or []
    ext = {x["symbol"]: x for x in filas if x.get("denominationCcy") == "EXT"}
    out = {}
    for x in filas:
        if x.get("denominationCcy") != "ARS" or "." in x["symbol"]:
            continue
        s = x["symbol"]
        c = ext.get(s + ".C") or ext.get(s + "C")
        px = lambda q: (q.get("trade") or q.get("closingPrice") or q.get("previousClosingPrice")) if q else None
        out[s] = {"monto_hoy": x.get("volumeAmount") or 0, "ars": px(x), "op": (x.get("volume") or 0) > 0,
                  "cable": px(c), "op_c": bool(c and (c.get("volume") or 0) > 0), "monto_c": (c or {}).get("volumeAmount") or 0}
    return out


def yahoo(ticker):
    """Cierres diarios ajustados (dividendos incluidos) de la acción original, en dólares."""
    j = json_de("GET", YAHOO_URL.format(YAHOO.get(ticker, ticker)))
    try:
        r = j["chart"]["result"][0]
        off = r["meta"].get("gmtoffset", -18000)
        adj = r["indicators"]["adjclose"][0]["adjclose"]
        return {datetime.fromtimestamp(t + off, timezone.utc).strftime("%Y-%m-%d"): v for t, v in zip(r["timestamp"], adj) if v}
    except Exception:
        return {}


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


def ultimo_balance(ticker):
    """Último balance presentado (fecha de cierre, fecha de presentación y link al PDF), según BYMA."""
    j = json_de("POST", BYMA + "bnown/seriesHistoricas/balances", json={"symbol": ticker}) or {}
    L = [x for x in (j.get("data") or []) if x.get("balancesFechaEstadoContable")]
    if not L:
        return {}
    x = max(L, key=lambda x: (x["balancesFechaEstadoContable"], x.get("balancesFechaPresentacion") or ""))
    return {"bal_fin": x["balancesFechaEstadoContable"][:10], "bal_pres": (x.get("balancesFechaPresentacion") or "")[:10],
            "bal_url": x.get("balancesArchivo")}


def ficha(ticker):
    j = json_de("POST", BYMA + "bnown/fichatecnica/especies/general", json={"symbol": ticker}) or {}
    d = (j.get("data") or [{}])[0] or {}
    return {"emisor": d.get("emisor"), "cap": d.get("capitalizacion"), "lider": d.get("lider"),
            "tipo": d.get("tipoEspecie"), "ins": d.get("insType")}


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


def sin_saltos(c):
    """CEDEARs: cuando cambia el ratio de conversión, la serie de BYMA pega un salto que no es real.
    Si un día el precio se multiplica por más de 1,8 o se divide por más de 1,8, se reescala la historia anterior."""
    c = list(c)
    for i in range(len(c) - 1, 0, -1):
        q = c[i] / c[i - 1] if c[i - 1] else 1
        if q > 1.8 or q < 1 / 1.8:
            for k in range(i):
                c[k] *= q
    return c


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

    filas, series, orig = [], {}, {}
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
        if not fi.get("tipo"):          # un segundo intento, para no dejar afuera una acción por un corte
            time.sleep(2)
            fi = ficha(t)
        time.sleep(0.2)
        nom, sector = INFO.get(t, (None, "Otros"))
        # solo acciones: BYMA informa el tipo de especie en la ficha técnica. Sin ficha (FCI cerrados como REIT,
        # fideicomisos y otras especies que aparecen en el panel) o con otro tipo, queda afuera.
        if fi.get("tipo") != "Acciones" and fi.get("ins") != "EQUITY":
            print(f"{t}: no figura como acción en BYMA ({fi.get('tipo')}), se excluye.")
            continue
        if not nom:
            e = (fi.get("emisor") or t).title()
            for suf in (" S.A.", " S.A", " Sa", " Saic", " S.A.I.C.", " Saicyf"):
                e = e.replace(suf, "")
            nom = e.strip()
        m.update({"t": t, "nombre": nom, "sector": sector, "panel": p["panel"], "monto_hoy": p["monto_hoy"],
                  "cap": fi.get("cap") or None, "op_pct": round(con_op_ano / min(250, len(vols)), 2)})
        m.update(ultimo_balance(t))
        time.sleep(0.2)
        filas.append(m)
        series[t] = {f: h[f][0] for f in fechas}

    # ---------- CEDEARs ----------
    cpan = cedears_panel()
    print(f"CEDEARs en el panel: {len(cpan)}")
    candidatos = sorted((t for t in cpan if t not in pan), key=lambda t: (t != "SPY", -cpan[t]["monto_hoy"]))
    spy, cd_filas = {}, []
    for t in candidatos:
        h = historia(t, desde, hasta)
        time.sleep(0.2)
        if not h:
            continue
        fechas = sorted(h)
        vols = [h[f][1] for f in fechas]
        con_op_ano = sum(1 for x in vols[-250:] if x > 0)
        fop = [f for f in fechas if h[f][1] > 0]
        if t == "SPY":
            spy = {f: h[f][0] for f in fop}
        montos = [h[f][0] * h[f][1] for f in fop]
        m20 = sum(montos[-20:]) / max(1, len(montos[-20:]))
        # universo: CEDEARs que operan casi todos los días y con al menos $ 30 millones por día en promedio
        if con_op_ano < 150 or m20 < 30e6 or len(fop) < 60 or sum(1 for x in vols[-20:] if x > 0) < 10:
            continue
        if (datetime.strptime(ultima, "%Y-%m-%d") - datetime.strptime(fechas[-1], "%Y-%m-%d")).days > 10:
            continue
        if fechas[-1] not in fop:
            fop.append(fechas[-1])
            montos.append(0)
        cier = sin_saltos([h[f][0] for f in fop])
        cc = a_valor(ccl, fop)
        m = metricas(fop, cier, montos, cc, a_valor(spy, fop), anio_ant)
        es_etf = t in ETF
        m.update({"t": t, "nombre": ETF.get(t) or NOM.get(t) or t, "sector": "ETF" if es_etf else SECTOR_CD.get(t, "Exterior"),
                  "panel": "cedear", "etf": es_etf, "monto_hoy": cpan[t]["monto_hoy"], "cap": None,
                  "op_pct": round(con_op_ano / min(250, len(vols)), 2)})
        p = cpan[t]
        m["ccl_impl"] = round(p["ars"] / p["cable"], 2) if p["op"] and p["op_c"] and p["ars"] and p["cable"] else None
        m["_liq"] = bool(m["ccl_impl"] and p["monto_hoy"] >= 5e6 and p["monto_c"] >= 2000)
        # la acción original en dólares (Yahoo Finance)
        und = yahoo(t)
        time.sleep(0.3)
        vu = {}
        if len(und) > 60:
            fu = sorted(und)
            cu = [und[f] for f in fu]
            for k, n in (("m", 21), ("t", 63), ("a12", 252)):
                m["o_" + k] = r4(rend(cu, n))
            m["o_ytd"] = r4(rend_desde(fu, cu, anio_ant))
            m["o_fecha"] = fu[-1]
            m["o_precio"] = round(cu[-1], 4)      # último cierre de la original (para los ratios)
            vu = {"fechas": fu, "c": [round(x, 4) for x in cu]}
        if vu:
            orig[t] = vu
        cd_filas.append(m)
    # CCL implícito de cada CEDEAR contra la mediana de los más líquidos
    liq = sorted(x["ccl_impl"] for x in cd_filas if x["_liq"])
    med = (liq[len(liq) // 2] if len(liq) % 2 else (liq[len(liq) // 2 - 1] + liq[len(liq) // 2]) / 2) if liq else None
    for x in cd_filas:
        r = x["ccl_impl"] / med if x["ccl_impl"] and med else None
        x["ccl_dev"] = r4(r - 1) if r and 0.6 < r < 1.6 else None
        del x["_liq"]
    filas += cd_filas
    print(f"CEDEARs incluidos: {len(cd_filas)}, CCL implícito mediano {med}")

    filas.sort(key=lambda x: ({"lider": 0, "general": 1, "cedear": 2}[x["panel"]], -(x["monto20"] or 0)))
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

    if med:
        ref["ccl_cedears"] = {"valor": round(med, 2)}
    salida = {"actualizado": hoy.strftime("%Y-%m-%dT%H:%M%z"), "ultima_rueda": ultima, "anio_base": anio_ant,
              "fuente": "BYMA (series diarias ajustadas, 24 hs, y ficha técnica), CCL AL30/AL30C, MSCI Merval del sitio y Yahoo Finance (acción original de cada CEDEAR)",
              "referencias": ref, "acciones": filas}
    todas = sorted({f for s in series.values() for f in s})     # solo acciones argentinas
    ser = {"fechas": todas, "cierres": {t: [s.get(f) for f in todas] for t, s in series.items()},
           "merval": a_valor(merval, todas), "ccl": [r4(x, 2) for x in a_valor(ccl, todas)]}
    os.makedirs(DATA, exist_ok=True)
    with open(os.path.join(DATA, "acciones.json"), "w", encoding="utf-8") as fh:
        json.dump(salida, fh, ensure_ascii=False, separators=(",", ":"))
    with open(os.path.join(DATA, "series.json"), "w", encoding="utf-8") as fh:
        json.dump(ser, fh, ensure_ascii=False, separators=(",", ":"))
    # Las velas de la ficha las baja la página directo de BYMA. Acá se guarda solo lo que BYMA no tiene:
    # la acción original de cada CEDEAR (Yahoo) y el dólar cable del AL30, para la comparación.
    shutil.rmtree(os.path.join(DATA, "velas"), ignore_errors=True)       # formato anterior
    do = os.path.join(DATA, "orig")
    os.makedirs(do, exist_ok=True)
    for f in os.listdir(do):
        if f.endswith(".json") and f[:-5] not in orig:
            os.remove(os.path.join(do, f))
    for t, x in orig.items():
        with open(os.path.join(do, t + ".json"), "w", encoding="utf-8") as fh:
            json.dump(x, fh, ensure_ascii=False, separators=(",", ":"))
    fc2 = [f for f in sorted(ccl) if f >= todas[0]] if todas else sorted(ccl)
    with open(os.path.join(DATA, "ccl.json"), "w", encoding="utf-8") as fh:
        json.dump({"fechas": fc2, "ccl": [round(ccl[f], 2) for f in fc2]}, fh, separators=(",", ":"))
    lid = sum(1 for f in filas if f["panel"] == "lider")
    print(f"Listo: {len(filas)} especies ({lid} del panel líder, {len(cd_filas)} CEDEARs), última rueda {ultima}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
