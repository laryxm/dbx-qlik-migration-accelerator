"""Desenha as pastas de um app Qlik como o Qlik Sense mostraria, para slides de antes/depois.

Lê o export das pastas e das medidas mestras (os mesmos arquivos do passo 09) e os QVDs do
modelo do app. Calcula cada objeto com pandas a partir das expressões mestras e gera uma
página HTML por pasta; com --png, tira o print de cada uma com o Chrome headless.

Só use com dados sintéticos ou autorizados: o print mostra valores reais dos QVDs.

    python tools/simular_painel_qlik.py \
        --pastas src/qlik_amostra/apps/APP_PainelCustoAssistencial_pastas.json \
        --medidas src/qlik_amostra/apps/APP_PainelCustoAssistencial_medidas.json \
        --qvd /caminho/FatoCustoAssistencial.qvd --qvd /caminho/FatoSinistralidade.qvd \
        --saida /tmp/painel_qlik --png

Expressões suportadas: Sum(campo), Count(campo), Count(DISTINCT campo), Avg, Min, Max,
set analysis com valores fixos ({<Campo={'a','b'}>}) e aritmética entre elas. O que não
for suportado aparece no objeto como "expressão não simulada", sem valor inventado.
"""
import argparse
import html
import json
import math
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd

AGG = re.compile(r"(Sum|Count|Avg|Min|Max)\s*\(\s*(\{<(.*?)>\})?\s*(DISTINCT\s+)?(\[[^\]]+\]|[A-Za-z_][\w]*)\s*\)", re.I)
VERDE = "#009845"
PALETA = ["#4477aa", "#7db8da", "#b6d7ea", "#46c646", "#f93f17", "#ffcf02", "#276e27", "#b0afae"]
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


class NaoSimulado(ValueError):
    pass


def limpar(campo):
    return campo.strip().strip("[]")


def filtrar(df, conjunto):
    if not conjunto:
        return df
    for parte in re.findall(r"(\[[^\]]+\]|\w+)\s*=\s*\{([^}]*)\}", conjunto):
        campo, valores = limpar(parte[0]), parte[1]
        if "$(" in valores or '"' in valores:
            raise NaoSimulado("set analysis com busca ou variável")
        vals = [v.strip().strip("'") for v in valores.split(",") if v.strip()]
        col = df[campo]
        nums = [float(v) for v in vals if re.fullmatch(r"-?\d+(\.\d+)?", v)]
        df = df[col.astype(str).isin(vals) | col.isin(nums)]
    return df


def avaliar(expr, df):
    """Avalia uma expressão Qlik simples sobre o recorte df. Devolve float ou None."""
    def agregado(m):
        func, _, conjunto, distinto, campo = m.groups()
        campo = limpar(campo)
        if campo not in df.columns:
            raise NaoSimulado(f"campo {campo} fora da tabela")
        s = filtrar(df, conjunto)[campo]
        f = func.lower()
        if f == "count":
            v = s.nunique() if distinto else s.count()
        else:
            v = getattr(pd.to_numeric(s, errors="coerce"), {"sum": "sum", "avg": "mean", "min": "min", "max": "max"}[f])()
        return f"({float(v)!r})"
    python = AGG.sub(agregado, expr)
    if re.search(r"[A-Za-z_$]", python.replace("nan", "")):
        raise NaoSimulado("função não simulada")
    try:
        v = eval(python, {"__builtins__": {}}, {"nan": math.nan})
    except ZeroDivisionError:
        return None
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)


def campos_da(expr):
    return {limpar(m.group(5)) for m in AGG.finditer(expr)}


class Painel:
    def __init__(self, pastas, medidas, tabelas):
        self.pastas, self.tabelas = pastas, tabelas
        self.mestras = {m["qId"]: m for m in medidas["medidas_mestras"]}

    def medida(self, ref):
        if "ref" in ref:
            m = self.mestras[ref["ref"]]
            return {"titulo": ref.get("rotulo") or m["title"], "expr": m["expression"], "formato": ref.get("formato")}
        return {"titulo": ref.get("rotulo") or ref.get("titulo") or ref.get("expressao"), "expr": ref.get("expressao") or "",
                "formato": ref.get("formato")}

    def tabela(self, campos):
        for nome, df in self.tabelas.items():
            if campos <= set(df.columns):
                return df
        raise NaoSimulado("campos em tabelas diferentes: " + ", ".join(sorted(campos)))

    def cubo(self, obj):
        """Linhas (dimensões..., medidas...) como o hipercubo do objeto."""
        meds = [self.medida(r) for r in obj.get("medidas") or []]
        dims = [d["campo"] if isinstance(d, dict) else d for d in obj.get("dimensoes") or []]
        campos = set(dims).union(*[campos_da(m["expr"]) for m in meds]) if meds else set(dims)
        df = self.tabela(campos)
        if not dims:
            return dims, meds, [[avaliar(m["expr"], df) for m in meds]]
        linhas = []
        for chave, g in df.groupby(dims, dropna=True, sort=True):
            chave = chave if isinstance(chave, tuple) else (chave,)
            linhas.append(list(chave) + [avaliar(m["expr"], g) for m in meds])
        return dims, meds, linhas


# ----------------------------------------------------------------- formatação pt-BR
def fmt(v, medida):
    if v is None:
        return "-"
    t = (medida.get("formato") or "").lower()
    if tipo_formato(medida) == "percentual":
        return f"{br(v * 100, 1)}%"
    if tipo_formato(medida) == "numero":
        return br(v, 0)
    if abs(v) >= 1e6:
        return f"R$ {br(v / 1e6, 2)} mi"
    if abs(v) >= 1e3 and t != "moeda":
        return f"R$ {br(v / 1e3, 1)} mil"
    return f"R$ {br(v, 2)}"


def tipo_formato(medida):
    t = (medida.get("formato") or "").lower()
    titulo, expr = medida["titulo"].lower(), medida["expr"].lower()
    if t:
        return t
    if "%" in titulo or "sinistralidade" in titulo or ("/" in expr and "count" not in expr):
        return "percentual"
    if expr.startswith("count"):
        return "numero"
    return "moeda"


MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]


def br(n, casas):
    return f"{n:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def rotulo_dim(v):
    if isinstance(v, pd.Timestamp):
        return f"{MESES[v.month - 1]}/{v:%y}"
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def esc(s):
    return html.escape(str(s))


# ----------------------------------------------------------------- objetos em SVG/HTML
def svg_barras(rotulos, series, nomes, w=560, h=250, linha=False, formato="moeda"):
    n = len(rotulos)
    topo = max([v for s in series for v in s if v is not None] + [1]) * 1.1
    ml, mb, mt = 70, 34, 26
    pw, ph = w - ml - 10, h - mb - mt
    partes = [f'<svg viewBox="0 0 {w} {h}">']
    for k in range(5):
        y = mt + ph - ph * k / 4
        partes.append(f'<line x1="{ml}" x2="{w - 10}" y1="{y:.1f}" y2="{y:.1f}" stroke="#e6e6e6"/>'
                      f'<text x="{ml - 6}" y="{y + 4:.1f}" text-anchor="end" class="eixo">{esc(fmt_curto(topo * k / 4, formato))}</text>')
    passo = pw / max(n, 1)
    for si, s in enumerate(series):
        cor = PALETA[si % len(PALETA)]
        if linha:
            pts = [(ml + passo * (i + .5), mt + ph - ph * v / topo) for i, v in enumerate(s) if v is not None]
            partes.append(f'<polyline points="{" ".join(f"{x:.1f},{y:.1f}" for x, y in pts)}" fill="none" stroke="{cor}" stroke-width="2.5"/>')
            partes += [f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{cor}"/>' for x, y in pts]
        else:
            bw = passo * .7 / len(series)
            for i, v in enumerate(s):
                x = ml + passo * i + passo * .15 + bw * si
                bh = ph * (v or 0) / topo
                partes.append(f'<rect x="{x:.1f}" y="{mt + ph - bh:.1f}" width="{bw:.1f}" height="{bh:.1f}" fill="{cor}"/>')
    salto = max(1, math.ceil(n / 12))
    for i, r in enumerate(rotulos):
        if i % salto == 0:
            partes.append(f'<text x="{ml + passo * (i + .5):.1f}" y="{h - 12}" text-anchor="middle" class="eixo">{esc(r)}</text>')
    if len(series) > 1:
        x = ml
        for si, nome in enumerate(nomes):
            partes.append(f'<rect x="{x}" y="6" width="10" height="10" fill="{PALETA[si]}"/><text x="{x + 14}" y="15" class="eixo">{esc(nome)}</text>')
            x += 22 + 7 * len(nome)
    partes.append("</svg>")
    return "".join(partes)


def fmt_curto(v, formato="moeda"):
    if formato == "percentual":
        return f"{v * 100:.0f}%"
    if v >= 1e6:
        return f"{br(v / 1e6, 1)} mi"
    if v >= 1e3:
        return f"{v / 1e3:.0f} mil"
    return f"{v:.0f}"


def svg_pizza(rotulos, valores, w=300, h=230):
    total = sum(v or 0 for v in valores) or 1
    r = min(h / 2 - 10, w * .3)
    cx, cy = r + 10, h / 2
    partes, ang = [f'<svg viewBox="0 0 {w} {h}">'], -math.pi / 2
    for i, (rot, v) in enumerate(zip(rotulos, valores)):
        a = 2 * math.pi * (v or 0) / total
        x1, y1 = cx + r * math.cos(ang), cy + r * math.sin(ang)
        ang += a
        x2, y2 = cx + r * math.cos(ang), cy + r * math.sin(ang)
        cor = PALETA[i % len(PALETA)]
        partes.append(f'<path d="M{cx},{cy} L{x1:.1f},{y1:.1f} A{r},{r} 0 {1 if a > math.pi else 0} 1 {x2:.1f},{y2:.1f} Z" fill="{cor}" stroke="#fff"/>')
        partes.append(f'<rect x="{cx + r + 18}" y="{20 + i * 20}" width="10" height="10" fill="{cor}"/>'
                      f'<text x="{cx + r + 32}" y="{29 + i * 20}" class="eixo">{esc(rot)} {br(100 * (v or 0) / total, 1)}%</text>')
    return "".join(partes) + "</svg>"


def svg_gauge(valor, w=300, h=150):
    v = max(0.0, min(1.0, valor or 0))
    cx, cy, r = w / 2, h - 18, min(h - 30, w / 2 - 20)
    def ponto(f):
        a = math.pi * (1 - f)
        return cx + r * math.cos(a), cy - r * math.sin(a)
    x0, y0 = ponto(0)
    x1, y1 = ponto(1)
    xv, yv = ponto(v)
    return (f'<svg viewBox="0 0 {w} {h}"><path d="M{x0},{y0} A{r},{r} 0 0 1 {x1},{y1}" stroke="#e6e6e6" stroke-width="16" fill="none"/>'
            f'<path d="M{x0},{y0} A{r},{r} 0 0 1 {xv:.1f},{yv:.1f}" stroke="{PALETA[0]}" stroke-width="16" fill="none"/>'
            f'<text x="{cx}" y="{cy - 4}" text-anchor="middle" class="kpi-pequeno">{br((valor or 0) * 100, 1)}%</text>'
            f'<text x="{x0}" y="{h - 2}" text-anchor="middle" class="eixo">0%</text><text x="{x1}" y="{h - 2}" text-anchor="middle" class="eixo">100%</text></svg>')


def svg_mapa(pontos, w=420, h=330):
    """pontos: (rotulo, lat, lon, valor). Projeção equiretangular no recorte dos pontos."""
    lats = [p[1] for p in pontos]
    lons = [p[2] for p in pontos]
    m = 1.5
    la0, la1, lo0, lo1 = min(lats) - m, max(lats) + m, min(lons) - m, max(lons) + m
    vmax = max(p[3] or 0 for p in pontos) or 1
    partes = [f'<svg viewBox="0 0 {w} {h}"><rect width="{w}" height="{h}" fill="#dfeaf2"/>'
              f'<rect x="12" y="12" width="{w - 24}" height="{h - 24}" rx="18" fill="#f4f1ea" stroke="#d3cfc4"/>']
    for k in range(1, 4):
        partes.append(f'<line x1="{w * k / 4}" x2="{w * k / 4}" y1="12" y2="{h - 12}" stroke="#e5e0d4" stroke-dasharray="3 4"/>'
                      f'<line y1="{h * k / 4}" y2="{h * k / 4}" x1="12" x2="{w - 12}" stroke="#e5e0d4" stroke-dasharray="3 4"/>')
    for rot, la, lo, v in sorted(pontos, key=lambda p: -(p[3] or 0)):
        x = 20 + (lo - lo0) / (lo1 - lo0) * (w - 40)
        y = 20 + (la1 - la) / (la1 - la0) * (h - 40)
        r = 8 + 26 * math.sqrt((v or 0) / vmax)
        partes.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r:.1f}" fill="{PALETA[0]}" fill-opacity=".65" stroke="#fff"/>'
                      f'<text x="{x:.1f}" y="{y + r + 13:.1f}" text-anchor="middle" class="eixo forte">{esc(rot)}</text>')
    return "".join(partes) + "</svg>"


def tabela_html(cab, linhas, total=None):
    t = "<table><thead><tr>" + "".join(f"<th>{esc(c)}</th>" for c in cab) + "</tr></thead><tbody>"
    if total:
        t += '<tr class="total">' + "".join(f"<td>{esc(c)}</td>" for c in total) + "</tr>"
    t += "".join("<tr>" + "".join(f"<td>{esc(c)}</td>" for c in l) + "</tr>" for l in linhas) + "</tbody></table>"
    return t


def desenhar(painel, obj):
    tipo = obj["tipo"].lower()
    p = obj.get("posicao") or {"colspan": 24, "rowspan": 2}
    w, h = p["colspan"] * 64, p["rowspan"] * 65 - 44   # tamanho da célula em 1600x900, menos o título
    if tipo == "text-image":
        texto = re.sub(r"\$\(=Date\(ReloadTime\(\)\)\)", pd.Timestamp.now().strftime("%d/%m/%Y"), obj.get("texto") or "")
        return f'<div class="texto">{esc(texto)}</div>'
    if tipo == "filterpane":
        cols = []
        for d in obj.get("dimensoes") or []:
            df = painel.tabela({d})
            vals = sorted(df[d].dropna().unique())[:8]
            cols.append(f'<div class="lista"><div class="lista-tit">{esc(d)}</div>'
                        + "".join(f"<span>{esc(rotulo_dim(v))}</span>" for v in vals) + "</div>")
        return '<div class="filtros">' + "".join(cols) + "</div>"
    dims, meds, linhas = painel.cubo(obj)
    if tipo == "kpi":
        return f'<div class="kpi">{esc(fmt(linhas[0][0], meds[0]))}</div>'
    if tipo == "gauge":
        return svg_gauge(linhas[0][0], w, h)
    rot = [rotulo_dim(l[0]) for l in linhas]
    nd = len(dims)
    if tipo in ("linechart", "barchart", "combochart"):
        series = [[l[nd + i] for l in linhas] for i in range(len(meds))]
        return svg_barras(rot, series, [m["titulo"] for m in meds], w, h, linha=tipo == "linechart", formato=tipo_formato(meds[0]))
    if tipo == "piechart":
        return svg_pizza(rot, [l[nd] for l in linhas], w, h)
    if tipo in ("table", "straight-table", "sn-table"):
        cab = list(dims) + [m["titulo"] for m in meds]
        corpo = [[rotulo_dim(v) for v in l[:nd]] + [fmt(v, m) for v, m in zip(l[nd:], meds)] for l in linhas]
        _, _, tot = painel.cubo({**obj, "dimensoes": []})
        return tabela_html(cab, corpo, ["Totais"] + [""] * (nd - 1) + [fmt(v, m) for v, m in zip(tot[0], meds)])
    if tipo in ("pivot-table", "sn-pivot-table"):
        linhas_df = pd.DataFrame(linhas, columns=dims + ["v"])
        pv = linhas_df.pivot_table(index=dims[0], columns=dims[1], values="v", aggfunc="sum")
        cab = [dims[0]] + [rotulo_dim(c) for c in pv.columns]
        corpo = [[rotulo_dim(i)] + [fmt(v if pd.notna(v) else None, meds[0]) for v in row] for i, row in zip(pv.index, pv.values)]
        return tabela_html(cab, corpo)
    if tipo == "map":
        loc = obj.get("localizacao") or {}
        lat, lon = loc.get("latitude"), loc.get("longitude")
        if not (lat and lon):
            raise NaoSimulado("mapa sem campos de latitude/longitude")
        _, _, pts = painel.cubo({**obj, "dimensoes": dims + [lat, lon]})
        return svg_mapa([(rotulo_dim(q[0]), q[1], q[2], q[3]) for q in pts], w, h)
    raise NaoSimulado(f"tipo {tipo}")


CSS = """
*{box-sizing:border-box} body{margin:0;font-family:"Source Sans Pro","Segoe UI",Helvetica,Arial,sans-serif;background:#f2f2f2;color:#404040}
.barra{height:48px;background:#fff;border-bottom:1px solid #d9d9d9;display:flex;align-items:center;padding:0 18px;gap:18px}
.marca{width:26px;height:26px;border-radius:50%;border:5px solid VERDE;position:relative}
.marca:after{content:"";position:absolute;width:9px;height:5px;background:VERDE;right:-8px;bottom:-4px;transform:rotate(45deg)}
.app{font-weight:600;font-size:15px}.abas{display:flex;gap:4px;margin-left:24px}
.aba{padding:14px 12px;font-size:14px;color:#595959}.aba.ativa{color:#404040;font-weight:600;box-shadow:inset 0 -3px 0 VERDE}
.sub{height:40px;background:#fff;border-bottom:1px solid #d9d9d9;display:flex;align-items:center;padding:0 18px;font-size:13px;color:#595959;gap:10px}
.sub b{color:#404040;font-size:15px}
.grade{display:grid;grid-template-columns:repeat(24,1fr);grid-auto-rows:calc((100vh - 112px - 16px - 66px)/12);gap:6px;padding:8px}
.obj{background:#fff;border:1px solid #e0e0e0;border-radius:2px;padding:8px 12px;display:flex;flex-direction:column;overflow:hidden}
.tit{font-size:14px;font-weight:600;margin-bottom:4px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.corpo{flex:1;min-height:0;display:flex;align-items:center;justify-content:center;position:relative}
.corpo svg{position:absolute;inset:0;width:100%;height:100%}
.kpi{font-size:44px;font-weight:600;color:#404040}.kpi-pequeno{font-size:26px;font-weight:600;fill:#404040}
.eixo{font-size:11px;fill:#737373}.forte{font-weight:600;fill:#404040}
table{width:100%;border-collapse:collapse;font-size:12.5px;align-self:flex-start}th{text-align:left;border-bottom:2px solid #d9d9d9;padding:5px 6px;font-weight:600}
td{padding:4px 6px;border-bottom:1px solid #eee}td:not(:first-child),th:not(:first-child){text-align:right}tr.total td{font-weight:600;background:#fafafa}
.filtros{display:flex;gap:10px;width:100%;height:100%}.lista{flex:1;display:flex;align-items:center;gap:6px;overflow:hidden;font-size:12px}
.lista-tit{font-weight:600;white-space:nowrap}.lista span{padding:3px 8px;border:1px solid #d9d9d9;white-space:nowrap}
.texto{font-size:13px;color:#595959;width:100%}.nao{color:#a6a6a6;font-size:12px;text-align:center}
.obj.filtro{padding:4px 10px}.obj.filtro .tit{display:none}
""".replace("VERDE", VERDE)


def pagina(painel, i):
    pasta = painel.pastas["pastas"][i]
    abas = "".join(f'<div class="aba{" ativa" if k == i else ""}">{esc(p["titulo"])}</div>' for k, p in enumerate(painel.pastas["pastas"]))
    objs = []
    for o in pasta.get("objetos") or []:
        p = o.get("posicao") or {"col": 0, "row": 0, "colspan": 24, "rowspan": 2}
        try:
            corpo = desenhar(painel, o)
        except NaoSimulado as e:
            corpo = f'<div class="nao">expressão não simulada ({esc(e)})</div>'
        classe = " filtro" if o["tipo"].lower() == "filterpane" else ""
        tit = "" if o["tipo"].lower() == "text-image" else f'<div class="tit">{esc(o.get("titulo") or "")}</div>'
        objs.append(f'<div class="obj{classe}" style="grid-column:{p["col"] + 1}/span {p["colspan"]};grid-row:{p["row"] + 1}/span {p["rowspan"]}">'
                    f'{tit}<div class="corpo">{corpo}</div></div>')
    return (f'<!doctype html><html lang="pt-BR"><meta charset="utf-8"><title>{esc(pasta["titulo"])}</title><style>{CSS}</style><body>'
            f'<div class="barra"><div class="marca"></div><div class="app">{esc(painel.pastas.get("titulo") or painel.pastas["app"])}</div>'
            f'<div class="abas">{abas}</div></div>'
            f'<div class="sub"><b>{esc(pasta["titulo"])}</b>{esc(pasta.get("descricao") or "")}</div>'
            f'<div class="grade">{"".join(objs)}</div></body></html>')


def ler_qvd(caminho):
    from pyqvd import QvdTable
    df = QvdTable.from_qvd(str(caminho)).to_pandas()
    for c in df.columns:
        if df[c].dtype == object:
            num = pd.to_numeric(df[c], errors="coerce")
            if num.notna().sum() == df[c].notna().sum() and df[c].notna().any():
                df[c] = num
    return df


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--pastas", required=True)
    ap.add_argument("--medidas", required=True)
    ap.add_argument("--qvd", action="append", required=True, help="QVD do modelo do app; repita para cada tabela")
    ap.add_argument("--saida", required=True)
    ap.add_argument("--png", action="store_true", help="gera um PNG 1600x900 por pasta com o Chrome headless")
    a = ap.parse_args(argv)
    tabelas = {Path(q).stem: ler_qvd(q) for q in a.qvd}
    for df in tabelas.values():
        for c in df.columns:
            if "compet" in c.lower() or c.upper().startswith("DT_"):
                df[c] = pd.to_datetime(df[c], errors="coerce", dayfirst=True)
    painel = Painel(json.loads(Path(a.pastas).read_text(encoding="utf-8")),
                    json.loads(Path(a.medidas).read_text(encoding="utf-8")), tabelas)
    saida = Path(a.saida)
    saida.mkdir(parents=True, exist_ok=True)
    for i, pasta in enumerate(painel.pastas["pastas"]):
        arq = saida / f"{i + 1:02d}_{pasta.get('id') or i}.html"
        arq.write_text(pagina(painel, i), encoding="utf-8")
        print(arq)
        if a.png:
            png = arq.with_suffix(".png")
            subprocess.run([CHROME, "--headless=new", "--disable-gpu", "--hide-scrollbars", "--window-size=1600,900",
                            f"--screenshot={png}", arq.resolve().as_uri()], check=True, capture_output=True)
            print(png)


if __name__ == "__main__":
    sys.exit(main())
