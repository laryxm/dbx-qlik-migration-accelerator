"""Conversão determinística das pastas (sheets) de um app Qlik em um dashboard AI/BI.

Sem Spark, SDK ou modelo de IA: recebe o export das pastas, as medidas mestras e o
resultado do passo 07 (sem_medida) e devolve o JSON serializado do dashboard e a
situação de cada objeto. Medidas só entram no dashboard pela metric view que já foi
criada e testada; o que não tem equivalente seguro fica marcado como pendência, sem
inventar campos nem expressões.
"""
import copy
import json
import re
import unicodedata

VERSAO_FORMATO = 1
COLUNAS_GRADE = 24          # grade padrão das pastas do Qlik Sense
LINHAS_GRADE = 12

# tipo Qlik -> (tipo AI/BI, altura mínima)
TIPOS = {
    "kpi": ("counter", 3),
    "barchart": ("bar", 5),
    "linechart": ("line", 5),
    "combochart": ("bar", 5),
    "piechart": ("pie", 5),
    "table": ("table", 6),
    "straight-table": ("table", 6),
    "sn-table": ("table", 6),
    "pivot-table": ("pivot", 6),
    "sn-pivot-table": ("pivot", 6),
    "filterpane": ("filtro", 2),
    "text-image": ("text", 2),
    "map": ("mapa", 6),
}
# nomes de campo que identificam a geografia do mapa (depois de nome_campo)
GEO_LAT = re.compile(r"(^|_)(lat|latitude)$")
GEO_LON = re.compile(r"(^|_)(lon|lng|long|longitude)$")
GEO_UF_SIGLA = re.compile(r"^(sg_|cd_|sigla_)?uf$|^uf_|_uf$")
GEO_UF_NOME = re.compile(r"^(nm_|ds_|nome_)?(estado|uf_nome|nome_uf)$")
GEO_PAIS = re.compile(r"^(nm_|ds_|nome_)?(pais|country)$")
SEM_EQUIVALENTE = {
    "gauge": "gauge não é widget padrão do AI/BI: use counter com comparação ou um custom-vega-viz revisado",
    "scatterplot": "dispersão do Qlik depende de dimensão de detalhe; revise o grão antes de recriar como scatter",
    "treemap": "treemap não é widget padrão do AI/BI",
    "waterfallchart": "waterfall do Qlik usa medidas com sinal por barra; revise a regra antes de recriar",
    "histogram": "histograma do Qlik usa campo bruto, não medida de metric view",
    "boxplot": "boxplot do Qlik usa campo bruto, não medida de metric view",
    "distributionplot": "distribution plot do Qlik usa campo bruto, não medida de metric view",
    "mekkochart": "mekko não é widget padrão do AI/BI",
    "action-button": "botões de ação/navegação do Qlik não têm equivalente; use páginas e filtros",
    "container": "container do Qlik: exporte os objetos filhos como objetos da pasta",
}
TEMA = {
    "canvasBackgroundColor": {"light": "#F9F7F4", "dark": "#1B3139"},
    "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11232A"},
    "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11232A"},
    "fontColor": {"light": "#1B3139", "dark": "#EEEDE9"},
    "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
    "visualizationColors": ["#2272B4", "#FF7E5C", "#0B7285", "#B8860B", "#5F3DC4", "#99DDB4", "#C2255C", "#7A8691"],
    "widgetHeaderAlignment": "LEFT",
}


class FormatoPastasError(ValueError):
    pass


def nome_campo(nome):
    """Mesma normalização do parser: [Tipo Guia] -> tipo_guia, VL_LIBERADO -> vl_liberado."""
    s = unicodedata.normalize("NFKD", str(nome)).encode("ascii", "ignore").decode()
    s = re.sub(r"[\[\]%$#]", "", s)
    s = re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower()
    return re.sub(r"_+", "_", s)


def nome_widget(*partes):
    s = "-".join(nome_campo(p).replace("_", "-") for p in partes if p)
    return (re.sub(r"-+", "-", s).strip("-") or "widget")[:60]


def normalizar_expr(expr):
    return re.sub(r"\s+", "", str(expr or "")).casefold()


def carregar_pastas(dados):
    """Valida o export das pastas. Aceita texto JSON ou dict já carregado."""
    j = json.loads(dados) if isinstance(dados, (str, bytes)) else dados
    if not isinstance(j, dict) or not j.get("app"):
        raise FormatoPastasError("Export de pastas sem o campo 'app'.")
    pastas = j.get("pastas")
    if not isinstance(pastas, list) or not pastas:
        raise FormatoPastasError(f"{j['app']}: nenhuma pasta em 'pastas'.")
    ids = set()
    for p in pastas:
        if not isinstance(p, dict) or not p.get("titulo"):
            raise FormatoPastasError(f"{j['app']}: toda pasta precisa de 'titulo'.")
        for o in p.get("objetos") or []:
            if not isinstance(o, dict) or not o.get("tipo"):
                raise FormatoPastasError(f"{j['app']} / {p['titulo']}: objeto sem 'tipo'.")
            chave = (p.get("id") or p["titulo"], o.get("id") or o.get("titulo"))
            if chave in ids:
                raise FormatoPastasError(f"{j['app']} / {p['titulo']}: objeto repetido {chave[1]!r}; informe 'id' únicos.")
            ids.add(chave)
    return j


def _formato(medida_qlik, titulo, moeda):
    """Formato do número: explícito no export ou inferido da expressão Qlik."""
    fmt = (medida_qlik or {}).get("formato")
    expr = str((medida_qlik or {}).get("expression") or "")
    if not fmt:
        partes = expr.split("/")
        monet = [bool(re.search(r"\bVL_", x, re.I)) for x in partes]
        if "%" in titulo or (len(partes) == 2 and all(monet)):
            fmt = "percentual"
        elif monet and monet[0]:
            fmt = "moeda"
        else:
            fmt = "numero"
    if fmt == "percentual":
        return {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 2}}
    if fmt == "moeda":
        return {"type": "number-currency", "currencyCode": moeda, "abbreviation": "compact",
                "decimalPlaces": {"type": "max", "places": 2}}
    return {"type": "number-plain", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}


class Conversor:
    """Converte um app. `sem_medida` são as linhas do passo 07; `colunas_mv` é {metric_view: [colunas]}."""

    def __init__(self, pastas, medidas_app, sem_medida, colunas_mv, catalogo, schema_gold,
                 colunas_periodo=(), opcoes=None):
        self.pastas = carregar_pastas(pastas)
        self.app = self.pastas["app"]
        self.medidas_app = medidas_app or {"medidas_mestras": []}
        self.mestras = {m["qId"]: m for m in self.medidas_app.get("medidas_mestras", [])}
        self.por_titulo = {m["title"].casefold(): m for m in self.mestras.values()}
        self.por_expr = {normalizar_expr(m["expression"]): m for m in self.mestras.values()}
        self.sem = {r["qId"]: r for r in sem_medida if r.get("app") == self.app}
        self.colunas_mv = {k: {c.casefold() for c in v} for k, v in (colunas_mv or {}).items()}
        self.catalogo, self.schema_gold = catalogo, schema_gold
        self.periodo = {c.casefold() for c in colunas_periodo}
        op = {"fator_altura": 1.5, "moeda": "BRL", "marcar_pendencias": True, "prefixo_nome": "[Qlik] "}
        op.update(opcoes or {})
        self.op = op
        self.datasets = {}
        self.objetos = []

    # ------------------------------------------------------------ medidas e dimensões
    def _mestra(self, ref):
        if isinstance(ref, str):
            ref = {"ref": ref}
        if ref.get("ref") or ref.get("libraryId"):
            return self.mestras.get(ref.get("ref") or ref.get("libraryId")), None
        if ref.get("titulo") and ref["titulo"].casefold() in self.por_titulo and not ref.get("expressao"):
            return self.por_titulo[ref["titulo"].casefold()], None
        expr = ref.get("expressao") or ref.get("expression")
        if expr:
            m = self.por_expr.get(normalizar_expr(expr))
            if m:
                return m, None
            return None, f"medida inline {expr!r} não corresponde a nenhuma medida mestra: cadastre-a como medida mestra no Qlik ou na metric view"
        return None, "medida sem referência ou expressão"

    def _medidas(self, obj):
        """Lista de (metric_view, medida, rótulo, formato) e problemas encontrados."""
        saida, problemas, ressalvas = [], [], []
        for ref in obj.get("medidas") or []:
            m, motivo = self._mestra(ref)
            if not m:
                problemas.append(motivo or f"medida mestra {ref!r} ausente no _medidas.json")
                continue
            s = self.sem.get(m["qId"])
            if not s or s.get("teste") != "ok" or s.get("status") == "nao_convertida":
                problemas.append(f"medida '{m['title']}' sem metric view testada no passo 07")
                continue
            if s.get("status") == "convertida_com_ressalva":
                ressalvas.append(f"'{m['title']}' foi convertida com ressalva no passo 07")
            rotulo = (ref.get("rotulo") if isinstance(ref, dict) else None) or m["title"]
            saida.append({"metric_view": s["metric_view"], "medida": s["medida"], "rotulo": rotulo,
                          "formato": _formato({**m, **({"formato": ref.get("formato")} if isinstance(ref, dict) and ref.get("formato") else {})},
                                              rotulo, self.op["moeda"])})
        if saida:
            mv = saida[0]["metric_view"]
            outras = [x for x in saida if x["metric_view"] != mv]
            if outras:
                ressalvas.append("medidas de outra metric view foram omitidas: " + ", ".join(x["rotulo"] for x in outras))
                saida = [x for x in saida if x["metric_view"] == mv]
        return saida, problemas, ressalvas

    def _dimensoes(self, obj, mv):
        dims, problemas = [], []
        for d in obj.get("dimensoes") or []:
            campo = d.get("campo") if isinstance(d, dict) else d
            rotulo = (d.get("rotulo") if isinstance(d, dict) else None) or campo
            if not campo or str(campo).lstrip().startswith("="):
                problemas.append(f"dimensão calculada {campo!r} não é convertida automaticamente")
                continue
            col = nome_campo(campo)
            if mv and col not in self.colunas_mv.get(mv, set()):
                problemas.append(f"dimensão '{rotulo}' ({col}) não existe na metric view {mv}")
                continue
            dims.append({"coluna": col, "rotulo": rotulo, "temporal": col in self.periodo})
        return dims, problemas

    def _dataset(self, mv):
        nome = "ds_" + nome_campo(mv)
        self.datasets.setdefault(mv, {"name": nome, "displayName": mv,
                                      "asset_name": f"{self.catalogo}.{self.schema_gold}.{mv}"})
        return nome

    def consulta_teste(self, mv, dims, medidas):
        sel = [f"`{d['coluna']}`" for d in dims] + [f"MEASURE(`{m['medida']}`) AS `{m['medida']}`" for m in medidas]
        sql = f"SELECT {', '.join(sel)} FROM {self.catalogo}.{self.schema_gold}.{mv}"
        return sql + (" GROUP BY ALL" if dims else "") + " LIMIT 5"

    # ------------------------------------------------------------ widgets
    @staticmethod
    def _campo_dim(d):
        return {"name": d["coluna"], "expression": f"`{d['coluna']}`"}

    @staticmethod
    def _campo_med(m):
        return {"name": m["medida"], "expression": f"MEASURE(`{m['medida']}`)"}

    def _query(self, ds, campos):
        return [{"name": "main_query", "query": {"datasetName": ds, "fields": campos, "disaggregated": False}}]

    def _frame(self, titulo):
        return {"showTitle": bool(titulo), "title": titulo or ""}

    def _escala(self, d):
        return {"type": "temporal" if d["temporal"] else "categorical"}

    def _widget(self, tipo, nome, titulo, ds, dims, meds, obj):
        campos = [self._campo_dim(d) for d in dims] + [self._campo_med(m) for m in meds]
        base = {"name": nome, "queries": self._query(ds, campos)}
        if tipo == "counter":
            m = meds[0]
            enc = {"value": {"fieldName": m["medida"], "displayName": m["rotulo"], "format": m["formato"]}}
            base["queries"] = self._query(ds, [self._campo_med(m)])
            return {**base, "spec": {"version": 2, "widgetType": "counter", "encodings": enc, "frame": self._frame(titulo)}}
        if tipo in ("bar", "line"):
            x = dims[0]
            y = ({"scale": {"type": "quantitative"}, "fields": [{"fieldName": m["medida"], "displayName": m["rotulo"]} for m in meds],
                  "format": meds[0]["formato"]} if len(meds) > 1 else
                 {"fieldName": meds[0]["medida"], "displayName": meds[0]["rotulo"], "scale": {"type": "quantitative"}, "format": meds[0]["formato"]})
            enc = {"x": {"fieldName": x["coluna"], "displayName": x["rotulo"], "scale": self._escala(x)}, "y": y}
            if len(dims) > 1 and len(meds) == 1:
                enc["color"] = {"fieldName": dims[1]["coluna"], "displayName": dims[1]["rotulo"], "scale": {"type": "categorical"}}
            spec = {"version": 3, "widgetType": tipo, "encodings": enc, "frame": self._frame(titulo)}
            if tipo == "bar" and len(meds) > 1:
                spec["mark"] = {"layout": "group"}
            return {**base, "spec": spec}
        if tipo == "pie":
            enc = {"angle": {"fieldName": meds[0]["medida"], "displayName": meds[0]["rotulo"], "scale": {"type": "quantitative"}},
                   "color": {"fieldName": dims[0]["coluna"], "displayName": dims[0]["rotulo"], "scale": {"type": "categorical"}},
                   "label": {"show": True}}
            return {**base, "spec": {"version": 3, "widgetType": "pie", "encodings": enc, "frame": self._frame(titulo)}}
        if tipo == "table":
            cols = [{"fieldName": d["coluna"], "displayName": d["rotulo"]} for d in dims]
            cols += [{"fieldName": m["medida"], "displayName": m["rotulo"], "format": m["formato"]} for m in meds]
            return {**base, "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": cols}, "frame": self._frame(titulo)}}
        if tipo == "pivot":
            n_linhas = int(obj.get("linhas_pivot") or max(1, len(dims) - 1))
            enc = {"rows": [{"fieldName": d["coluna"], "displayName": d["rotulo"]} for d in dims[:n_linhas]],
                   "columns": [{"fieldName": d["coluna"], "displayName": d["rotulo"]} for d in dims[n_linhas:]],
                   "cell": {"type": "multi-cell", "fields": [{"fieldName": m["medida"], "displayName": m["rotulo"], "cellType": "text",
                                                             "format": m["formato"]} for m in meds]}}
            return {**base, "spec": {"version": 3, "widgetType": "pivot", "encodings": enc, "frame": self._frame(titulo)}}
        if tipo == "mapa":
            geo, m = obj["_geo"], meds[0]
            cor = {"fieldName": m["medida"], "displayName": m["rotulo"], "scale": {"type": "quantitative"}, "format": m["formato"]}
            if geo["tipo"] == "pontos":
                campos = [self._campo_dim(geo["lat"]), self._campo_dim(geo["lon"]), self._campo_med(m)]
                enc = {"coordinates": {"latitude": {"fieldName": geo["lat"]["coluna"]}, "longitude": {"fieldName": geo["lon"]["coluna"]}},
                       "color": cor, "size": {"fieldName": m["medida"], "scale": {"type": "quantitative"}}}
                return {"name": nome, "queries": self._query(ds, campos),
                        "spec": {"version": 2, "widgetType": "symbol-map", "encodings": enc, "mark": {"opacity": 0.7}, "frame": self._frame(titulo)}}
            d = geo["regiao"]
            if geo["tipo"] == "uf_sigla":   # SP -> BR-SP (ISO 3166-2)
                campo = {"name": d["coluna"], "expression": f"CONCAT('BR-', UPPER(TRIM(`{d['coluna']}`)))"}
                nivel = {"admin0": {"type": "value", "value": "Brazil", "geographicRole": "admin0-name"},
                         "admin1": {"fieldName": d["coluna"], "type": "field", "geographicRole": "admin1-iso"}}
            elif geo["tipo"] == "uf_nome":
                campo = self._campo_dim(d)
                nivel = {"admin0": {"type": "value", "value": "Brazil", "geographicRole": "admin0-name"},
                         "admin1": {"fieldName": d["coluna"], "type": "field", "geographicRole": "admin1-name"}}
            else:                          # país
                campo = self._campo_dim(d)
                nivel = {"admin0": {"fieldName": d["coluna"], "type": "field", "geographicRole": "admin0-name"}}
            enc = {"region": {"regionType": "mapbox-v4-admin", **nivel}, "color": cor}
            return {"name": nome, "queries": self._query(ds, [campo, self._campo_med(m)]),
                    "spec": {"version": 1, "widgetType": "choropleth-map", "encodings": enc, "frame": self._frame(titulo)}}
        raise AssertionError(tipo)

    @staticmethod
    def _geografia(dims):
        """Escolhe a camada do mapa pelos campos: lat/long -> pontos; UF ou país -> regiões."""
        lat = next((d for d in dims if GEO_LAT.search(d["coluna"])), None)
        lon = next((d for d in dims if GEO_LON.search(d["coluna"])), None)
        if lat and lon:
            return {"tipo": "pontos", "lat": lat, "lon": lon}
        for tipo, rx in (("uf_sigla", GEO_UF_SIGLA), ("uf_nome", GEO_UF_NOME), ("pais", GEO_PAIS)):
            d = next((d for d in dims if rx.search(d["coluna"])), None)
            if d:
                return {"tipo": tipo, "regiao": d}
        return None

    def _filtros(self, obj, pasta_id, mvs_da_pasta):
        """Filter pane vira um filtro por dimensão, ligado a todos os datasets da pasta que têm o campo."""
        widgets, problemas = [], []
        for d in obj.get("dimensoes") or []:
            campo = d.get("campo") if isinstance(d, dict) else d
            rotulo = (d.get("rotulo") if isinstance(d, dict) else None) or campo
            col = nome_campo(campo or "")
            alvos = [mv for mv in mvs_da_pasta if col in self.colunas_mv.get(mv, set())]
            if not col or not alvos:
                problemas.append(f"filtro '{rotulo}' sem metric view na pasta que tenha a coluna {col}")
                continue
            queries, campos_enc = [], []
            for mv in alvos:
                ds = self._dataset(mv)
                q = f"f_{col}_{ds}"[:60]
                queries.append({"name": q, "query": {"datasetName": ds, "fields": [{"name": col, "expression": f"`{col}`"}],
                                                     "disaggregated": False}})
                campos_enc.append({"fieldName": col, "displayName": rotulo, "queryName": q})
            tipo = "filter-date-range-picker" if col in self.periodo else "filter-multi-select"
            widgets.append({"name": nome_widget(pasta_id, obj.get("id") or "filtro", col),
                            "queries": queries,
                            "spec": {"version": 2, "widgetType": tipo, "encodings": {"fields": campos_enc},
                                     "frame": {"showTitle": True, "title": rotulo}}})
        return widgets, problemas

    @staticmethod
    def _texto(linhas):
        return {"multilineTextboxSpec": {"lines": linhas}}

    # ------------------------------------------------------------ layout
    def _posicao(self, obj, grade, min_h, largura_padrao):
        p = obj.get("posicao") or {}
        cols = grade.get("colunas", COLUNAS_GRADE)
        f = self.op["fator_altura"]
        if {"col", "row", "colspan", "rowspan"} <= set(p):
            x = min(11, int(p["col"] * 12 // cols))
            w = max(1, min(12 - x, round(p["colspan"] * 12 / cols)))
            return {"x": x, "y": round(p["row"] * f), "width": w, "height": max(round(p["rowspan"] * f), min_h)}
        return {"x": None, "y": None, "width": largura_padrao, "height": min_h}

    @staticmethod
    def _acomodar(itens, topo):
        """Encaixa sem sobreposição. Objetos sem posição vão para o fim, lado a lado."""
        colocados = []
        def colide(a, b):
            return a["x"] < b["x"] + b["width"] and b["x"] < a["x"] + a["width"] and a["y"] < b["y"] + b["height"] and b["y"] < a["y"] + a["height"]
        com = sorted([i for i in itens if i["position"]["x"] is not None], key=lambda i: (i["position"]["y"], i["position"]["x"]))
        sem = [i for i in itens if i["position"]["x"] is None]
        for i in com:
            p = i["position"]
            p["y"] += topo
            while True:
                bate = [c["position"] for c in colocados if colide(p, c["position"])]
                if not bate:
                    break
                p["y"] = max(b["y"] + b["height"] for b in bate)
            colocados.append(i)
        base = max([c["position"]["y"] + c["position"]["height"] for c in colocados] + [topo])
        x = 0
        linha_h = 0
        for i in sem:
            p = i["position"]
            if x + p["width"] > 12:
                base, x, linha_h = base + linha_h, 0, 0
            p["x"], p["y"] = x, base
            x += p["width"]
            linha_h = max(linha_h, p["height"])
            colocados.append(i)
        return colocados

    # ------------------------------------------------------------ app inteiro
    def converter(self):
        paginas = []
        grade = self.pastas.get("grade") or {}
        for n, pasta in enumerate(self.pastas["pastas"], 1):
            pid = pasta.get("id") or f"p{n:02d}"
            itens, filtros_pendentes = [], []
            mvs = []
            for obj in pasta.get("objetos") or []:
                tipo_q = str(obj["tipo"]).strip().lower()
                oid = obj.get("id") or nome_widget(obj.get("titulo") or tipo_q)
                titulo = obj.get("titulo") or ""
                reg = {"app": self.app, "pasta": pasta["titulo"], "objeto_id": oid, "tipo_qlik": tipo_q, "titulo": titulo,
                       "widget": None, "metric_view": None, "medidas": [], "dimensoes": [], "status": "nao_convertido",
                       "observacao": None, "consulta_teste": None}
                self.objetos.append(reg)
                tipo, min_h = TIPOS.get(tipo_q, (None, 4))
                if tipo is None:
                    reg["observacao"] = SEM_EQUIVALENTE.get(tipo_q, f"tipo Qlik '{tipo_q}' sem equivalente automático (extensão ou objeto personalizado)")
                    if self.op["marcar_pendencias"]:
                        itens.append({"widget": {"name": nome_widget(pid, oid, "pendente"), **self._texto(
                            [f"**{titulo or tipo_q}** · objeto Qlik `{tipo_q}` não convertido\n", "\n", reg["observacao"]])},
                            "position": self._posicao(obj, grade, 3, 6), "_reg": reg})
                    continue
                if tipo == "text":
                    texto = str(obj.get("texto") or titulo or "")
                    reg.update(widget="text", status="convertido")
                    if "$(" in texto or texto.lstrip().startswith("="):
                        reg.update(status="convertido_com_ressalva", observacao="o texto tem expressões Qlik, que aparecem como texto fixo")
                    itens.append({"widget": {"name": nome_widget(pid, oid), **self._texto([texto])},
                                  "position": self._posicao(obj, grade, min_h, 12), "_reg": reg})
                    continue
                if tipo == "filtro":
                    filtros_pendentes.append((obj, reg, min_h))
                    continue
                meds, prob_m, ressalvas = self._medidas(obj)
                mv = meds[0]["metric_view"] if meds else None
                dims, prob_d = self._dimensoes(obj, mv)
                problemas = prob_m + prob_d
                if tipo == "counter" and len(meds) > 1:
                    ressalvas.append("KPI com mais de uma medida: só a primeira foi usada")
                if tipo_q == "combochart":
                    ressalvas.append("combo do Qlik recriado como barras agrupadas; revise eixos secundários")
                faltou = (not meds or (tipo in ("bar", "line", "pie", "mapa") and not dims)
                          or (tipo == "pivot" and len(dims) < 1) or (tipo == "table" and not (dims or meds)))
                bloqueio = self.op.get("bloqueados", {}).get((pasta["titulo"], oid))
                if faltou or bloqueio:
                    if bloqueio:
                        reg["status"] = "falhou"
                    reg["observacao"] = bloqueio or "; ".join(problemas) or "objeto sem medidas ou dimensões suficientes"
                    if tipo == "mapa" and not bloqueio:
                        reg["observacao"] += ("; para virar mapa, a metric view precisa ter UF ou país (choropleth) "
                                              "ou latitude/longitude (symbol-map)")
                    if self.op["marcar_pendencias"]:
                        itens.append({"widget": {"name": nome_widget(pid, oid, "pendente"), **self._texto(
                            [f"**{titulo or tipo_q}** · objeto Qlik `{tipo_q}` não convertido\n", "\n", reg["observacao"]])},
                            "position": self._posicao(obj, grade, 3, 6), "_reg": reg})
                    continue
                if tipo == "pie" and len(dims) > 1:
                    ressalvas.append("pizza com mais de uma dimensão: só a primeira foi usada")
                    dims = dims[:1]
                if tipo == "mapa":
                    loc = obj.get("localizacao") or {}
                    if loc:   # camada de pontos do Qlik: dimensão + campos de latitude/longitude
                        extra, prob_l = self._dimensoes({"dimensoes": [loc.get("latitude"), loc.get("longitude")]}, mv)
                        problemas += prob_l
                        dims = dims + extra
                    geo = self._geografia(dims)
                    if len(meds) > 1:
                        ressalvas.append("mapa com mais de uma medida: só a primeira colore o mapa")
                    if geo:
                        obj = {**obj, "_geo": geo}
                        dims = [geo["lat"], geo["lon"]] if geo["tipo"] == "pontos" else [geo["regiao"]]
                        if geo["tipo"] == "uf_sigla":
                            ressalvas.append(f"UF em sigla ({geo['regiao']['coluna']}) mapeada como BR-<sigla>; confira estados sem cor")
                    else:
                        tipo = "bar"
                        dims = dims[:1]
                        ressalvas.append(f"o mapa usa {dims[0]['coluna']}, que não é campo geográfico: virou gráfico de barras. "
                                         "Para mapa, traga ao Gold a UF ou o país (choropleth) ou latitude/longitude (pontos)")
                    meds = meds[:1]
                ds = self._dataset(mv)
                mvs.append(mv)
                nome = nome_widget(pid, oid)
                w = self._widget(tipo, nome, titulo, ds, dims, meds, obj)
                reg.update(widget=w["spec"]["widgetType"], metric_view=mv, medidas=[m["medida"] for m in meds], dimensoes=[d["coluna"] for d in dims],
                           status="convertido_com_ressalva" if (problemas or ressalvas) else "convertido",
                           observacao="; ".join(problemas + ressalvas) or None,
                           consulta_teste=self.consulta_teste(mv, [] if tipo == "counter" else dims, meds[:1] if tipo == "counter" else meds))
                itens.append({"widget": w, "position": self._posicao(obj, grade, min_h, 12 if tipo in ("table", "pivot") else 6), "_reg": reg})
            mvs = list(dict.fromkeys(mvs))
            for obj, reg, min_h in filtros_pendentes:
                ws, problemas = self._filtros(obj, pid, mvs)
                if not ws:
                    reg["observacao"] = "; ".join(problemas) or "filtro sem dimensões"
                    continue
                reg.update(widget="filtro", status="convertido_com_ressalva" if problemas else "convertido",
                           dimensoes=[f["spec"]["encodings"]["fields"][0]["fieldName"] for f in ws],
                           observacao="; ".join(problemas) or None)
                base = self._posicao(obj, grade, min_h, 12)
                largura = base["width"]
                # filter pane vertical do Qlik vira filtros lado a lado dentro do mesmo espaço
                cada = max(2, largura // max(1, len(ws))) if base["x"] is not None else 3
                for k, wf in enumerate(ws):
                    pos = dict(base)
                    if base["x"] is not None:
                        pos["x"] = min(11, base["x"] + k * cada)
                        pos["width"] = max(1, min(cada, 12 - pos["x"]))
                        pos["height"] = 2
                    else:
                        pos["width"] = cada
                    itens.append({"widget": wf, "position": pos, "_reg": reg})
            cabecalho = [f"## {pasta['titulo']}\n"]
            if pasta.get("descricao"):
                cabecalho += ["\n", pasta["descricao"]]
            topo = {"widget": {"name": nome_widget(pid, "titulo"), **self._texto(cabecalho)},
                    "position": {"x": 0, "y": 0, "width": 12, "height": 2 if pasta.get("descricao") else 1}}
            layout = [topo] + [{"widget": i["widget"], "position": i["position"]} for i in self._acomodar(itens, topo["position"]["height"])]
            paginas.append({"name": nome_widget(pid)[:40] or f"p{n:02d}", "displayName": pasta["titulo"][:60],
                            "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": layout})
        painel = {"datasets": list(self.datasets.values()), "pages": paginas, "uiSettings": {"theme": copy.deepcopy(TEMA)}}
        return painel, self.objetos

    def nome_exibicao(self):
        return f"{self.op['prefixo_nome']}{self.pastas.get('titulo') or self.app}"


def resumo(objetos):
    total = len(objetos)
    conv = sum(o["status"] == "convertido" for o in objetos)
    ress = sum(o["status"] == "convertido_com_ressalva" for o in objetos)
    falhas = sum(o["status"] == "falhou" for o in objetos)
    return {"objetos": total, "convertidos": conv, "com_ressalva": ress, "falharam": falhas,
            "nao_convertidos": total - conv - ress - falhas,
            "cobertura": round((conv + ress) / total, 4) if total else 0.0}


def validar_estrutura(painel):
    """Regras que, se violadas, fazem o AI/BI recusar ou quebrar o dashboard."""
    erros = []
    nomes_ds = {d["name"] for d in painel.get("datasets", [])}
    for pg in painel.get("pages", []):
        if pg.get("pageType") != "PAGE_TYPE_CANVAS" or pg.get("layoutVersion") != "GRID_V1":
            erros.append(f"página {pg.get('name')}: pageType/layoutVersion")
        vistos = set()
        for item in pg.get("layout", []):
            w, p = item["widget"], item["position"]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,60}", w["name"]):
                erros.append(f"nome de widget inválido: {w['name']}")
            if w["name"] in vistos:
                erros.append(f"widget repetido na página {pg['name']}: {w['name']}")
            vistos.add(w["name"])
            if p["x"] < 0 or p["width"] < 1 or p["x"] + p["width"] > 12 or p["height"] < 1:
                erros.append(f"posição inválida em {w['name']}: {p}")
            for q in w.get("queries", []):
                if q["query"]["datasetName"] not in nomes_ds:
                    erros.append(f"{w['name']}: dataset {q['query']['datasetName']} inexistente")
            spec = w.get("spec")
            if spec and not spec["widgetType"].startswith("filter"):
                campos = {f["name"] for q in w["queries"] for f in q["query"]["fields"]}
                for nome in _field_names(spec.get("encodings", {})):
                    if nome not in campos:
                        erros.append(f"{w['name']}: encoding {nome} sem campo correspondente na query")
            elif spec:
                queries = {q["name"] for q in w["queries"]}
                for f in spec["encodings"]["fields"]:
                    if f["queryName"] not in queries:
                        erros.append(f"{w['name']}: filtro aponta para query {f['queryName']} inexistente")
        layout = pg.get("layout", [])
        for i, a in enumerate(layout):
            for b in layout[i + 1:]:
                pa, pb = a["position"], b["position"]
                if pa["x"] < pb["x"] + pb["width"] and pb["x"] < pa["x"] + pa["width"] and pa["y"] < pb["y"] + pb["height"] and pb["y"] < pa["y"] + pa["height"]:
                    erros.append(f"sobreposição entre {a['widget']['name']} e {b['widget']['name']}")
    return erros


def _field_names(enc):
    if isinstance(enc, dict):
        for k, v in enc.items():
            if k == "fieldName":
                yield v
            else:
                yield from _field_names(v)
    elif isinstance(enc, list):
        for v in enc:
            yield from _field_names(v)


def so_visual(original, novo):
    """Divergências fora da apresentação entre o JSON do passo 09 e uma versão ajustada visualmente.
    Lista vazia = datasets, consultas, campos e tipos de widget preservados."""
    erros = []
    if original.get("datasets") != novo.get("datasets"):
        erros.append("datasets alterados")
    pag_o = {p["name"]: p for p in original.get("pages", [])}
    pag_n = {p["name"]: p for p in novo.get("pages", [])}
    if set(pag_o) != set(pag_n):
        erros.append(f"páginas diferentes: faltam {sorted(set(pag_o) - set(pag_n))}, sobram {sorted(set(pag_n) - set(pag_o))}")
    for nome in sorted(set(pag_o) & set(pag_n)):
        wo = {i["widget"]["name"]: i["widget"] for i in pag_o[nome].get("layout", [])}
        wn = {i["widget"]["name"]: i["widget"] for i in pag_n[nome].get("layout", [])}
        if set(wo) != set(wn):
            erros.append(f"{nome}: widgets diferentes: faltam {sorted(set(wo) - set(wn))}, sobram {sorted(set(wn) - set(wo))}")
        for w in sorted(set(wo) & set(wn)):
            a, b = wo[w], wn[w]
            if a.get("queries") != b.get("queries"):
                erros.append(f"{nome}/{w}: consultas alteradas")
            sa, sb = a.get("spec") or {}, b.get("spec") or {}
            if sa.get("widgetType") != sb.get("widgetType") or sa.get("version") != sb.get("version"):
                erros.append(f"{nome}/{w}: tipo ou versão do widget alterados")
            if sorted(_field_names(sa.get("encodings", {}))) != sorted(_field_names(sb.get("encodings", {}))):
                erros.append(f"{nome}/{w}: campos das encodings alterados")
            if sorted(_valores(sa.get("encodings", {}), "queryName")) != sorted(_valores(sb.get("encodings", {}), "queryName")):
                erros.append(f"{nome}/{w}: ligação dos filtros alterada")
            if "multilineTextboxSpec" in a and "multilineTextboxSpec" not in b:
                erros.append(f"{nome}/{w}: texto virou outro tipo de widget")
            if sb.get("widgetType") == "counter" and "color" in (sb.get("encodings", {}).get("value") or {}):
                erros.append(f"{nome}/{w}: counter não aceita cor por widget")
    erros += [e for e in validar_estrutura(novo) if e not in validar_estrutura(original)]
    return erros


def _valores(enc, chave):
    if isinstance(enc, dict):
        for k, v in enc.items():
            if k == chave:
                yield v
            else:
                yield from _valores(v, chave)
    elif isinstance(enc, list):
        for v in enc:
            yield from _valores(v, chave)


if __name__ == "__main__":
    import sys
    if len(sys.argv) != 4 or sys.argv[1] != "conferir":
        sys.exit("uso: python qlik_dashboard.py conferir <gerado.lvdash.json> <ajustado.lvdash.json>")
    with open(sys.argv[2], encoding="utf-8") as f1, open(sys.argv[3], encoding="utf-8") as f2:
        problemas = so_visual(json.load(f1), json.load(f2))
    for p in problemas:
        print(p)
    sys.exit(1 if problemas else 0)
