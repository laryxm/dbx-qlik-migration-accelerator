"""Leitura e validação da entrada antes de executar, sem Spark nem SDK.

O app chama `analisar` com o conteúdo dos scripts e JSONs e com o início de cada QVD.
O resultado diz o que foi entendido (apps, scripts, QVDs, pastas), desenha a linhagem
prevista e lista, para o escopo escolhido, o que bloqueia a execução e o que é só aviso.
A cópia em app/qlik_entrada.py é verificada pela suíte de testes.
"""
import json
import re

import qlik_dashboard as qd
import qlik_parser as qp

ESCOPOS = {
    "dados": "Fluxo de dados",
    "completo": "Fluxo de dados e dashboards",
    "dashboards": "Só dashboards",
}
TODOS = ["01_preparar_ambiente", "02_simular_ambiente_qlik", "03_inventario_triagem", "04_linhagem",
         "05_conversao_ia", "06_publicar", "07_semantica_seguranca", "08_paridade", "09_dashboards_aibi"]
POR_ESCOPO = {
    "dados": TODOS[:8],
    "completo": TODOS,
    "dashboards": ["01_preparar_ambiente", "02_simular_ambiente_qlik", "04_linhagem", "07_semantica_seguranca",
                   "08_paridade", "09_dashboards_aibi"],
}
# Dados que alimentam cada escopo. "qvd" = POC: os próprios QVDs viram tabelas na área do acelerador.
ESTRATEGIAS = {
    "dados": ("planejar", "existente", "qvd"),
    "completo": ("planejar", "existente", "qvd"),
    "dashboards": ("existente", "qvd"),
}
SO_COM_DADOS = {"05_conversao_ia", "06_publicar", "07_semantica_seguranca", "08_paridade", "09_dashboards_aibi"}


def escopo_de(cfg):
    e = ((cfg or {}).get("ambiente") or {}).get("escopo") or "completo"
    if e not in ESCOPOS:
        raise ValueError(f"Escopo de migração desconhecido: {e}. Use {', '.join(ESCOPOS)}.")
    return e


def passos_permitidos(escopo, modo, estrategia):
    """Passos que podem rodar. Na demo os dados são gerados; no desenvolvimento dependem da estratégia."""
    passos = list(POR_ESCOPO[escopo])
    if modo != "demo":
        # no desenvolvimento, o 02 só roda para carregar os QVDs como tabelas (POC)
        if estrategia != "qvd":
            passos = [p for p in passos if p != "02_simular_ambiente_qlik"]
        if estrategia == "planejar":
            # 05 roda só como plano de ingestão; o resto depende de dados no Bronze
            passos = [p for p in passos if p not in SO_COM_DADOS or p == "05_conversao_ia"]
    return passos


def destino_qvd(qvd, papel, produzido, conv, bronze_fqn, catalogo, sch_gold, sch_silver):
    """Mesma regra do passo 04: extração vai para o Bronze com o nome da tabela de origem; o resto, Silver ou Gold."""
    conv = conv or {}
    if papel == "extract":
        bancos = [f[1] for f in produzido.get("fontes", []) if f[0] == "BANCO"]
        if not bancos:
            return "bronze", None
        tabela = bancos[0].split(".")[-1]
        for pref in conv.get("prefixos_tabela_origem_remover", ["TB_"]):
            if tabela.upper().startswith(pref.upper()):
                tabela = tabela[len(pref):]
        return "bronze", f"{bronze_fqn}.{conv.get('prefixo_tabela_bronze', 'bronze_erp_')}{qp.snake(tabela)}"
    base = qvd[:-4]
    gold = base.lower().startswith(tuple(x.lower() for x in conv.get("prefixos_qvd_gold", ["fato", "dim"])))
    camada = "gold" if gold else "silver"
    return camada, f"{catalogo}.{sch_gold if gold else sch_silver}.{qp.snake(base)}"


def situacao_qvd(info):
    """'ausente', 'invalido', 'cabecalho' (só o XML) ou 'completo' (com linhas)."""
    if not info:
        return "ausente", None
    inicio, total = info.get("inicio") or b"", int(info.get("bytes") or 0)
    fim = qp.fim_cabecalho_qvd(inicio)
    if fim < 0:
        return "invalido", None
    try:
        h = qp.parse_qvd_header_bytes(inicio)
    except Exception:
        return "invalido", None
    registros = h.get("registros") or 0
    # depois do XML vem um separador e a tabela de símbolos; só cabeçalho termina logo após o XML
    return ("completo" if total > fim + 16 or registros == 0 else "cabecalho"), h


class Analise:
    def __init__(self, scripts, jsons, qvds, csvs, escopo, estrategia, modo, conv=None, nomes=None):
        self.scripts_txt, self.jsons, self.qvds_info = scripts, jsons, qvds
        self.csvs = set(csvs)
        self.escopo, self.estrategia, self.modo = escopo, estrategia, modo
        self.conv = conv or {}
        self.nomes = nomes or {"bronze": "<bronze>", "catalogo": "<catalogo>", "gold": "<gold>", "silver": "<silver>"}
        self.req = []

    def _r(self, grupo, item, ok, nivel, mensagem):
        self.req.append({"grupo": grupo, "item": item, "ok": bool(ok), "nivel": "ok" if ok else nivel, "mensagem": mensagem})

    def executar(self):
        demo = self.modo == "demo"
        analises, erros = {}, {}
        for nome, txt in sorted(self.scripts_txt.items()):
            try:
                analises[nome] = qp.parse_script(nome, txt)
            except Exception as e:
                erros[nome] = str(e)[:200]
        headers = {}
        situacao = {}
        for arq, info in sorted(self.qvds_info.items()):
            s, h = situacao_qvd(info)
            situacao[arq] = s
            if h:
                headers[arq] = h
        try:
            analises, headers = qp.vincular_versoes(analises, headers)
        except Exception as e:
            erros["(versões de QVD)"] = str(e)[:200]
        produtor = {}
        for a in analises.values():
            for p in a["qvds_produzidos"]:
                produtor[p["qvd"]] = (a["script"], a["papel"], p)
        consumidores = {}
        for a in analises.values():
            for q in a["qvds_lidos"]:
                if produtor.get(q, (None,))[0] != a["script"]:
                    consumidores.setdefault(q, []).append(a["script"])
        apps_scripts = sorted(n for n, a in analises.items() if a["papel"] == "app")

        medidas, pastas, json_erros = {}, {}, {}
        for arq, txt in sorted(self.jsons.items()):
            try:
                if arq.endswith("_medidas.json"):
                    j = json.loads(txt)
                    medidas[j.get("app") or arq[:-len("_medidas.json")]] = j
                elif arq.endswith("_pastas.json"):
                    j = qd.carregar_pastas(txt)
                    pastas[j["app"]] = j
            except Exception as e:
                json_erros[arq] = str(e)[:200]
        self._validar(analises, erros, produtor, consumidores, apps_scripts, situacao, headers, medidas, pastas, json_erros, demo)
        qvds = []
        todos = set(produtor) | set(consumidores)
        for q in sorted(todos):
            script, papel, p = produtor.get(q, (None, None, {}))
            if script:
                camada, destino = destino_qvd(q, papel, p, self.conv, self.nomes["bronze"], self.nomes["catalogo"],
                                              self.nomes["gold"], self.nomes["silver"])
            elif self.escopo == "dashboards":
                # só dashboards: o QVD que o app lê é tabela do modelo, mesmo sem o script que o grava
                camada, destino = "gold", (f"{self.nomes['modelo']}.{qp.snake(q[:-4])}" if self.nomes.get("modelo")
                                           else f"{self.nomes['catalogo']}.{self.nomes['gold']}.{qp.snake(q[:-4])}")
            else:
                camada, destino = None, None
            fisico = p.get("qvd_fisico", q) if script else q
            qvds.append({"qvd": q, "produtor": script, "papel": papel, "camada": camada, "destino": destino,
                         "consumido_por": sorted(consumidores.get(q, [])), "arquivo": situacao.get(fisico, "ausente"),
                         "registros": (headers.get(fisico) or {}).get("registros")})
        apps = []
        for app in sorted(set(apps_scripts) | set(medidas) | set(pastas)):
            pj = pastas.get(app)
            apps.append({"app": app, "script": app in analises, "medidas": len((medidas.get(app) or {}).get("medidas_mestras", [])) if app in medidas else None,
                         "pastas": len(pj["pastas"]) if pj else None, "objetos": sum(len(x.get("objetos") or []) for x in pj["pastas"]) if pj else 0,
                         "titulo": (pj or {}).get("titulo") or app,
                         "qvds_lidos": sorted(analises[app]["qvds_lidos"]) if app in analises else [],
                         "section_access": bool(analises.get(app, {}).get("section_access"))})
        scripts = [{"script": n, "papel": a["papel"], "produz": sorted(p["qvd"] for p in a["qvds_produzidos"]),
                    "le": sorted(a["qvds_lidos"]), "classe": a["classe"], "alertas": len(a["alertas"])} for n, a in sorted(analises.items())]
        bloqueios = [r["mensagem"] for r in self.req if r["nivel"] == "bloqueio"]
        avisos = [r["mensagem"] for r in self.req if r["nivel"] == "aviso"]
        return {"escopo": self.escopo, "escopo_rotulo": ESCOPOS[self.escopo], "estrategia": self.estrategia,
                "passos": passos_permitidos(self.escopo, self.modo, self.estrategia),
                "requisitos": self.req, "bloqueios": bloqueios, "avisos": avisos, "ok": not bloqueios,
                "apps": apps, "scripts": scripts, "qvds": qvds,
                "faltando_produtor": sorted(q for q in consumidores if q not in produtor),
                "mermaid": mermaid(analises, produtor, consumidores, pastas, self.escopo)}

    def _validar(self, analises, erros, produtor, consumidores, apps_scripts, situacao, headers, medidas, pastas, json_erros, demo):
        G = "Arquivos"
        dados = self.escopo in ("dados", "completo")
        dash = self.escopo in ("completo", "dashboards")
        if demo and not analises:
            self._r(G, "Amostra da demonstração", True, "ok", "A amostra fictícia é copiada pelo passo 01 e os QVDs são gerados pelo passo 02.")
            return
        self._r(G, "Load scripts (.qvs)", bool(analises), "bloqueio",
                f"{len(analises)} script(s) lidos." if analises else "Nenhum script .qvs na entrada. Envie o script do app e os que gravam os QVDs que ele usa.")
        for nome, erro in erros.items():
            self._r(G, f"{nome}.qvs", False, "bloqueio", f"O script não pôde ser lido ({erro}). Corrija ou envie de novo.")
        for arq, erro in json_erros.items():
            self._r(G, arq, False, "bloqueio", f"JSON inválido: {erro}")
        for arq, s in situacao.items():
            if s == "invalido":
                self._r(G, arq, False, "bloqueio", f"{arq} não tem cabeçalho QVD legível. Exporte o arquivo de novo.")
        if dados:
            tem_inv = any("invent" in c.lower() for c in self.csvs)
            self._r("Fluxo de dados", "Inventário de QVDs", tem_inv or demo, "bloqueio",
                    "Inventário encontrado." if tem_inv else "Falta o inventario*.csv (nome, espaco, linhas, tamanho_bytes, atualizado_em). A triagem (passo 03) depende dele.")
            self._r("Fluxo de dados", "Scripts que gravam QVDs", bool(produtor), "bloqueio",
                    f"{len(produtor)} QVD(s) gravados por STORE." if produtor else "Nenhum STORE reconhecido. Envie os scripts de extração e transformação que gravam os QVDs do app.")
            for q in sorted(q for q in consumidores if q not in produtor):
                self._r("Fluxo de dados", q, False, "bloqueio",
                        f"{q} é lido por {', '.join(sorted(consumidores[q]))}, mas nenhum script enviado grava esse arquivo. Envie o script que faz o STORE de {q}.")
            for q, (script, papel, p) in sorted(produtor.items()):
                fisico = p.get("qvd_fisico", q)
                if not p.get("versao_final", True):
                    continue
                s = situacao.get(fisico, "ausente")
                if s == "ausente" and not demo:
                    self._r("Fluxo de dados", fisico, False, "aviso",
                            f"Sem cabeçalho de {fisico}: a conversão usa os campos do script e o objeto vai para revisão humana. Envie ao menos o cabeçalho.")
            if self.estrategia == "qvd" and not demo:
                for q, (script, papel, p) in sorted(produtor.items()):
                    if papel == "extract" and consumidores.get(q):
                        fisico = p.get("qvd_fisico", q)
                        s = situacao.get(fisico, "ausente")
                        self._r("Dados da POC", fisico, s == "completo", "bloqueio",
                                f"{fisico} completo: vira tabela do Bronze." if s == "completo" else
                                f"Para usar os QVDs como Bronze, envie {fisico} completo (com as linhas), não só o cabeçalho.")
            gold_app = [q for a in apps_scripts for q in analises[a]["qvds_lidos"]]
            if not demo and self.estrategia != "planejar":
                for q in sorted(set(gold_app)):
                    fisico = produtor.get(q, (None, None, {}))[2].get("qvd_fisico", q)
                    if situacao.get(fisico) != "completo":
                        self._r("Paridade", fisico, False, "aviso",
                                f"Sem o {fisico} completo, a paridade linha a linha (N1 a N3) deste objeto não roda.")
        if self.escopo == "dashboards":
            self._r("Dashboards", "Script do app", bool(apps_scripts), "bloqueio",
                    "Script do app encontrado." if apps_scripts else "Envie o .qvs do app: é dele que saem as tabelas, os campos e o Section Access dos dashboards.")
            if self.estrategia == "qvd" and not demo:
                for q in sorted({q for a in apps_scripts for q in analises[a]["qvds_lidos"]}):
                    fisico = produtor.get(q, (None, None, {}))[2].get("qvd_fisico", q)
                    s = situacao.get(fisico, "ausente")
                    self._r("Dados da POC", fisico, s == "completo", "bloqueio",
                            f"{fisico} completo: vira tabela do modelo." if s == "completo" else
                            f"Para montar o modelo a partir dos QVDs, envie {fisico} completo, com as linhas.")
        if dash:
            if not apps_scripts and not pastas:
                self._r("Dashboards", "Apps", False, "bloqueio", "Nenhum app encontrado. Envie o .qvs do app, o _medidas.json e o _pastas.json.")
            for app in sorted(set(apps_scripts) | set(pastas) | set(medidas)):
                if app not in analises:
                    self._r("Dashboards", app, False, "bloqueio", f"Há JSON do app {app}, mas falta o script {app}.qvs (o nome-base precisa ser o mesmo do campo 'app').")
                    continue
                m = medidas.get(app)
                self._r("Dashboards", f"{app}_medidas.json", bool(m), "bloqueio",
                        f"{len(m.get('medidas_mestras', []))} medida(s) mestra(s)." if m else
                        f"Para migrar também os dashboards de {app}, envie {app}_medidas.json com as medidas mestras.")
                p = pastas.get(app)
                self._r("Dashboards", f"{app}_pastas.json", bool(p), "bloqueio",
                        f"{len(p['pastas'])} pasta(s), {sum(len(x.get('objetos') or []) for x in p['pastas'])} objeto(s)." if p else
                        f"Para migrar também os dashboards de {app}, envie {app}_pastas.json com as pastas e os objetos.")
                if m and p:
                    qids = {x["qId"] for x in m.get("medidas_mestras", [])}
                    titulos = {x["title"].casefold() for x in m.get("medidas_mestras", [])}
                    exprs = {qd.normalizar_expr(x["expression"]) for x in m.get("medidas_mestras", [])}
                    faltam, inline = set(), set()
                    for pasta in p["pastas"]:
                        for o in pasta.get("objetos") or []:
                            for ref in o.get("medidas") or []:
                                ref = {"ref": ref} if isinstance(ref, str) else ref
                                if ref.get("ref") or ref.get("libraryId"):
                                    if (ref.get("ref") or ref.get("libraryId")) not in qids:
                                        faltam.add(ref.get("ref") or ref.get("libraryId"))
                                elif ref.get("expressao") or ref.get("expression"):
                                    if qd.normalizar_expr(ref.get("expressao") or ref.get("expression")) not in exprs:
                                        inline.add(ref.get("expressao") or ref.get("expression"))
                                elif ref.get("titulo") and ref["titulo"].casefold() not in titulos:
                                    faltam.add(ref["titulo"])
                    if faltam:
                        self._r("Dashboards", f"{app}: medidas das pastas", False, "bloqueio",
                                f"As pastas usam medidas que não estão no _medidas.json: {', '.join(sorted(faltam))}. Exporte as medidas mestras de novo.")
                    if inline:
                        self._r("Dashboards", f"{app}: medidas inline", False, "aviso",
                                f"{len(inline)} medida(s) escritas no próprio objeto, sem medida mestra igual ({', '.join(sorted(inline))[:160]}). Esses widgets saem sem elas.")
        for app, m in sorted(medidas.items()):
            for h in m.get("hypercubes_exportados", []) or []:
                if h.get("arquivo") and h["arquivo"] not in self.csvs and not demo:
                    self._r("Paridade", h["arquivo"], False, "aviso",
                            f"{h['arquivo']} está listado em {app}_medidas.json, mas não foi enviado. A paridade N4 dessas medidas não roda.")
        if self.escopo == "dados" and not medidas:
            self._r("Fluxo de dados", "Medidas mestras", False, "aviso",
                    "Sem _medidas.json, o passo 07 não cria metric views e a paridade N4 não roda.")


def analisar(scripts, jsons, qvds, csvs, escopo="completo", estrategia="existente", modo="cliente", conv=None, nomes=None):
    if escopo not in ESCOPOS:
        raise ValueError(f"Escopo desconhecido: {escopo}")
    if estrategia not in ESTRATEGIAS[escopo] and modo != "demo":
        raise ValueError(f"No escopo {ESCOPOS[escopo]}, os dados podem vir de: {', '.join(ESTRATEGIAS[escopo])}.")
    return Analise(scripts, jsons, qvds, csvs, escopo, estrategia, modo, conv, nomes).executar()


def validar_modelo_existente(qvds_app, tabelas, campos_medidas):
    """Só dashboards com modelo já no Databricks: cada QVD do app precisa de uma tabela com o mesmo nome
    normalizado, e os campos das medidas mestras precisam existir nessas tabelas."""
    req = []
    cols = {t.lower(): {c.lower() for c in cs} for t, cs in tabelas.items()}
    todas = set().union(*cols.values()) if cols else set()
    for q in sorted(set(qvds_app)):
        t = qp.snake(q[:-4])
        req.append({"grupo": "Modelo no Databricks", "item": q, "ok": t in cols, "nivel": "ok" if t in cols else "bloqueio",
                    "mensagem": f"{q} → tabela {t}." if t in cols else f"Não há tabela {t} no schema informado para o {q} que o app lê."})
    faltam = sorted({c for c in (qp.nome_campo(x) for x in campos_medidas) if c not in todas})
    if cols:
        req.append({"grupo": "Modelo no Databricks", "item": "Campos das medidas", "ok": not faltam, "nivel": "ok" if not faltam else "bloqueio",
                    "mensagem": "Todos os campos usados pelas medidas existem nas tabelas." if not faltam else
                    f"Campos usados pelas medidas que não existem nas tabelas: {', '.join(faltam)}."})
    return req


def campos_das_medidas(medidas_json):
    campos = []
    for m in (medidas_json or {}).get("medidas_mestras", []):
        expr = re.sub(r"\{<.*?>\}", " ", m.get("expression") or "")      # Set Analysis é filtro, não campo agregado
        expr = re.sub(r"\$\(=.*?\)", " ", expr)
        campos += [c for c in qp.refs_campos(expr) if c.upper() not in ("DISTINCT", "TOTAL")]
    return list(dict.fromkeys(campos))


def _no(x):
    return "n_" + "".join(ch if ch.isalnum() else "_" for ch in x)


def mermaid(analises, produtor, consumidores, pastas, escopo):
    linhas, vistos = ["flowchart LR"], set()
    def aresta(o, d):
        if (o, d) not in vistos:
            vistos.add((o, d))
            linhas.append(f"  {o} --> {d}")
    for q, (script, papel, p) in produtor.items():
        for tipo, origem in [tuple(f[:2]) for f in p.get("fontes", [])]:
            if tipo == "BANCO":
                aresta(f'{_no(origem)}[("{origem}")]', f'{_no(q)}["{q}"]')
            elif tipo == "QVD":
                aresta(f'{_no(origem)}["{origem}"]', f'{_no(q)}["{q}"]')
    for q, scripts in consumidores.items():
        for s in scripts:
            if analises.get(s, {}).get("papel") == "app":
                aresta(f'{_no(q)}["{q}"]', f'{_no(s)}{{{{"{s}"}}}}')
    if escopo in ("completo", "dashboards"):
        for app, pj in pastas.items():
            n = len(pj["pastas"])
            rot = f"Dashboard AI/BI: {pj.get('titulo') or app} ({n} página{'s' if n != 1 else ''})"
            aresta(f'{_no(app)}{{{{"{app}"}}}}', f'{_no("dash_" + app)}(["{rot}"])')
            linhas.append(f"  style {_no('dash_' + app)} fill:#E5DBFF,color:#1B3139")
    for q in consumidores:
        if q not in produtor:
            linhas.append(f'  style {_no(q)} fill:#FFE3E3,stroke:#C2255C,stroke-dasharray:4 3,color:#1B3139')
    for q, (script, papel, p) in produtor.items():
        cor = {"extract": "#E8C9A6"}.get(papel)
        if cor:
            linhas.append(f"  style {_no(q)} fill:{cor},color:#1B3139")
    return "\n".join(linhas) if len(linhas) > 1 else None
