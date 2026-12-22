"""App do Acelerador de Migração Qlik para Databricks.

O app é a porta de entrada para quem está migrando: confere pré-requisitos, recebe os arquivos
exportados do Qlik, ajusta parâmetros, dispara o job do acelerador e mostra cada resultado
(triagem, linhagem, conversão, paridade, segurança) a partir das tabelas de controle.
Revisões humanas (aprovar ou rejeitar código gerado) são gravadas com o e-mail de quem decidiu.

O motor continua sendo o job de notebooks: o app só orquestra e lê. Sem o app, tudo roda pelo job.
"""
import asyncio
import hashlib
import io
import json
import os
import time
import zipfile
from pathlib import PurePosixPath
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from threading import RLock
import isolamento as iso
import ciclo_vida
import qlik_dashboard as qd
import qlik_entrada as qe
from databricks.sdk.service.sql import StatementParameterListItem, StatementState
from fastapi import FastAPI, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID")
JOB_ID = int(os.environ.get("JOB_ID", "0") or 0)
ENDPOINT = os.environ.get("SERVING_ENDPOINT", "")

PASTAS_PADRAO = {"inventario": "inventario", "scripts": "scripts", "apps": "apps", "qvd": "qvd"}
PASSOS = ["01_preparar_ambiente", "02_simular_ambiente_qlik", "03_inventario_triagem", "04_linhagem",
          "05_conversao_ia", "06_publicar", "07_semantica_seguranca", "08_paridade", "09_dashboards_aibi"]

w = WorkspaceClient()


def _parametros_do_job() -> dict:
    """Catálogo e prefixo vêm dos parâmetros do job do acelerador: uma única fonte de configuração da instalação."""
    try:
        return {p.name: p.default for p in (w.jobs.get(JOB_ID).settings.parameters or [])}
    except Exception:
        return {}


_PJ = _parametros_do_job()
CATALOGO = os.environ.get("CATALOGO") or _PJ.get("catalogo") or "main"
PREFIXO = os.environ.get("PREFIXO_SCHEMA") or _PJ.get("prefixo_schema") or "qlik_acel"
C = f"{CATALOGO}.{PREFIXO}_ctrl"
VOL = f"/Volumes/{CATALOGO}/{PREFIXO}_ctrl/arquivos"
CATALOGO_INSTALACAO, CONTROLE_CONFIG, VOL_CONFIG = CATALOGO, C, VOL
TRAVA = RLock()
app = FastAPI(title="Acelerador Qlik para Databricks")


@app.middleware("http")
async def sem_cache_na_interface(request: Request, call_next):
    """index.html, app.js e style.css são revalidados a cada carga: depois de um deploy, a versão nova aparece sem Cmd+Shift+R."""
    resposta = await call_next(request)
    if not request.url.path.startswith("/api/"):
        resposta.headers["Cache-Control"] = "no-cache"
    return resposta


# --------------------------------------------------------------------------- utilitários
def com_trava(funcao, *args):
    with TRAVA:
        return funcao(*args)


def usuario(request: Request) -> str:
    return request.headers.get("X-Forwarded-Email") or request.headers.get("X-Forwarded-Preferred-Username") or "desconhecido"


def sql(q: str, params: dict | None = None) -> list[dict]:
    """Executa SQL no warehouse e devolve lista de dicts."""
    p = [StatementParameterListItem(name=k, value=None if v is None else str(v)) for k, v in (params or {}).items()]
    r = w.statement_execution.execute_statement(warehouse_id=WAREHOUSE_ID, statement=q, parameters=p or None,
                                                wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise HTTPException(500, f"SQL falhou: {r.status.error.message if r.status.error else r.status.state}")
    if not r.manifest or not r.manifest.schema or not r.manifest.schema.columns:
        return []
    cols = [(c.name, c.type_name.value if c.type_name else "STRING") for c in r.manifest.schema.columns]
    linhas = list(r.result.data_array or []) if r.result else []
    chunk = r.result.next_chunk_index if r.result else None
    while chunk:
        parte = w.statement_execution.get_statement_result_chunk_n(r.statement_id, chunk)
        linhas += parte.data_array or []
        chunk = parte.next_chunk_index
    out = []
    for row in linhas:
        d = {}
        for (nome, tipo), v in zip(cols, row):
            if v is not None and tipo in ("INT", "LONG", "SHORT", "BYTE"):
                v = int(v)
            elif v is not None and tipo in ("DOUBLE", "FLOAT", "DECIMAL"):
                v = float(v)
            elif v is not None and tipo == "BOOLEAN":
                v = v == "true"
            elif v is not None and tipo in ("ARRAY", "MAP", "STRUCT"):
                try:
                    v = json.loads(v)
                except Exception:
                    pass
            d[nome] = v
        out.append(d)
    return out


def sql_seguro(q: str, params: dict | None = None) -> list[dict]:
    """Igual a sql(), mas devolve [] quando a tabela ainda não existe (passo não executado)."""
    try:
        return sql(q, params)
    except HTTPException as e:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e.detail) or "does not exist" in str(e.detail):
            return []
        raise


def paralelo(consultas: dict) -> dict:
    """Roda várias consultas ao mesmo tempo: as telas abrem em ~1 consulta de latência."""
    from concurrent.futures import ThreadPoolExecutor
    itens = {k: (v if isinstance(v, tuple) else (v, None)) for k, v in consultas.items()}
    with ThreadPoolExecutor(max_workers=max(1, len(itens))) as ex:
        futuros = {k: ex.submit(sql_seguro, q, p) for k, (q, p) in itens.items()}
        return {k: f.result() for k, f in futuros.items()}


def ler_arquivo(caminho: str) -> bytes | None:
    try:
        return w.files.download(caminho).contents.read()
    except NotFound:
        return None
    except Exception as erro:
        raise HTTPException(503, f"Não foi possível ler {caminho}: acesso negado ou serviço indisponível. Confira USE CATALOG, USE SCHEMA e READ VOLUME do app.") from erro


def gravar_arquivo(caminho: str, dados: bytes):
    w.files.upload(caminho, io.BytesIO(dados), overwrite=True)


def config_efetiva() -> dict:
    bruto = ler_arquivo(f"{VOL_CONFIG}/config/efetiva.json")
    return json.loads(bruto) if bruto else {"ambiente": {"modo": "cliente", "onda": "onda_1"}, "entrada": {}}


def ambiente_ativo(cfg=None):
    cfg = cfg if cfg is not None else config_efetiva()
    try:
        estrategia = cfg.get("ambiente", {}).get("estrategia_ingestao")
        escopo = qe.escopo_de(cfg)
        if estrategia is not None and estrategia not in qe.ESTRATEGIAS[escopo]:
            raise ValueError(f"No escopo {qe.ESCOPOS[escopo]}, escolha de onde vêm os dados: "
                             + ", ".join({"planejar": "planejar a ingestão", "existente": "tabelas já no Databricks", "qvd": "carregar os QVDs como tabelas"}[x] for x in qe.ESTRATEGIAS[escopo]) + ".")
        return iso.resolver_ambiente(cfg, CATALOGO_INSTALACAO, PREFIXO)
    except ValueError as erro:
        raise HTTPException(409, str(erro)) from erro


def contexto_dados():
    a = ambiente_ativo()
    bruto = ler_arquivo(f"{a['volume']}/{iso.MARCADOR}")
    marcador = json.loads(bruto) if bruto is not None else None
    if not marcador or marcador.get("modo") != a["modo"] or marcador.get("catalogo") != a["catalogo"]:
        raise HTTPException(409, "Destino sem vínculo de origem confirmado. Resultados legados foram preservados e não serão exibidos como dados deste modo. Configure e confira uma entrada isolada em Entrada de dados.")
    return a["controle"], a["catalogo"], a["volume"]


def dirs() -> dict:
    return ambiente_ativo()["pastas"]


def conferir_entrada(cfg=None, incluir_analise=False):
    a = ambiente_ativo(cfg)
    # Falha de autenticação/permissão NÃO significa catálogo ou pasta vazia.
    try:
        w.catalogs.get(a["catalogo"])
    except Exception as erro:
        raise HTTPException(409, f"Catálogo {a['catalogo']} não acessível. Continue na Entrada para criar/conferir a área gerenciada sem gerar dados; se necessário, peça ao administrador USE CATALOG para o service principal do app.") from erro
    try:
        arquivos = iso.listar_sdk(w.files, a["entrada"])
    except Exception as erro:
        raise HTTPException(503, f"Não foi possível conferir {a['entrada']}: acesso negado ou serviço indisponível. Confira USE CATALOG, USE SCHEMA e READ VOLUME do app. Nenhuma pasta será tratada como vazia sem acesso.") from erro
    def marcador(caminho):
        bruto = ler_arquivo(caminho)
        try:
            return json.loads(bruto) if bruto is not None else None
        except (ValueError, TypeError) as erro:
            raise HTTPException(409, f"Vínculo de ambiente inválido em {caminho}; não será sobrescrito.") from erro
    rel = iso.conferir(a, sorted(arquivos, key=lambda x: x["caminho"]),
                       marcador(f"{a['entrada']}/{iso.MARCADOR}"), marcador(f"{a['volume']}/{iso.MARCADOR}"))
    schemas = sql(f"SELECT table_schema, count(*) AS objetos FROM {a['catalogo']}.information_schema.tables "
                  "WHERE table_schema IN (:b, :s, :g, :t) GROUP BY table_schema",
                  {"b": f"{a['prefixo']}_bronze", "s": f"{a['prefixo']}_silver", "g": f"{a['prefixo']}_gold", "t": f"{a['prefixo']}_sandbox"})
    rel["schemas_existentes"] = schemas
    if schemas and not marcador(f"{a['volume']}/{iso.MARCADOR}"):
        rel["bloqueios"].append("Os schemas de destino já têm objetos sem vínculo de origem. Preserve o legado e escolha um catálogo exclusivo limpo; não vamos reutilizar tabelas possivelmente misturadas.")
        rel["ok"] = False
    # Configuração e objetos visíveis também fazem parte da conferência.
    import hashlib
    if incluir_analise:
        rel["analise"] = analisar_entrada(cfg, arquivos)
        rel["bloqueios"] = list(rel["bloqueios"]) + [f"Entrada incompleta: {b}" for b in rel["analise"]["bloqueios"]]
        rel["ok"] = rel["ok"] and rel["analise"]["ok"]
    rel["manifesto_id"] = rel["conferencia_id"]
    rel["conferencia_id"] = hashlib.sha256(json.dumps({"arquivos": rel["conferencia_id"], "config": cfg if cfg is not None else config_efetiva(),
                                                     "schemas": sorted(schemas, key=lambda x: x["table_schema"])}, sort_keys=True).encode()).hexdigest()
    return rel


def ler_inicio(caminho: str, n: int = 262144) -> bytes:
    """Primeiros bytes de um arquivo do volume (Range na Files API): o cabeçalho do QVD sem baixar as linhas."""
    import requests
    from urllib.parse import quote
    h = w.config.authenticate()
    h = h() if callable(h) else h
    r = requests.get(f"{w.config.host.rstrip('/')}/api/2.0/fs/files{quote(caminho)}",
                     headers={**h, "Range": f"bytes=0-{n - 1}"}, timeout=60)
    r.raise_for_status()
    return r.content[:n]


def estrategia_de(cfg):
    amb = (cfg or {}).get("ambiente", {}) or {}
    if amb.get("modo") == "demo":
        return "qvd" if qe.escopo_de(cfg) == "dashboards" else "existente"
    return amb.get("estrategia_ingestao") or ("existente" if amb.get("schema_bronze") else "planejar")


def analisar_entrada(cfg=None, arquivos=None):
    """Lê scripts, JSONs e o início dos QVDs e valida, para o escopo escolhido, se dá para executar."""
    cfg = cfg if cfg is not None else config_efetiva()
    a = ambiente_ativo(cfg)
    escopo, estrategia = qe.escopo_de(cfg), estrategia_de(cfg)
    amb = cfg.get("ambiente", {}) or {}
    if arquivos is None:
        arquivos = iso.listar_sdk(w.files, a["entrada"])
    scripts, jsons, qvds, csvs = {}, {}, {}, []

    def ler(f):
        nome = f["caminho"].rsplit("/", 1)[-1]
        caminho = f"{a['entrada']}/{f['caminho']}"
        n = nome.lower()
        try:
            if n.endswith(".qvs"):
                return "qvs", nome[:-4], (ler_arquivo(caminho) or b"").decode("utf-8", errors="replace")
            if n.endswith("_medidas.json") or n.endswith("_pastas.json"):
                return "json", nome, (ler_arquivo(caminho) or b"").decode("utf-8", errors="replace")
            if n.endswith(".qvd"):
                inicio = ler_inicio(caminho)
                if b"</QvdTableHeader>" not in inicio and f["bytes"] > len(inicio):
                    inicio = ler_inicio(caminho, 4 * 1048576)
                return "qvd", nome, {"bytes": f["bytes"], "inicio": inicio}
            if n.endswith(".csv"):
                return "csv", nome, None
            return None
        except Exception as erro:
            raise HTTPException(503, f"Não foi possível ler {caminho} para a validação: {erro}") from erro

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as ex:
        for item in ex.map(ler, arquivos):
            if not item:
                continue
            tipo, nome, valor = item
            {"qvs": scripts, "json": jsons, "qvd": qvds}.get(tipo, {}).__setitem__(nome, valor) if tipo != "csv" else csvs.append(nome)
    nomes = {"bronze": a["bronze"], "catalogo": a["catalogo"], "gold": f"{a['prefixo']}_gold", "silver": f"{a['prefixo']}_silver",
             "modelo": amb.get("schema_modelo") if escopo == "dashboards" and estrategia == "existente" else None}
    try:
        r = qe.analisar(scripts, jsons, qvds, csvs, escopo, estrategia, a["modo"], cfg.get("conversao"), nomes)
    except ValueError as erro:
        raise HTTPException(409, str(erro)) from erro
    if escopo == "dashboards" and estrategia == "existente" and a["modo"] != "demo":
        modelo = amb.get("schema_modelo")
        if not modelo or modelo.count(".") != 1:
            r["requisitos"].append({"grupo": "Modelo no Databricks", "item": "Schema do modelo", "ok": False, "nivel": "bloqueio",
                                    "mensagem": "Informe o catálogo e o schema onde as tabelas do modelo (fatos e dimensões) já estão."})
        else:
            cat, sch = modelo.split(".")
            try:
                linhas = sql(f"SELECT table_name, column_name FROM {iso.identificador(cat, 'Catálogo')}.information_schema.columns WHERE table_schema = :s", {"s": sch})
            except HTTPException as erro:
                linhas = None
                r["requisitos"].append({"grupo": "Modelo no Databricks", "item": modelo, "ok": False, "nivel": "bloqueio",
                                        "mensagem": f"Não foi possível ler {modelo}. O app precisa de USE CATALOG, USE SCHEMA e SELECT nesse schema ({erro.detail})."[:400]})
            if linhas is not None:
                tabelas = {}
                for l in linhas:
                    tabelas.setdefault(l["table_name"], []).append(l["column_name"])
                qvds_app = [q for ap in r["apps"] for q in ap["qvds_lidos"]]
                campos = [c for arq, txt in jsons.items() if arq.endswith("_medidas.json") for c in qe.campos_das_medidas(json.loads(txt))]
                r["requisitos"] += qe.validar_modelo_existente(qvds_app, tabelas, campos)
        r["bloqueios"] = [x["mensagem"] for x in r["requisitos"] if x["nivel"] == "bloqueio"]
        r["ok"] = not r["bloqueios"]
    return r


class ConferenciaEntrada(BaseModel):
    configuracao: dict | None = None


@app.post("/api/entrada/analise")
def analise_entrada(d: ConferenciaEntrada):
    return analisar_entrada(d.configuracao)


@app.post("/api/entrada/conferir")
def conferir_destino(d: ConferenciaEntrada):
    return conferir_entrada(d.configuracao, incluir_analise=True)


def exigir_ocioso():
    if _ativas():
        raise HTTPException(409, "Há uma execução ativa. Aguarde antes de alterar configuração ou arquivos.")


@app.get("/api/catalogos")
def catalogos_disponiveis():
    import re
    nomes = sorted(c.name for c in w.catalogs.list() if c.name not in ("system", "hive_metastore")
                   and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", c.name))
    return {"catalogos": nomes, "sugerido": CATALOGO_INSTALACAO}


@app.get("/api/catalogos/{catalogo}/schemas")
def schemas_disponiveis(catalogo: str):
    try:
        iso.identificador(catalogo, "Catálogo")
    except ValueError as erro:
        raise HTTPException(400, str(erro)) from erro
    try:
        return {"schemas": sorted(s.name for s in w.schemas.list(catalog_name=catalogo))}
    except NotFound as erro:
        raise HTTPException(404, "Catálogo não encontrado ou não visível para o app.") from erro
    except Exception as erro:
        raise HTTPException(403, "Não foi possível listar os schemas. Confira USE CATALOG e acesso de leitura do app; não significa que o catálogo esteja vazio.") from erro


@app.get("/api/catalogos/{catalogo}/schemas/{schema}/volumes")
def volumes_disponiveis(catalogo: str, schema: str):
    try:
        iso.identificador(catalogo, "Catálogo"); iso.identificador(schema, "Schema")
    except ValueError as erro:
        raise HTTPException(400, str(erro)) from erro
    try:
        return {"volumes": sorted(f"/Volumes/{catalogo}/{schema}/{v.name}" for v in w.volumes.list(catalog_name=catalogo, schema_name=schema))}
    except NotFound as erro:
        raise HTTPException(404, "Schema não encontrado ou não visível para o app.") from erro
    except Exception as erro:
        raise HTTPException(403, "Não foi possível listar volumes. Confira USE CATALOG, USE SCHEMA e acesso de leitura do app; não significa que o schema esteja vazio.") from erro


def inspecionar_destino(a):
    """Somente leitura: distingue ausência, acesso desconhecido e procedência comprovada."""
    partes = a["entrada"].split("/")
    volume_nome = ".".join(partes[2:5])
    destino = {"catalogo": partes[2], "schema": partes[3], "volume": partes[4],
               "caminho": a["entrada"], "existe": None, "preparado": False,
               "total_arquivos": None, "total_bytes": None, "arquivos": [], "bloqueios": [], "avisos": []}
    recursos, observados, ausentes = [], {}, []
    for r in a["recursos"]:
        try:
            obj = w.schemas.get(full_name=r["nome"]) if r["tipo"] == "schema" else w.volumes.read(name=r["nome"])
            info = ciclo_vida.dados(obj)
            observados[r["nome"]] = info
            estado = "Já existe — identidade será conferida"
            existe = True
        except NotFound:
            estado, existe = "Será criado ao continuar", False
            ausentes.append(r["nome"])
        except Exception:
            estado, existe = "Sem acesso para conferir — não é uma pasta vazia", None
            destino["avisos"].append(f"Não foi possível consultar {r['nome']}. A preparação usa a identidade do job; se necessário, solicite os acessos mínimos ao administrador.")
        if r["nome"] == volume_nome:
            destino["existe"] = existe
        recursos.append({**r, "estado": estado})
    registro, consultou_registro = None, True
    try:
        registro = iso.ler_json_sdk(w.files, f"{a['volume']}/{ciclo_vida.REGISTRO}")
    except Exception:
        consultou_registro = False
        destino["avisos"].append("Não foi possível conferir o registro da área gerenciada. Nenhum recurso será adotado silenciosamente.")
    if registro:
        if (registro.get("instalacao") != ciclo_vida.identidade(CATALOGO_INSTALACAO, PREFIXO)
            or registro.get("modo") != a["modo"] or registro.get("catalogo") != a["catalogo"]
            or registro.get("prefixo") != a["prefixo"] or registro.get("entrada") != a["entrada"]
            or registro.get("volume") != a["volume"]):
            destino["bloqueios"].append("O destino está vinculado a outra instalação, seleção ou modo. Os recursos existentes serão preservados.")
        for r in a["recursos"]:
            info = observados.get(r["nome"])
            if info is None:
                continue
            if r["tipo"] == "schema":
                real = {k: info.get(k) for k in ("schema_id", "owner")}
                esperado = registro.get("schemas", {}).get(r["nome"])
            else:
                real = {"id": str(info.get("volume_id")), "owner": info.get("owner")}
                esperado = registro.get("volumes", {}).get(r["nome"])
            if not esperado or esperado != real:
                destino["bloqueios"].append(f"Identidade/proprietário diferente do registro em {r['nome']}. Nenhum recurso preexistente será adotado.")
    elif a.get("interface_v2") and consultou_registro and observados:
        destino["bloqueios"].append("Há schema ou volume preexistente sem registro de criação pelo acelerador. Preserve essa área e escolha outro destino; não adotaremos dados do cliente.")
    if destino["existe"]:
        try:
            arquivos = iso.listar_sdk(w.files, a["entrada"])
            destino.update(arquivos=arquivos, total_arquivos=len(arquivos), total_bytes=sum(f["bytes"] for f in arquivos))
            if arquivos:
                destino["avisos"].append("O volume já contém arquivos. Revise a lista; upload e cópia nunca sobrescrevem nomes existentes.")
        except Exception:
            destino["avisos"].append("Volume existente, mas não foi possível listar os arquivos. Confira USE SCHEMA e READ VOLUME do app; conteúdo desconhecido, não vazio.")
    elif destino["existe"] is False:
        destino.update(total_arquivos=0, total_bytes=0)
    destino["preparado"] = bool(registro and not destino["bloqueios"] and not ausentes
                                and len(observados) == len(a["recursos"])
                                and destino["existe"] and destino["total_arquivos"] is not None)
    return recursos, destino


@app.post("/api/entrada/previa")
def previa_entrada(d: ConferenciaEntrada):
    a = ambiente_ativo(d.configuracao)
    recursos, destino = inspecionar_destino(a)
    return {"ambiente": a, "recursos": recursos, "destino": destino}


class ConfirmacaoLimpeza(BaseModel):
    plano_run_id: int | None = None
    plano_id: str
    confirmacao: str
    confirmado: bool = False


@app.post("/api/demo/limpeza/planejar")
def planejar_limpeza():
    exigir_ocioso()
    try:
        plano = ciclo_vida.planejar(w, ambiente_ativo(), CATALOGO_INSTALACAO, PREFIXO)
    except ValueError as erro:
        raise HTTPException(409, str(erro)) from erro
    return {**{k: v for k, v in plano.items() if k != "registro"}, "execucao_habilitada": False}


@app.post("/api/demo/limpeza/executar")
def executar_limpeza(request: Request, d: ConfirmacaoLimpeza):
    # Bloqueio explícito: a migração nunca pode ser usada para disparar exclusões.
    # A ativação da operação manual separada depende de autorização de publicação.
    raise HTTPException(409, "A exclusão manual da demonstração ainda não foi habilitada nesta instalação. O job de migração não executará limpeza; nenhum asset foi excluído.")


def registrar_evento(request: Request, passo: str, mensagem: str, objeto=None, tipo_objeto=None, detalhe=None, nivel="info"):
    C = CONTROLE_CONFIG  # diário administrativo permanece na âncora da instalação
    sql(f"""INSERT INTO {C}.evento VALUES (current_timestamp(), :exec, :onda, :passo, :nivel, :tipo, :obj, :msg, :det, :usr)""",
        {"exec": "app", "onda": None, "passo": passo, "nivel": nivel, "tipo": tipo_objeto, "obj": objeto, "msg": mensagem,
         "det": json.dumps(detalhe, ensure_ascii=False, default=str) if detalhe is not None else None, "usr": usuario(request)})


# --------------------------------------------------------------------------- contexto e visão geral
@app.get("/api/contexto")
def contexto(request: Request):
    host = w.config.host.rstrip("/")
    cfg = config_efetiva()
    try:
        a, erro = ambiente_ativo(cfg), None
    except HTTPException as exc:
        a, erro = {"catalogo": CATALOGO_INSTALACAO, "prefixo": PREFIXO, "controle": CONTROLE_CONFIG, "volume": VOL_CONFIG, "pastas": {}}, exc.detail
    return {"catalogo": a["catalogo"], "catalogo_instalacao": CATALOGO_INSTALACAO, "prefixo": a["prefixo"], "prefixo_instalacao": PREFIXO,
            "schema_ctrl": a["controle"], "volume": a["volume"], "job_id": JOB_ID,
            "job_url": f"{host}/jobs/{JOB_ID}", "host": host, "usuario": usuario(request), "endpoint": ENDPOINT,
            "passos": PASSOS, "entrada": a["pastas"], "modo": cfg.get("ambiente", {}).get("modo", "cliente"),
            "estrategia_ingestao": cfg.get("ambiente", {}).get("estrategia_ingestao"),
            "schema_bronze": cfg.get("ambiente", {}).get("schema_bronze"), "erro_isolamento": erro,
            **_escopo_contexto(cfg)}


def _escopo_contexto(cfg):
    try:
        escopo = qe.escopo_de(cfg)
    except ValueError:
        escopo = "completo"
    modo, estrategia = cfg.get("ambiente", {}).get("modo", "cliente"), estrategia_de(cfg)
    return {"escopo": escopo, "escopo_rotulo": qe.ESCOPOS[escopo], "estrategia": estrategia,
            "schema_modelo": cfg.get("ambiente", {}).get("schema_modelo"),
            "passos_permitidos": qe.passos_permitidos(escopo, modo, estrategia)}


@app.get("/api/visao")
def visao():
    C, CATALOGO, VOL = contexto_dados()
    consultas = {
        "estados": f"SELECT tipo, estado, count(*) AS n FROM {C}.unidade_status GROUP BY ALL ORDER BY tipo, n DESC",
        "revisao": f"SELECT status_revisao, count(*) AS n, round(avg(nota), 0) AS nota_media FROM {C}.conv_objeto GROUP BY ALL",
        "paridade": f"SELECT nivel, sum(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS ok, count(*) AS total FROM {C}.par_resultado WHERE status <> 'aguardando_publicacao' GROUP BY ALL ORDER BY nivel",
        "ultima_execucao": f"""SELECT passo, status, round(segundos) AS segundos, fim, usuario FROM {C}.execucao_passo
                               WHERE execucao_id = (SELECT execucao_id FROM {C}.execucao_passo ORDER BY fim DESC LIMIT 1) ORDER BY inicio""",
        "tokens": f"""SELECT coalesce(sum(tokens_entrada), 0) AS entrada, coalesce(sum(tokens_saida), 0) AS saida,
                             count(*) AS chamadas, coalesce(sum(CAST(do_cache AS INT)), 0) AS do_cache FROM {C}.conv_auditoria_llm""",
        "triagem": f"SELECT decisao, count(*) AS unidades, round(sum(gb), 2) AS gb FROM {C}.inv_unidade_migracao GROUP BY ALL ORDER BY unidades DESC",
        "pendentes": f"""SELECT count(*) AS n FROM {C}.conv_objeto c LEFT JOIN {C}.unidade_status u ON u.tipo = 'objeto' AND u.unidade = c.nome
                         WHERE c.status_revisao IN ('revisao_humana', 'bloqueado') AND coalesce(u.estado, '') NOT IN ('aprovado', 'publicado', 'paridade_ok', 'paridade_divergente')""",
    }
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=len(consultas)) as ex:
        r = dict(zip(consultas, ex.map(sql_seguro, consultas.values())))
    r["tokens"] = r["tokens"][0] if r["tokens"] else None
    r["pendentes"] = r["pendentes"][0]["n"] if r["pendentes"] else 0
    return r


# --------------------------------------------------------------------------- pré-requisitos
@app.get("/api/prereqs")
def prereqs():
    a = ambiente_ativo()
    C, CATALOGO, VOL = a["controle"], a["catalogo"], a["volume"]
    checks = []

    def check(nome, func, como):
        try:
            detalhe = func()
            checks.append({"nome": nome, "ok": True, "detalhe": detalhe, "como_resolver": None})
        except Exception as e:
            checks.append({"nome": nome, "ok": False, "detalhe": str(e)[:300], "como_resolver": como})

    check("SQL warehouse acessível", lambda: (sql("SELECT 1 AS ok"), f"warehouse {WAREHOUSE_ID}")[1],
          "Adicionar um SQL warehouse como recurso do app (permissão Can use).")
    check("Catálogo acessível", lambda: f"{len(sql(f'SHOW SCHEMAS IN {CATALOGO}'))} schemas visíveis em {CATALOGO}",
          f"GRANT USE CATALOG ON CATALOG {CATALOGO} TO `<service principal do app>`")
    check("Schema de controle criado", lambda: (sql(f"DESCRIBE SCHEMA {C}"), C)[1],
          "Executar o passo 01 (tela Executar) ou criar o schema e dar USE SCHEMA, SELECT e MODIFY ao app.")
    check("Volume de arquivos", lambda: f"{sum(1 for _ in w.files.list_directory_contents(VOL))} pastas em {VOL}",
          f"Executar o passo 01 e dar READ VOLUME e WRITE VOLUME em {C}.arquivos ao app.")
    ent_vol = (config_efetiva().get("entrada", {}) or {}).get("volume")
    if ent_vol:
        check("Volume de entrada do cliente", lambda: f"{sum(1 for _ in w.files.list_directory_contents(ent_vol))} itens em {ent_vol}",
              f"Dar READ VOLUME (e WRITE VOLUME, se for enviar pelo app) em {ent_vol} ao service principal do app, e USE CATALOG / USE SCHEMA nos pais.")
    check("Modelo de IA disponível", testar_modelo,
          "Adicionar o endpoint de foundation model como recurso do app (Can query). Se o workspace exigir o Unity Gateway, "
          "dar EXECUTE no serviço system.ai correspondente a quem executa o job.")
    check("Job do acelerador", lambda: f"{w.jobs.get(JOB_ID).settings.name} ({JOB_ID})",
          "Adicionar o job como recurso do app com permissão Can manage run.")
    check("Configuração efetiva", lambda: "lida de config/efetiva.json" if ler_arquivo(f"{VOL_CONFIG}/config/efetiva.json") else (_ for _ in ()).throw(Exception("arquivo ainda não gerado")),
          "Executar o passo 01: ele grava a configuração efetiva no volume.")
    return checks


def nome_gateway(endpoint: str) -> str:
    """Mesma regra do passo 05 (qlik_conversor.nome_gateway)."""
    if endpoint.count(".") == 2:
        return endpoint
    return "system.ai." + (endpoint[len("databricks-"):] if endpoint.startswith("databricks-") else endpoint)


def testar_modelo() -> str:
    """Chamada real de 1 token: 'READY' não basta quando o workspace bloqueia o pay-per-token direto."""
    corpo = {"messages": [{"role": "user", "content": "ok"}], "max_tokens": 1}
    if ENDPOINT.count(".") != 2:
        try:
            w.api_client.do("POST", f"/serving-endpoints/{ENDPOINT}/invocations", body=corpo)
            return f"{ENDPOINT}: respondeu"
        except Exception as e:
            if "unity gateway" not in str(e).lower():
                raise
    servico = nome_gateway(ENDPOINT)
    try:
        w.api_client.do("POST", "/ai-gateway/mlflow/v1/chat/completions", body={**corpo, "model": servico})
        acesso = "o app também tem acesso"
    except Exception:
        acesso = "o service principal do app não tem EXECUTE, o que não impede o job"
    return (f"pay-per-token desligado neste workspace: o passo 05 usa o Unity Gateway ({servico}). "
            f"Quem executa o job precisa de EXECUTE nesse serviço; {acesso}.")


# --------------------------------------------------------------------------- configuração
@app.get("/api/config")
def get_config():
    efetiva = ler_arquivo(f"{VOL_CONFIG}/config/efetiva.json")
    sobrescrita = ler_arquivo(f"{VOL_CONFIG}/config/acelerador.json")
    return {"efetiva": json.loads(efetiva) if efetiva else config_efetiva(), "sobrescrita": json.loads(sobrescrita) if sobrescrita else None}


@app.put("/api/config")
async def put_config(request: Request):
    """Grava só o que mudou em relação à configuração efetiva (o resto continua no padrão do pacote)."""
    nova = await request.json()
    return await asyncio.to_thread(com_trava, salvar_config, request, nova)


def salvar_config(request, nova):
    exigir_ocioso()
    ambiente_ativo(nova)  # falha antes de salvar catálogos/pastas incompatíveis
    efetiva = config_efetiva()
    bruto = ler_arquivo(f"{VOL_CONFIG}/config/acelerador.json")
    sobrescrita = json.loads(bruto) if bruto else {}
    mudancas = {}
    for grupo, valores in nova.items():
        if not isinstance(valores, dict):
            continue
        for chave, valor in valores.items():
            if efetiva.get(grupo, {}).get(chave) != valor:
                mudancas.setdefault(grupo, {})[chave] = valor
                sobrescrita.setdefault(grupo, {})[chave] = valor
                efetiva.setdefault(grupo, {})[chave] = valor
    if not mudancas:
        return {"ok": True, "mudancas": {}}
    gravar_arquivo(f"{VOL_CONFIG}/config/acelerador.json", json.dumps(sobrescrita, ensure_ascii=False, indent=2).encode("utf-8"))
    # efetiva passa a refletir a mudança até a próxima execução do passo 01
    gravar_arquivo(f"{VOL_CONFIG}/config/efetiva.json", json.dumps(efetiva, ensure_ascii=False, indent=2).encode("utf-8"))
    registrar_evento(request, "app_configuracao", f"configuração alterada: {', '.join(f'{g}.{k}' for g, v in mudancas.items() for k in v)}",
                     detalhe={"mudancas": mudancas})
    return {"ok": True, "mudancas": mudancas}


# --------------------------------------------------------------------------- coleta de arquivos
def _listar(d):
    try:
        return [{"nome": f.name, "bytes": f.file_size, "modificado": f.last_modified}
                for f in w.files.list_directory_contents(d) if not f.is_directory]
    except NotFound:
        return []
    except Exception as erro:
        raise HTTPException(503, f"Não foi possível listar {d}: acesso negado ou serviço indisponível. Confira USE CATALOG, USE SCHEMA e READ VOLUME do app; não é uma pasta vazia.") from erro


@app.get("/api/coleta")
def coleta():
    DIRS = dirs()
    arquivos = {k: _listar(v) for k, v in DIRS.items()}
    scripts = {a["nome"][:-4] for a in arquivos["scripts"] if a["nome"].lower().endswith(".qvs")}
    qvds = [a for a in arquivos["qvd"] if a["nome"].lower().endswith(".qvd")]
    medidas = [a for a in arquivos["apps"] if a["nome"].endswith("_medidas.json")]
    validacoes = [
        {"item": "Inventário de QVDs (.csv)", "ok": any(a["nome"].lower().endswith(".csv") for a in arquivos["inventario"]),
         "dica": "Colunas: nome, espaco, linhas, tamanho_bytes, atualizado_em. Lista de arquivos de dados exportada do Qlik (Qlik Cloud ou QMC)."},
        {"item": "Load scripts (.qvs)", "ok": bool(scripts), "dica": f"{len(scripts)} script(s). Inclua o app e os scripts que gravam os QVDs usados pelo painel; só consumo permite no máximo linhagem parcial."},
        {"item": "Cabeçalhos ou QVDs (.qvd)", "ok": bool(qvds), "dica": f"{len(qvds)} arquivo(s). Só o cabeçalho XML já basta para linhagem e contagem; o QVD completo é usado como baseline da paridade."},
        {"item": "Medidas mestras dos apps (_medidas.json)", "ok": bool(medidas), "dica": f"{len(medidas)} app(s). Necessário para metric views e paridade N4."},
    ]
    pastas = [a for a in arquivos["apps"] if a["nome"].endswith("_pastas.json")]
    apps_medidas = {a["nome"][:-len("_medidas.json")] for a in medidas}
    for p in pastas:
        try:
            j = qd.carregar_pastas(ler_arquivo(f"{DIRS['apps']}/{p['nome']}"))
            n_obj = sum(len(x.get("objetos") or []) for x in j["pastas"])
            validacoes.append({"item": p["nome"], "ok": j["app"] in apps_medidas,
                               "dica": f"{len(j['pastas'])} pasta(s), {n_obj} objeto(s) para o dashboard AI/BI (passo 09)"
                                       + ("" if j["app"] in apps_medidas else f" · falta {j['app']}_medidas.json com as medidas mestras usadas")})
        except Exception as e:
            validacoes.append({"item": p["nome"], "ok": False, "dica": f"Export de pastas inválido: {e}"})
    for m in medidas:
        conteudo = ler_arquivo(f"{DIRS['apps']}/{m['nome']}")
        try:
            j = json.loads(conteudo)
            app_nome = j.get("app")
            hcs = [h["arquivo"] for h in j.get("hypercubes_exportados", [])]
            faltam = [h for h in hcs if h not in {a["nome"] for a in arquivos["apps"]}]
            validacoes.append({"item": f"{m['nome']}", "ok": app_nome in scripts and not faltam,
                               "dica": ("script do app encontrado" if app_nome in scripts else f"falta o script {app_nome}.qvs")
                                       + (f" · hypercubes ausentes: {', '.join(faltam)}" if faltam else f" · {len(hcs)} hypercube(s) para N4")})
        except Exception as e:
            validacoes.append({"item": m["nome"], "ok": False, "dica": f"JSON inválido: {e}"})
    return {"arquivos": arquivos, "validacoes": validacoes, "pastas": DIRS}


def _destino(nome: str) -> str | None:
    n = nome.lower()
    if n.endswith(".qvs"):
        return "scripts"
    if n.endswith(".qvd"):
        return "qvd"
    if n.endswith("_medidas.json") or n.endswith("_pastas.json") or n.startswith("hypercube"):
        return "apps"
    if n.endswith(".csv") and "invent" in n:
        return "inventario"
    if n.endswith(".csv"):
        return "apps"
    return None


@app.post("/api/coleta/upload")
async def upload(request: Request, arquivo: UploadFile):
    dados = await arquivo.read(LIMITE_COPIA_ENTRADA + 1)
    if len(dados) > LIMITE_COPIA_ENTRADA:
        raise HTTPException(413, "Upload acima de 512 MB. Para arquivos maiores, use envio direto às subpastas do volume gerenciado exibido na Entrada e revise depois.")
    return await asyncio.to_thread(com_trava, receber_upload, request, arquivo.filename, dados)


def receber_upload(request, nome_arquivo, dados):
    exigir_ocioso()
    rel = conferir_entrada()
    if rel["ambiente"]["modo"] != "cliente" or not rel["ok"]:
        raise HTTPException(409, "Upload só é permitido em entrada cliente isolada. " + " ".join(rel["bloqueios"]))
    a = rel["ambiente"]
    esperado = request.headers.get("X-Qlik-Entrada")
    if esperado and esperado.rstrip("/") != a["entrada"]:
        raise HTTPException(409, "A seleção da área de entrada mudou desde que o upload foi aberto. Confirme o destino novamente; nenhum arquivo foi gravado.")
    if a.get("interface_v2"):
        if not a.get("entrada_gerenciada"):
            raise HTTPException(409, "Upload somente na área criada pelo acelerador. Preserve o volume existente como origem e copie para a entrada gerenciada.")
        _, destino = inspecionar_destino(a)
        if not destino["preparado"]:
            raise HTTPException(409, "A área de entrada ainda não está pronta ou não tem procedência confirmada. Continue na Entrada para criá-la/conferi-la antes do upload.")
    DIRS = a["pastas"]
    gravados, ignorados, pendentes = [], [], []
    if nome_arquivo.lower().endswith(".zip"):
        try:
            with zipfile.ZipFile(io.BytesIO(dados)) as z:
                if sum(i.file_size for i in z.infolist()) > 512 * 1024 * 1024:
                    raise HTTPException(413, "ZIP expandido excede 512 MB. Envie QVDs grandes diretamente ao volume.")
                for info in z.infolist():
                    if info.is_dir():
                        continue
                    nome = os.path.basename(info.filename)
                    destino = _destino(nome)
                    if not destino or nome.startswith("."):
                        ignorados.append(info.filename)
                        continue
                    pendentes.append((destino, nome, z.read(info)))
        except zipfile.BadZipFile as erro:
            raise HTTPException(400, "Arquivo ZIP inválido.") from erro
    else:
        nome = nome_arquivo
        if nome != os.path.basename(nome) or "\\" in nome or nome.startswith("."):
            raise HTTPException(400, "Nome de arquivo inválido.")
        destino = _destino(nome)
        if not destino:
            raise HTTPException(400, f"Tipo de arquivo não reconhecido: {nome}")
        pendentes.append((destino, nome, dados))
    vistos = set()
    existentes = {f"{k}/{f['nome']}" for k, pasta in DIRS.items() for f in _listar(pasta)}
    for destino, nome, _ in pendentes:
        chave = f"{destino}/{nome}"
        if nome in iso.SINAIS_DEMO:
            raise HTTPException(409, f"{nome} coincide com a amostra da demo. Separe e confira os arquivos reais antes de enviar.")
        if chave in existentes or chave in vistos:
            raise HTTPException(409, f"{chave} já existe ou está duplicado no ZIP. Nada foi sobrescrito; use uma pasta nova para a onda.")
        vistos.add(chave)
    for destino, nome, conteudo in pendentes:
        w.files.create_directory(DIRS[destino])
        w.files.upload(f"{DIRS[destino]}/{nome}", io.BytesIO(conteudo), overwrite=False)
        gravados.append(f"{destino}/{nome}")
    registrar_evento(request, "app_coleta", f"{len(gravados)} arquivo(s) enviados", detalhe={"gravados": gravados, "ignorados": ignorados})
    return {"gravados": gravados, "ignorados": ignorados}


# Arquivos que já estão no Workspace são fontes somente leitura. A cópia tem plano
# assinado e confirmação própria; nunca usa seus schemas como destino descartável.
LIMITE_COPIA_ENTRADA = 512 * 1024 * 1024


class OrigemArquivos(BaseModel):
    origem: str


class CopiaArquivos(OrigemArquivos):
    plano_id: str
    confirmado: bool = False


def planejar_copia_entrada(origem):
    cfg = config_efetiva()
    a = ambiente_ativo(cfg)
    if a["modo"] != "cliente" or not a.get("entrada_gerenciada"):
        raise HTTPException(409, "Cópia disponível somente no desenvolvimento para a entrada gerenciada pelo acelerador.")
    try:
        origem = iso.caminho_volume(origem)
        partes = origem.split("/")
        for parte in partes[2:5]:
            iso.identificador(parte, "Origem dos arquivos")
    except ValueError as erro:
        raise HTTPException(400, str(erro)) from erro
    origem_cf = origem.casefold()
    if origem_cf == a["entrada"].casefold():
        _, destino = inspecionar_destino(a)
        if not destino["preparado"]:
            raise HTTPException(409, "A entrada existente não tem identidade/procedência confirmada. Não será adotada.")
        return {"origem": a["entrada"], "destino": a["entrada"], "ja_no_destino": True,
                "arquivos": [{**f, "destino": a["entrada"] + "/" + f["caminho"]} for f in destino["arquivos"]],
                "ignorados": [], "bloqueios": [], "avisos": ["Os arquivos já estão na área criada pelo acelerador. Não é necessário copiá-los; revise a entrada para continuar."],
                "total_bytes": destino["total_bytes"], "plano_id": "", "pode_importar": False}
    proibidos = [a["entrada"], a["volume"], VOL_CONFIG]
    if any(origem_cf == p.casefold() or origem_cf.startswith(p.casefold() + "/")
           or p.casefold().startswith(origem_cf + "/") for p in proibidos):
        raise HTTPException(409, "Origem e destino se sobrepõem ou incluem área de controle. Selecione somente o volume/pasta com as exportações Qlik.")
    if partes[3].casefold().startswith(f"{PREFIXO}_demo_".casefold()):
        raise HTTPException(409, "Arquivos da demonstração não podem ser copiados para desenvolvimento.")
    try:
        volume_origem = ciclo_vida.dados(w.volumes.read(name=".".join(partes[2:5])))
        if not volume_origem.get("volume_id"):
            raise HTTPException(409, "Não foi possível comprovar a identidade do volume de origem. Nenhum arquivo será copiado.")
        identidade_origem = {"id": str(volume_origem["volume_id"]), "owner": volume_origem.get("owner")}
        # listar_sdk trata diretórios inexistentes como vazios; aqui a pasta de origem
        # deve existir de fato, por isso consultamos a raiz escolhida explicitamente.
        list(w.files.list_directory_contents(origem))
        for raiz in {origem, "/".join(partes[:5])}:
            marcador = iso.ler_json_sdk(w.files, f"{raiz}/{iso.MARCADOR}")
            registro = iso.ler_json_sdk(w.files, f"{raiz}/{ciclo_vida.REGISTRO}")
            if (marcador or {}).get("modo") == "demo" or (registro or {}).get("modo") == "demo":
                raise HTTPException(409, "A origem possui vínculo de demonstração. Nenhum arquivo será copiado.")
        encontrados = iso.listar_sdk(w.files, origem)
    except HTTPException:
        raise
    except NotFound as erro:
        raise HTTPException(404, "Volume ou pasta de origem não encontrado. Confira catálogo, schema, volume e subpasta.") from erro
    except Exception as erro:
        raise HTTPException(403, "Não foi possível ler a origem. Solicite USE CATALOG, USE SCHEMA e READ VOLUME para o app. Nenhum acesso de escrita na origem é necessário.") from erro
    _, destino = inspecionar_destino(a)
    bloqueios, avisos = list(destino["bloqueios"]), []
    arquivos, ignorados, vistos = [], [], set()
    existentes = {f["caminho"] for f in destino["arquivos"]}
    for f in encontrados:
        try:
            completo = iso.caminho_volume(origem + "/" + f["caminho"])
        except ValueError as erro:
            raise HTTPException(409, "Nome/caminho inválido na origem; nenhuma cópia será feita.") from erro
        nome = PurePosixPath(f["caminho"]).name
        pasta = _destino(nome)
        if not pasta or nome.startswith("."):
            ignorados.append(f["caminho"])
            continue
        if nome.casefold() in {n.casefold() for n in iso.SINAIS_DEMO}:
            bloqueios.append("Nome reservado à demonstração encontrado: " + nome)
        relativo = a["pastas"][pasta][len(a["entrada"]) + 1:] + "/" + nome
        if relativo in existentes or relativo in vistos:
            bloqueios.append("Nome já existente no destino ou duplicado na origem: " + relativo)
        vistos.add(relativo)
        arquivos.append({**f, "origem": completo, "destino": a["entrada"] + "/" + relativo})
    total = sum(f["bytes"] for f in arquivos)
    if total > LIMITE_COPIA_ENTRADA:
        bloqueios.append("Cópia acima de 512 MB. Separe uma pasta menor; para QVDs maiores, use envio direto ao volume gerenciado exibido na Entrada.")
    if not arquivos:
        bloqueios.append("Nenhum arquivo reconhecido na origem. Use .qvs, .qvd, _medidas.json, _pastas.json ou .csv; scripts .txt devem ser preparados como .qvs.")
    if ignorados:
        avisos.append("Há arquivos não suportados que não serão copiados. TXT, XLSX e ZIP na origem não são convertidos nem descompactados automaticamente.")
    if not destino["preparado"]:
        avisos.append("Crie/confira a área gerenciada antes de copiar; os arquivos da origem permanecem intactos.")
    assinatura = hashlib.sha256(json.dumps({"origem": origem, "identidade_origem": identidade_origem, "config": cfg, "arquivos": encontrados,
        "destino": destino, "plano": arquivos}, sort_keys=True).encode()).hexdigest()
    return {"origem": origem, "destino": a["entrada"], "arquivos": arquivos, "ignorados": ignorados,
            "bloqueios": bloqueios, "avisos": avisos, "total_bytes": total, "plano_id": assinatura,
            "pode_importar": destino["preparado"] and not bloqueios}


@app.post("/api/entrada/origem/previa")
def previa_origem(d: OrigemArquivos):
    return planejar_copia_entrada(d.origem)


@app.post("/api/entrada/origem/importar")
def copiar_entrada(request: Request, d: CopiaArquivos):
    with TRAVA:
        exigir_ocioso()
        plano = planejar_copia_entrada(d.origem)
        if not d.confirmado or d.plano_id != plano["plano_id"]:
            raise HTTPException(409, "Confirme o inventário atual de origem/destino antes de copiar. Mudanças nos arquivos ou configuração exigem nova revisão.")
        if not plano["pode_importar"]:
            raise HTTPException(409, "Cópia bloqueada. " + " ".join(plano["bloqueios"] + plano["avisos"]))
        pendentes, tamanho = [], 0
        for f in plano["arquivos"]:
            try:
                resposta = w.files.download(f["origem"])
                stream = resposta.contents
                try:
                    conteudo = stream.read(LIMITE_COPIA_ENTRADA - tamanho + 1)
                finally:
                    stream.close()
            except Exception as erro:
                raise HTTPException(503, "Falha ao ler a origem. Nenhum arquivo foi gravado; confira os acessos e refaça a revisão.") from erro
            tamanho += len(conteudo)
            if tamanho > LIMITE_COPIA_ENTRADA or len(conteudo) != f["bytes"]:
                raise HTTPException(409, "O tamanho da origem mudou durante a leitura ou excedeu o limite. Nenhum arquivo foi gravado; refaça a revisão.")
            pendentes.append((f["destino"], conteudo))
        # Revalidar antes de qualquer escrita, inclusive colisões no destino.
        if planejar_copia_entrada(d.origem)["plano_id"] != d.plano_id:
            raise HTTPException(409, "Origem ou destino mudou durante a leitura. Nenhum arquivo foi gravado; refaça a revisão.")
        gravados = []
        try:
            for caminho, conteudo in pendentes:
                w.files.create_directory(caminho.rsplit("/", 1)[0])
                w.files.upload(caminho, io.BytesIO(conteudo), overwrite=False)
                gravados.append(caminho)
        except Exception as erro:
            raise HTTPException(503, {"mensagem": "Cópia interrompida. A origem foi preservada e nada foi sobrescrito. Confira o destino antes de tentar novamente; não há exclusão/rollback automático.",
                                      "gravados": gravados}) from erro
        registrar_evento(request, "app_entrada_copia", "Arquivos copiados da origem somente leitura para entrada gerenciada",
                         detalhe={"origem": plano["origem"], "destino": plano["destino"], "gravados": gravados})
        return {"gravados": gravados, "ignorados": plano["ignorados"],
                "mensagem": "Arquivos copiados; a origem foi preservada. Revise e confirme a entrada antes de executar. Nenhuma tabela Bronze foi carregada."}


# --------------------------------------------------------------------------- execução
class Execucao(BaseModel):
    passos: list[str] | None = None
    onda: str | None = None
    modo: str | None = None
    conferencia_id: str | None = None
    confirmado: bool = False


def _estado_tarefa(t):
    st = t.state
    if not st:
        return None
    if st.result_state:
        return st.result_state.value
    return st.life_cycle_state.value if st.life_cycle_state else None


def _ultimas_tentativas(tasks):
    """O Jobs repete uma task que falha (retentativa automática); cada tentativa vem como item próprio.
    Para o progresso, vale só a última tentativa de cada passo."""
    ultima = {}
    for t in tasks or []:
        atual = ultima.get(t.task_key)
        if atual is None or (t.attempt_number or 0) >= (atual.attempt_number or 0):
            ultima[t.task_key] = t
    return list(ultima.values())


def _resumo_run(r):
    tarefas = sorted([{"passo": t.task_key, "estado": _estado_tarefa(t), "segundos": round((t.execution_duration or 0) / 1000),
                       "inicio": t.start_time, "tentativas": (t.attempt_number or 0) + 1} for t in _ultimas_tentativas(r.tasks)],
                     key=lambda x: x["passo"])
    selecionadas = [t for t in tarefas if t["estado"] not in ("EXCLUDED", "DISABLED")]
    concluidas = [t for t in selecionadas if t["estado"] in ("SUCCESS", "FAILED", "SKIPPED", "UPSTREAM_FAILED", "CANCELED", "TIMEDOUT")]
    atual = next((t for t in selecionadas if t["estado"] in ("RUNNING", "PENDING", "QUEUED", "BLOCKED", "TERMINATING")), None)
    ciclo = r.state.life_cycle_state.value if r.state and r.state.life_cycle_state else None
    return {"run_id": r.run_id, "inicio": r.start_time, "ciclo": ciclo,
            "estado": r.state.result_state.value if r.state and r.state.result_state else ciclo,
            "tarefas": tarefas, "total": len(selecionadas), "concluidas": len(concluidas),
            "atual": atual["passo"] if atual else None, "inicio_atual": atual["inicio"] if atual else None,
            "url": f"{w.config.host.rstrip('/')}/jobs/{getattr(r, 'job_id', None) or JOB_ID}/runs/{r.run_id}"}


def _ativas():
    return [_resumo_run(w.jobs.get_run(r.run_id)) for r in w.jobs.list_runs(job_id=JOB_ID, active_only=True, limit=10)]


@app.get("/api/execucao_ativa")
def execucao_ativa():
    """Execuções rodando ou na fila, com passo atual e progresso. O app consulta a cada poucos segundos."""
    ativas = _ativas()
    rodando = [a for a in ativas if a["ciclo"] not in ("QUEUED", "PENDING") or a["atual"]]
    return {"ativas": ativas, "rodando": rodando[0] if rodando else (ativas[0] if ativas else None),
            "na_fila": [a for a in ativas if a["ciclo"] == "QUEUED"]}


@app.post("/api/execucoes/{run_id}/cancelar")
def cancelar(request: Request, run_id: int):
    w.jobs.cancel_run(run_id)
    registrar_evento(request, "app_execucao", f"execução {run_id} cancelada pelo app", detalhe={"run_id": run_id})
    return {"ok": True}


@app.post("/api/executar")
def executar(request: Request, e: Execucao):
    with TRAVA:
        return executar_conferido(request, e)


def executar_conferido(request, e):
    ativas = _ativas()
    if ativas:
        a = ativas[0]
        raise HTTPException(409, f"Já existe uma execução em andamento ({a['run_id']}). Acompanhe por aqui ou cancele antes de iniciar outra.")
    cfg = config_efetiva()
    rel = conferir_entrada(cfg, incluir_analise=True)
    try:
        iso.exigir_confirmacao(rel, e.conferencia_id, e.confirmado)
    except ValueError as erro:
        raise HTTPException(409, str(erro)) from erro
    a = rel["ambiente"]
    if e.modo and e.modo != a["modo"]:
        raise HTTPException(409, "Troque o modo na Entrada de dados e refaça a conferência; não é possível trocar só na execução.")
    passos = [p for p in (e.passos if e.passos is not None else PASSOS) if p in PASSOS]
    if not passos:
        raise HTTPException(400, "Selecione ao menos um passo válido.")
    permitidos = rel["analise"]["passos"]
    if e.passos is None:
        passos = [p for p in passos if p in permitidos]
    fora = [p for p in passos if p not in permitidos]
    if fora:
        raise HTTPException(409, f"Fora do escopo {qe.ESCOPOS[qe.escopo_de(cfg)]} com os dados escolhidos: {', '.join(p[:2] for p in fora)}. "
                                 "Troque o escopo ou a origem dos dados na Entrada de dados.")
    estrategia = cfg.get("ambiente", {}).get("estrategia_ingestao")
    if a["modo"] == "cliente" and estrategia is not None and rel["total"] == 0:
        raise HTTPException(409, "Entrada vazia. Envie ou copie os arquivos do Qlik e revise o pacote antes de executar.")
    if a["modo"] == "cliente" and estrategia == "planejar" and any(p in passos for p in PASSOS[5:]):
        raise HTTPException(409, "No planejamento de ingestão, execute somente 01, 03, 04 e 05. Publicação, semântica e paridade exigem origens carregadas e mapeadas no Bronze; upload de arquivos não faz essa ingestão.")
    campo_dados = "schema_modelo" if qe.escopo_de(cfg) == "dashboards" else "schema_bronze"
    if a["modo"] == "cliente" and estrategia == "existente" and not cfg.get("ambiente", {}).get(campo_dados):
        raise HTTPException(409, "Informe o catálogo e schema das tabelas já ingeridas. O catálogo dos arquivos não é o schema dos dados Bronze."
                            if campo_dados == "schema_bronze" else "Informe o catálogo e schema das tabelas do modelo (fatos e dimensões).")
    # no desenvolvimento, o 02 só roda para carregar os QVDs como tabelas; a regra já está em passos_permitidos
    if not passos:
        raise HTTPException(409, "Selecione ao menos um passo do escopo.")
    if "01_preparar_ambiente" not in passos and rel["marcador"] != iso.vinculo(a):
        raise HTTPException(409, "Inclua o passo 01 para vincular a entrada conferida antes de processá-la.")
    params = {"catalogo": CATALOGO_INSTALACAO, "prefixo_schema": PREFIXO,
              "modo": a["modo"], "onda": e.onda or cfg.get("ambiente", {}).get("onda") or "onda_1",
              "conferencia_entrada": rel["manifesto_id"], "apenas_preparar": "false",
              "configuracao_execucao": json.dumps(cfg, ensure_ascii=False, sort_keys=True)}
    run = w.jobs.run_now(job_id=JOB_ID, job_parameters=params, only=passos)
    registrar_evento(request, "app_execucao", f"execução disparada: {', '.join(passos)}", detalhe={"run_id": run.run_id, "parametros": params})
    return {"run_id": run.run_id, "url": f"{w.config.host.rstrip('/')}/jobs/{JOB_ID}/runs/{run.run_id}"}


@app.post("/api/entrada/preparar")
def preparar_destino(request: Request):
    with TRAVA:
        return preparar_conferido(request)


def preparar_conferido(request):
    exigir_ocioso()
    cfg = config_efetiva()
    a = ambiente_ativo(cfg)
    # O app pode ainda não ter grants no novo catálogo. O job inspeciona o destino
    # com sua identidade e concede os acessos; esta operação nunca autoriza gerar dados.
    run = w.jobs.run_now(job_id=JOB_ID, only=["01_preparar_ambiente"],
                         job_parameters={"catalogo": CATALOGO_INSTALACAO, "prefixo_schema": PREFIXO,
                                         "modo": a["modo"], "onda": cfg.get("ambiente", {}).get("onda") or "onda_1",
                                         "apenas_preparar": "true", "conferencia_entrada": "",
                                         "configuracao_execucao": json.dumps(cfg, ensure_ascii=False, sort_keys=True)})
    return {"run_id": run.run_id, "mensagem": "Criação/conferência da área solicitada. Nenhuma amostra ou dado fictício será gerado."}


@app.get("/api/entrada/preparacao/{run_id}")
def estado_preparacao(run_id: int):
    r = w.jobs.get_run(run_id)
    if r.job_id != JOB_ID:
        raise HTTPException(404, "Execução não pertence a esta instalação.")
    resumo = _resumo_run(r)
    resumo["finalizada"] = resumo["ciclo"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")
    return resumo


@app.get("/api/execucoes")
def execucoes():
    host = w.config.host.rstrip("/")
    out = []
    for r in w.jobs.list_runs(job_id=JOB_ID, limit=8, expand_tasks=True):
        tarefas = sorted([{"passo": t.task_key, "estado": (t.state.result_state.value if t.state and t.state.result_state else
                                                            (t.state.life_cycle_state.value if t.state and t.state.life_cycle_state else None)),
                           "segundos": round((t.execution_duration or 0) / 1000)} for t in _ultimas_tentativas(r.tasks)], key=lambda x: x["passo"])
        out.append({"run_id": r.run_id, "inicio": r.start_time, "fim": r.end_time,
                    "estado": r.state.result_state.value if r.state and r.state.result_state else (r.state.life_cycle_state.value if r.state else None),
                    "parametros": {p.name: (p.value if p.value is not None else p.default) for p in (r.job_parameters or [])},
                    "tarefas": tarefas, "url": f"{host}/jobs/{JOB_ID}/runs/{r.run_id}"})
    return out


# --------------------------------------------------------------------------- triagem e linhagem
@app.get("/api/triagem")
def triagem():
    C, CATALOGO, VOL = contexto_dados()
    return paralelo({
        "inventario": (f"SELECT count(*) AS arquivos, round(sum(qt_gb), 1) AS gb, round(sum(qt_linhas) / 1e6, 0) AS milhoes_linhas, count(DISTINCT espaco) AS espacos FROM {C}.inv_qvd"),
        "por_decisao": (f"SELECT decisao, count(*) AS arquivos, round(sum(qt_gb), 2) AS gb, count(DISTINCT familia) AS tabelas_logicas FROM {C}.inv_triagem GROUP BY ALL ORDER BY arquivos DESC"),
        "por_espaco": (f"""SELECT espaco, count(*) AS arquivos, round(sum(qt_gb), 2) AS gb,
                                    sum(CASE WHEN status_atividade = 'ativo' THEN 1 ELSE 0 END) AS ativos,
                                    sum(CASE WHEN fl_vazio THEN 1 ELSE 0 END) AS vazios,
                                    sum(CASE WHEN fl_duplicado THEN 1 ELSE 0 END) AS duplicados
                                    FROM {C}.inv_triagem GROUP BY ALL ORDER BY gb DESC"""),
        "top_migrar": (f"""SELECT espaco, familia, arquivos, gb, camada_hipotese, dias_sem_atualizar
                                    FROM {C}.inv_unidade_migracao WHERE decisao = 'migrar' ORDER BY gb DESC LIMIT 30"""),
    })


@app.get("/api/linhagem")
def linhagem():
    C, CATALOGO, VOL = contexto_dados()
    r = paralelo({
        "arestas": f"SELECT origem, tipo_origem, destino, tipo_destino FROM {C}.lin_aresta",
        "qvds": f"SELECT qvd, camada_destino, objeto_destino, script_produtor, profundidade FROM {C}.lin_qvd ORDER BY profundidade, qvd",
        "medidas": f"""SELECT app, medida_qlik, metric_view, medida_databricks, status_conversao,
                              concat_ws(', ', collect_set(tabela_gold)) AS tabelas_gold,
                              concat_ws(', ', collect_set(concat(tabela_origem, '.', coluna_origem))) AS colunas_origem
                       FROM {C}.lin_medida_completa GROUP BY ALL ORDER BY app, medida_qlik""",
        "scripts": f"SELECT script, papel, linhas, score, classe, size(alertas) AS alertas FROM {C}.lin_script ORDER BY score DESC",
        "alertas": f"SELECT script, tipo, detalhe FROM {C}.lin_alerta ORDER BY script, tipo",
        "paineis": f"SELECT app, nome, dashboard_id, objetos, convertidos, com_ressalva, pendentes FROM {C}.dash_painel",
        "widgets": f"SELECT * FROM {C}.dash_objeto",
    })
    arestas, qvds, medidas, scripts, alertas = r["arestas"], r["qvds"], r["medidas"], r["scripts"], r["alertas"]
    paineis, widgets = r["paineis"], r["widgets"]
    widgets.sort(key=lambda o: (o.get("app") or "", int(o["ordem"]) if o.get("ordem") not in (None, "") else 0))
    for p in paineis:
        if p.get("dashboard_id"):
            p["url"] = link(f"/sql/dashboardsv3/{p['dashboard_id']}")

    def no(x):
        return "n_" + "".join(ch if ch.isalnum() else "_" for ch in x)
    cores = {"bronze": "#E8C9A6", "silver": "#D5DCE0", "gold": "#F2DC8C"}
    linhas = ["flowchart LR"]
    for r in arestas:
        o = f'{no(r["origem"])}[("{r["origem"]}")]' if r["tipo_origem"] == "BANCO" else f'{no(r["origem"])}["{r["origem"]}"]'
        d = f'{no(r["destino"])}{{{{"{r["destino"]}"}}}}' if r["tipo_destino"] == "APP" else f'{no(r["destino"])}["{r["destino"]}"]'
        linhas.append(f"  {o} --> {d}")
    for q in qvds:
        linhas.append(f"  style {no(q['qvd'])} fill:{cores.get(q['camada_destino'], '#FFFFFF')},color:#1B3139")
    for p in paineis:
        d = no("dash_" + p["app"])
        rotulo = f"Dashboard AI/BI: {p.get('nome') or p['app']}"
        linhas.append(f'  {no(p["app"])}{{{{"{p["app"]}"}}}} --> {d}(["{rotulo}"])')
        linhas.append(f"  style {d} fill:#E5DBFF,color:#1B3139")
    return {"mermaid": "\n".join(linhas) if arestas else None, "qvds": qvds, "medidas": medidas, "scripts": scripts, "alertas": alertas,
            "paineis": paineis, "widgets": widgets}


# --------------------------------------------------------------------------- conversão e revisão
@app.get("/api/conversao")
def conversao():
    C, CATALOGO, VOL = contexto_dados()
    objetos = sql_seguro(f"""
        SELECT c.nome, c.script, c.camada, c.origem_qvd, c.status, c.nota, c.status_revisao, c.motivos, c.tentativas,
               c.contagem_qvd, c.contagem_obtida, u.estado AS estado_atual, a.decisao AS ultima_decisao, a.usuario AS decidido_por, a.ts AS decidido_em
        FROM {C}.conv_objeto c
        LEFT JOIN {C}.unidade_status u ON u.tipo = 'objeto' AND u.unidade = c.nome
        LEFT JOIN (SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY objeto ORDER BY ts DESC) rn FROM {C}.aprovacao) WHERE rn = 1) a
               ON a.objeto = c.nome
        ORDER BY CASE c.status_revisao WHEN 'bloqueado' THEN 0 WHEN 'revisao_humana' THEN 1 ELSE 2 END, c.nota, c.nome""")
    ingestao = sql_seguro(f"SELECT * FROM {C}.conv_ingestao ORDER BY qvd")
    return {"objetos": objetos, "ingestao": ingestao}


@app.get("/api/conversao/{nome}")
def conversao_detalhe(nome: str):
    C, CATALOGO, VOL = contexto_dados()
    o = sql(f"SELECT * FROM {C}.conv_objeto WHERE nome = :n", {"n": nome})
    if not o:
        raise HTTPException(404, "objeto não encontrado")
    o = o[0]
    obj = json.loads(o.pop("objeto_json") or "{}")
    qvs = ler_arquivo(f"{dirs()['scripts']}/{o['script']}.qvs")
    extra = paralelo({
        "premissas": (f"SELECT tipo, texto FROM {C}.conv_premissa WHERE script = :s", {"s": o["script"]}),
        "alertas": (f"SELECT tipo, detalhe FROM {C}.lin_alerta WHERE script = :s", {"s": o["script"]}),
        "historico": (f"SELECT ts, decisao, comentario, usuario, nota_no_momento FROM {C}.aprovacao WHERE objeto = :n ORDER BY ts DESC", {"n": nome}),
        "estado": (f"SELECT estado, atualizado_por, ts_atualizado FROM {C}.unidade_status WHERE tipo = 'objeto' AND unidade = :n", {"n": nome}),
        "llm": (f"""SELECT tentativa, segundos, tokens_entrada, tokens_saida, do_cache, ts FROM {C}.conv_auditoria_llm
                    WHERE script = :s ORDER BY ts DESC LIMIT 6""", {"s": o["script"]}),
    })
    return {**o, **extra,
            "colunas": obj.get("colunas", []), "expectativas": obj.get("expectativas", []), "cluster_by": obj.get("cluster_by", []),
            "script_qlik": qvs.decode("utf-8", errors="replace") if qvs else None}


class Decisao(BaseModel):
    decisao: str
    comentario: str | None = None


@app.post("/api/conversao/{nome}/decisao")
def decidir(request: Request, nome: str, d: Decisao):
    C, CATALOGO, VOL = contexto_dados()
    if d.decisao not in ("aprovar", "rejeitar"):
        raise HTTPException(400, "decisao deve ser aprovar ou rejeitar")
    if d.decisao == "rejeitar" and not (d.comentario or "").strip():
        raise HTTPException(400, "Ao rejeitar, escreva a orientação: ela volta para o modelo na próxima conversão.")
    o = sql(f"SELECT script, nota, sql_hash, status FROM {C}.conv_objeto WHERE nome = :n", {"n": nome})
    if not o:
        raise HTTPException(404, "objeto não encontrado")
    o = o[0]
    if d.decisao == "aprovar" and o["status"] != "ok":
        raise HTTPException(400, "Objeto não passou na validação automática; só é possível rejeitar com orientação.")
    u = usuario(request)
    sql(f"INSERT INTO {C}.aprovacao VALUES (current_timestamp(), :n, :s, :d, :c, :u, :nota, :h)",
        {"n": nome, "s": o["script"], "d": d.decisao, "c": d.comentario, "u": u, "nota": o["nota"], "h": o["sql_hash"]})
    estado = "aprovado" if d.decisao == "aprovar" else "rejeitado"
    sql(f"""MERGE INTO {C}.unidade_status t
            USING (SELECT 'objeto' AS tipo, :n AS unidade, CAST(NULL AS STRING) AS onda, :e AS estado, :det AS detalhe,
                          current_timestamp() AS ts_atualizado, :u AS atualizado_por, 'app' AS execucao_id) s
            ON t.tipo = s.tipo AND t.unidade = s.unidade
            WHEN MATCHED THEN UPDATE SET estado = s.estado, detalhe = s.detalhe, ts_atualizado = s.ts_atualizado,
                                         atualizado_por = s.atualizado_por, execucao_id = s.execucao_id
            WHEN NOT MATCHED THEN INSERT *""",
        {"n": nome, "e": estado, "det": json.dumps({"comentario": d.comentario}, ensure_ascii=False), "u": u})
    registrar_evento(request, "app_revisao", f"{nome}: {d.decisao}", objeto=nome, tipo_objeto="objeto",
                     detalhe={"comentario": d.comentario, "nota": o["nota"]})
    return {"ok": True, "estado": estado}


# --------------------------------------------------------------------------- paridade, segurança, diário
@app.get("/api/paridade")
def paridade():
    C, CATALOGO, VOL = contexto_dados()
    return paralelo({
        "resultado": (f"SELECT objeto, nivel, teste, grupos, divergencias, esperado, obtido, status, detalhe, ts_execucao FROM {C}.par_resultado ORDER BY objeto, nivel"),
        "historico": (f"""SELECT ts_execucao, count(*) AS testes, sum(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS ok
                                   FROM {C}.par_historico GROUP BY ALL ORDER BY ts_execucao DESC LIMIT 20"""),
    })


@app.get("/api/semantica")
def semantica():
    C, CATALOGO, VOL = contexto_dados()
    return paralelo({
        "medidas": (f"SELECT app, qId, titulo, metric_view, medida, status, observacao, teste FROM {C}.sem_medida ORDER BY app, qId"),
        "perfis": (f"SELECT * FROM {C}.gov_teste_perfil ORDER BY usuario_qlik"),
        "acesso": (f"SELECT grupo_idp, usuario_qlik, concat_ws(', ', sort_array(collect_set(valor_liberado))) AS valores FROM {C}.gov_acesso_regional_efetivo GROUP BY ALL ORDER BY grupo_idp"),
        "glossario": (f"SELECT app, termo, tipo, definicao, formula_qlik, objeto, status FROM {C}.doc_glossario ORDER BY app, tipo, termo"),
    })


@app.get("/api/dashboards")
def dashboards():
    C, CATALOGO, VOL = contexto_dados()
    r = paralelo({
        "paineis": f"""SELECT app, nome, dashboard_id, url, estado, objetos, convertidos, com_ressalva, pendentes, cobertura, publicado_em, ts
                       FROM {C}.dash_painel ORDER BY app""",
        "objetos": f"SELECT * FROM {C}.dash_objeto",
    })
    # ordem das pastas e objetos como no Qlik; tabelas antigas, sem a coluna ordem, caem na ordem alfabética
    r["objetos"].sort(key=lambda o: (o.get("app") or "", int(o["ordem"]) if o.get("ordem") not in (None, "") else 0, o.get("pasta") or "", o.get("objeto_id") or ""))
    for p in r["paineis"]:
        if p.get("dashboard_id"):
            p["url"] = link(f"/sql/dashboardsv3/{p['dashboard_id']}")
            if p.get("publicado_em"):
                p["url_publicado"] = link(f"/sql/dashboardsv3/{p['dashboard_id']}/published")
    return r


@app.get("/api/eventos")
def eventos(limite: int = 200, passo: str | None = None):
    C, CATALOGO, VOL = contexto_dados()
    filtro = "WHERE passo = :p" if passo else ""
    colunas = "ts, execucao_id, passo, nivel, tipo_objeto, objeto, mensagem, usuario"
    base = f"SELECT {colunas} FROM {C}.evento {filtro}"
    if C != CONTROLE_CONFIG:
        extra = " AND passo = :p" if passo else ""
        base += f" UNION ALL SELECT {colunas} FROM {CONTROLE_CONFIG}.evento WHERE passo LIKE 'app_%'{extra}"
    return sql_seguro(f"SELECT * FROM ({base}) ORDER BY ts DESC LIMIT {min(max(int(limite), 1), 1000)}", {"p": passo} if passo else None)


@app.get("/api/unidades")
def unidades(tipo: str | None = None):
    C, CATALOGO, VOL = contexto_dados()
    filtro = "WHERE tipo = :t" if tipo else ""
    return sql_seguro(f"SELECT tipo, unidade, estado, detalhe, ts_atualizado, atualizado_por FROM {C}.unidade_status {filtro} ORDER BY tipo, unidade",
                      {"t": tipo} if tipo else None)


_WSID = None


def workspace_id():
    global _WSID
    if _WSID is None:
        try:
            _WSID = w.get_workspace_id()
        except Exception:
            _WSID = ""
    return _WSID


def link(caminho: str) -> str:
    host, o = w.config.host.rstrip("/"), workspace_id()
    sep = "&" if "?" in caminho else "?"
    return f"{host}{caminho}{sep}o={o}" if o else f"{host}{caminho}"


@app.get("/api/publicacao")
def publicacao():
    C, CATALOGO, VOL = contexto_dados()
    PREFIXO = ambiente_ativo()["prefixo"]
    r = paralelo({
        "pipeline": f"SELECT pipeline_id, update_id, estado, objetos, ts FROM {C}.conv_pipeline",
        "tabelas": f"""SELECT table_schema, table_name, table_type, comment FROM {CATALOGO}.information_schema.tables
                       WHERE table_schema IN ('{PREFIXO}_silver', '{PREFIXO}_gold')
                         AND left(table_name, 2) <> '__' AND left(table_name, 10) <> 'event_log_'
                       ORDER BY table_schema DESC, table_name""",
        "bundle": f"""SELECT ts, detalhe FROM {C}.evento WHERE passo = '06_publicar' AND mensagem LIKE 'bundle gerado%' ORDER BY ts DESC LIMIT 1""",
    })
    p = r["pipeline"][0] if r["pipeline"] else None
    if p and p.get("pipeline_id") and p["pipeline_id"] != "None":
        p["url"] = link(f"/pipelines/{p['pipeline_id']}")
        if p.get("update_id") and p["update_id"] != "None":
            p["url_execucao"] = link(f"/pipelines/{p['pipeline_id']}/updates/{p['update_id']}")
    else:
        p = None
    for t in r["tabelas"]:
        t["tipo"] = {"METRIC_VIEW": "metric view", "MATERIALIZED_VIEW": "materialized view", "MANAGED": "tabela",
                     "VIEW": "view", "STREAMING_TABLE": "streaming table"}.get(t["table_type"], str(t["table_type"]).lower())
        t["url"] = link(f"/explore/data/{CATALOGO}/{t['table_schema']}/{t['table_name']}")
    return {"pipeline": p, "tabelas": r["tabelas"], "bundle": r["bundle"][0] if r["bundle"] else None,
            "job_url": link(f"/jobs/{JOB_ID}"), "schema_gold_url": link(f"/explore/data/{CATALOGO}/{PREFIXO}_gold"),
            "volume_url": link(f"/explore/data/volumes/{CATALOGO}/{PREFIXO}_ctrl/arquivos")}


@app.get("/api/camadas")
def camadas():
    """Mapa de onde cada camada da migração vive no Unity Catalog, com links para o Catalog Explorer."""
    C, CATALOGO, VOL = contexto_dados()
    PREFIXO = ambiente_ativo()["prefixo"]
    amb = config_efetiva().get("ambiente", {}) or {}
    bronze = ambiente_ativo()["bronze"]
    cat_b, sch_b = bronze.split(".")
    schemas = {"bronze": (cat_b, sch_b), "silver": (CATALOGO, f"{PREFIXO}_silver"), "gold": (CATALOGO, f"{PREFIXO}_gold"),
               "controle": (CATALOGO, f"{PREFIXO}_ctrl"), "sandbox": (CATALOGO, f"{PREFIXO}_sandbox")}
    filtro = "left(table_name, 2) <> '__' AND left(table_name, 10) <> 'event_log_'"
    consultas = {k: (f"""SELECT table_name, table_type, comment FROM {c}.information_schema.tables
                         WHERE table_schema = :s AND {filtro} ORDER BY table_name""", {"s": sc}) for k, (c, sc) in schemas.items()}
    r = paralelo(consultas)
    tipo = {"METRIC_VIEW": "metric view", "MATERIALIZED_VIEW": "materialized view", "MANAGED": "tabela", "VIEW": "view",
            "STREAMING_TABLE": "streaming table", "EXTERNAL": "tabela externa"}
    out = {}
    for k, (c, sc) in schemas.items():
        tabs = [{"nome": t["table_name"], "tipo": tipo.get(t["table_type"], str(t["table_type"]).lower()), "descricao": t["comment"],
                 "url": link(f"/explore/data/{c}/{sc}/{t['table_name']}")} for t in r[k]]
        out[k] = {"catalogo": c, "schema": sc, "fqn": f"{c}.{sc}", "url": link(f"/explore/data/{c}/{sc}"), "tabelas": tabs}
    # metric views ficam no gold; separadas para o mapa
    out["metric_views"] = {**out["gold"], "tabelas": [t for t in out["gold"]["tabelas"] if t["tipo"] == "metric view"]}
    out["gold"] = {**out["gold"], "tabelas": [t for t in out["gold"]["tabelas"] if t["tipo"] != "metric view"]}
    # entrada (raw): arquivos no volume
    d = dirs()
    ent = {k: len(_listar(v)) for k, v in d.items()}
    vol = ambiente_ativo()["entrada"]
    partes = vol.strip("/").split("/")   # Volumes/cat/sch/vol/...
    out["entrada"] = {"volume": vol, "pastas": d, "arquivos": ent,
                      "url": link(f"/explore/data/volumes/{partes[1]}/{partes[2]}/{partes[3]}") if len(partes) >= 4 else None}
    out["modo"] = amb.get("modo", "demo")
    out["pipeline"] = (sql_seguro(f"SELECT pipeline_id FROM {C}.conv_pipeline") or [{}])[0].get("pipeline_id")
    if out["pipeline"] and out["pipeline"] != "None":
        out["pipeline_url"] = link(f"/pipelines/{out['pipeline']}")
    return out


@app.get("/api/download/bundle")
def download_bundle():
    C, CATALOGO, VOL = contexto_dados()
    nomes = [f for f in _listar(f"{VOL}/saida") if f["nome"].endswith("_bundle.zip")]
    if not nomes:
        raise HTTPException(404, "Bundle ainda não gerado. Execute o passo 06.")
    dados = ler_arquivo(f"{VOL}/saida/{nomes[0]['nome']}")
    return StreamingResponse(io.BytesIO(dados), media_type="application/zip",
                             headers={"Content-Disposition": f"attachment; filename={nomes[0]['nome']}"})


@app.get("/api/download/glossario")
def download_glossario():
    C, CATALOGO, VOL = contexto_dados()
    docs = [f for f in _listar(f"{VOL}/saida/docs") if f["nome"].endswith(".md")]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for d in docs:
            z.writestr(d["nome"], ler_arquivo(f"{VOL}/saida/docs/{d['nome']}") or b"")
    buf.seek(0)
    return StreamingResponse(buf, media_type="application/zip", headers={"Content-Disposition": "attachment; filename=glossario.zip"})


@app.get("/api/download/dashboards")
def download_dashboards():
    C, CATALOGO, VOL = contexto_dados()
    arquivos = [f for f in _listar(f"{VOL}/saida/dashboards") if f["nome"].endswith(".lvdash.json")]
    if not arquivos:
        raise HTTPException(404, "Nenhum dashboard gerado ainda. Execute o passo 09.")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for a in arquivos:
            z.writestr(a["nome"], ler_arquivo(f"{VOL}/saida/dashboards/{a['nome']}") or b"")
    buf.seek(0)
    return StreamingResponse(buf, media_type="application/zip", headers={"Content-Disposition": "attachment; filename=dashboards_aibi.zip"})


@app.exception_handler(HTTPException)
async def erro_http(_, exc: HTTPException):
    return JSONResponse(status_code=exc.status_code, content={"erro": exc.detail})


app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static"), html=True), name="static")
