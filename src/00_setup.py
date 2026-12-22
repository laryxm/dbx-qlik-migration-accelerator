# Databricks notebook source
# DBTITLE 1,Configuração central do acelerador
# Os demais notebooks fazem %run ./00_setup. Sem SQL aqui, para o %run ficar instantâneo.
# Ordem de precedência da configuração:
#   1. config/acelerador.yml (padrão, vem no pacote)
#   2. /Volumes/<catalogo>/<prefixo>_ctrl/arquivos/config/acelerador.json (gravado pelo app)
#   3. parâmetros do job ou widgets: catalogo, prefixo_schema, onda, modo, modelo, app_nome, warehouse_id, execucao_id

import json, os, uuid, copy
import yaml

_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
WS_DIR = "/Workspace" + _nb_path.rsplit("/", 1)[0]

with open(f"{WS_DIR}/config/acelerador.yml", encoding="utf-8") as _f:
    _CFG_PADRAO = yaml.safe_load(_f)

def _widget(nome, padrao):
    try:
        dbutils.widgets.text(nome, str(padrao) if padrao is not None else "")
        v = dbutils.widgets.get(nome)
        return v if v != "" else padrao
    except Exception:
        return padrao

def _mesclar(base, extra):
    out = copy.deepcopy(base)
    for k, v in (extra or {}).items():
        out[k] = _mesclar(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out

CATALOG = _widget("catalogo", _CFG_PADRAO["ambiente"]["catalogo"])
PREFIXO = _widget("prefixo_schema", _CFG_PADRAO["ambiente"]["prefixo_schema"])
SCH_CTRL = f"{PREFIXO}_ctrl"
VOLUME = f"/Volumes/{CATALOG}/{SCH_CTRL}/arquivos"
ARQ_CONFIG = f"{VOLUME}/config/acelerador.json"

CFG = _CFG_PADRAO
if os.path.exists(ARQ_CONFIG):
    with open(ARQ_CONFIG, encoding="utf-8") as _f:
        CFG = _mesclar(_CFG_PADRAO, json.load(_f))
_snapshot_execucao = _widget("configuracao_execucao", None)
if _snapshot_execucao:
    CFG = _mesclar(_CFG_PADRAO, json.loads(_snapshot_execucao))
CFG["ambiente"]["catalogo"], CFG["ambiente"]["prefixo_schema"] = CATALOG, PREFIXO
CFG["ambiente"]["onda"] = _widget("onda", CFG["ambiente"]["onda"])
# O default vazio do job respeita a escolha salva; nunca força a demo.
CFG["ambiente"]["modo"] = _widget("modo", None) or CFG["ambiente"].get("modo", "cliente")
CFG["ia"]["endpoint"] = _widget("modelo", CFG["ia"]["endpoint"])
APP_NOME = _widget("app_nome", None)
WAREHOUSE_ID = _widget("warehouse_id", None)      # warehouse dos dashboards AI/BI (passo 09)
APENAS_PREPARAR = str(_widget("apenas_preparar", "false")).lower() == "true"
CONFERENCIA_ENTRADA = _widget("conferencia_entrada", None)
CATALOGO_INSTALACAO, VOLUME_CONFIG, PREFIXO_INSTALACAO = CATALOG, VOLUME, PREFIXO
import isolamento as iso
AMBIENTE_ISOLADO = iso.resolver_ambiente(CFG, CATALOGO_INSTALACAO, PREFIXO)
CATALOG = AMBIENTE_ISOLADO["catalogo"]
PREFIXO = AMBIENTE_ISOLADO["prefixo"]
SCH_CTRL = f"{PREFIXO}_ctrl"
VOLUME = AMBIENTE_ISOLADO["volume"]

AMB, IA, TRI, CONV, REV, PAR, SEG, PUB = (CFG[k] for k in
    ("ambiente", "ia", "triagem", "conversao", "revisao", "paridade", "seguranca", "publicacao"))

MODO, ONDA = AMBIENTE_ISOLADO["modo"], AMB["onda"]
if MODO not in ("demo", "cliente"):
    raise ValueError(f"modo deve ser 'demo' ou 'cliente', veio '{MODO}'")
if not AMB.get("dono"):
    AMB["dono"] = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
SCH_SILVER, SCH_GOLD, SCH_SANDBOX = f"{PREFIXO}_silver", f"{PREFIXO}_gold", f"{PREFIXO}_sandbox"
if MODO == "cliente" and AMB.get("schema_bronze"):
    BRONZE_FQN = AMB["schema_bronze"]                      # demo jamais escreve na origem do cliente
    SCH_BRONZE = BRONZE_FQN.split(".")[-1]
    CAT_BRONZE = BRONZE_FQN.split(".")[0]
else:
    SCH_BRONZE, CAT_BRONZE = f"{PREFIXO}_bronze", CATALOG
    BRONZE_FQN = f"{CAT_BRONZE}.{SCH_BRONZE}"
C = f"{CATALOG}.{SCH_CTRL}"

ENT = CFG.get("entrada", {})
VOLUME_ENTRADA = AMBIENTE_ISOLADO["entrada"]
from databricks.sdk import WorkspaceClient
CLIENTE_ISOLAMENTO = WorkspaceClient()
RELATORIO_ENTRADA = iso.conferir_sdk(CLIENTE_ISOLAMENTO, AMBIENTE_ISOLADO)
if iso.ler_json_local(f"{VOLUME}/{iso.MARCADOR}") is None:
    _existentes = spark.sql(f"SELECT table_schema, count(*) AS objetos FROM {CATALOG}.information_schema.tables "
                           f"WHERE table_schema IN ('{PREFIXO}_bronze', '{PREFIXO}_silver', '{PREFIXO}_gold', '{PREFIXO}_sandbox') "
                           "GROUP BY table_schema").collect()
    if _existentes:
        raise ValueError("Destino legado com objetos sem vínculo de origem: preserve-o e escolha um catálogo limpo em Entrada de dados.")
if not APENAS_PREPARAR and RELATORIO_ENTRADA["bloqueios"]:
    raise ValueError(" ".join(RELATORIO_ENTRADA["bloqueios"]))
DIR_INVENT  = f"{VOLUME_ENTRADA}/{ENT.get('pasta_inventario', 'inventario')}"
DIR_SCRIPTS = f"{VOLUME_ENTRADA}/{ENT.get('pasta_scripts', 'scripts')}"
DIR_APPS    = f"{VOLUME_ENTRADA}/{ENT.get('pasta_apps', 'apps')}"
DIR_QVD     = f"{VOLUME_ENTRADA}/{ENT.get('pasta_qvd', 'qvd')}"
DIR_SAIDA   = f"{VOLUME}/saida"                             # bundle e documentos gerados

LLM_ENDPOINT = IA["endpoint"]
ESCOPO_AMBIENTE = f"{CATALOG}_{PREFIXO}_{MODO}"
PIPELINE_NAME = f"{PUB['nome_bundle']}_{ESCOPO_AMBIENTE}"
DIR_TRABALHO = f"{WS_DIR}/execucoes/{ESCOPO_AMBIENTE}"
TAGS = {**AMB.get("tags", {}), "Owner": AMB["dono"], "onda": ONDA, "gerado_por": "acelerador_qlik",
        "modo": MODO, "instalacao": APP_NOME or f"{CATALOGO_INSTALACAO}_{PREFIXO_INSTALACAO}"}
EXECUCAO_ID = _widget("execucao_id", None) or f"interativo-{uuid.uuid4().hex[:8]}"
DIR_PIPELINE_SQL = f"{DIR_TRABALHO}/pipeline_gerado"
# Mesmo rodando uma task isolada pelo Jobs, é preciso conferir a entrada.
if not APENAS_PREPARAR:
    _conferencia_run = iso.ler_json_local(f"{VOLUME}/config/conferencias/{EXECUCAO_ID}.json")
    _conferencia_valida = (_conferencia_run and _conferencia_run.get("ambiente") == iso.vinculo(AMBIENTE_ISOLADO)
                          and _conferencia_run.get("conferencia_id") == CONFERENCIA_ENTRADA)
    if not _conferencia_valida:
        if not CONFERENCIA_ENTRADA:
            print(json.dumps(RELATORIO_ENTRADA, ensure_ascii=False, indent=2))
        iso.exigir_confirmacao(RELATORIO_ENTRADA, CONFERENCIA_ENTRADA, bool(CONFERENCIA_ENTRADA))

def tags_sql(kind, name):
    if AMBIENTE_ISOLADO.get("interface_v2") and MODO == "demo" and kind in ("TABLE", "VIEW", "FUNCTION"):
        import ciclo_vida
        ciclo_vida.anotar_objeto(CLIENTE_ISOLAMENTO, AMBIENTE_ISOLADO, "função" if kind == "FUNCTION" else "tabela/view", name)
    pares = ", ".join(f"'{k}' = '{v}'" for k, v in TAGS.items())
    return f"ALTER {kind} {name} SET TAGS ({pares})"

import acel_ctrl
CTRL = acel_ctrl.Controle(spark, C, EXECUCAO_ID, ONDA)

# O que migrar: fluxo de dados, fluxo + dashboards ou só dashboards (Entrada de dados).
import qlik_entrada as qe
ESCOPO = qe.escopo_de(CFG)
ESTRATEGIA = ("qvd" if ESCOPO == "dashboards" else "existente") if MODO == "demo" else \
             (AMB.get("estrategia_ingestao") or ("existente" if AMB.get("schema_bronze") else "planejar"))
# Onde estão as tabelas do modelo que as metric views leem. No "só dashboards" com modelo já publicado,
# é o schema informado (só leitura); nos demais casos, o Gold do acelerador. Metric views sempre no Gold do acelerador.
GOLD_FONTE = AMB["schema_modelo"] if (ESCOPO == "dashboards" and MODO == "cliente" and ESTRATEGIA == "existente"
                                       and AMB.get("schema_modelo")) else f"{CATALOG}.{SCH_GOLD}"

def sair_se_fora_do_escopo(passo):
    if passo not in qe.passos_permitidos(ESCOPO, MODO, ESTRATEGIA):
        CTRL.evento(passo, f"fora do escopo {qe.ESCOPOS[ESCOPO]} (dados: {ESTRATEGIA}): passo não executado", nivel="aviso")
        CTRL.gravar()
        dbutils.notebook.exit(f"fora do escopo {ESCOPO}")

print(f"Escopo {ESCOPO} · dados {ESTRATEGIA} · modelo {GOLD_FONTE}")
print(f"Catálogo {CATALOG} · prefixo {PREFIXO} · modo {MODO} · onda {ONDA} · bronze {BRONZE_FQN} · modelo {LLM_ENDPOINT} · execução {EXECUCAO_ID}")
