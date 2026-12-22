# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC <div style="background:#1B3139;padding:28px 32px;border-radius:10px;font-family:'DM Sans',Arial,sans-serif;">
# MAGIC <div style="color:#FF3621;font-size:13px;letter-spacing:2px;font-weight:700;">ACELERADOR QLIK · PASSO 9</div>
# MAGIC <div style="color:#FFFFFF;font-size:30px;font-weight:700;margin-top:6px;">Pastas do Qlik para dashboards AI/BI</div>
# MAGIC <p style="color:#C7D0D4;font-size:16px;line-height:1.5;margin:10px 0 0 0;">Cada app vira um dashboard AI/BI e cada pasta vira uma página. KPIs, gráficos, tabelas, pivôs e filter panes são recriados sobre as metric views do passo 07, com as mesmas medidas mestras. A conversão é determinística, sem IA: o que não tem equivalente seguro fica marcado na página como pendência. O dashboard é criado como rascunho para revisão.</p>
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ### Entrada esperada
# MAGIC Um `NomeDoApp_pastas.json` por app, na pasta `apps/`, ao lado do `_medidas.json`. Ele lista as pastas (sheets) e, em cada uma, os objetos com tipo, título, dimensões, medidas e posição na grade. O formato está em `qlik_amostra/apps/` e em `docs/dashboards-aibi.md`.
# MAGIC
# MAGIC | Qlik | AI/BI |
# MAGIC |---|---|
# MAGIC | App | Dashboard (rascunho) |
# MAGIC | Pasta (sheet) | Página |
# MAGIC | KPI | Counter |
# MAGIC | Gráfico de barras / linhas / pizza | Bar / line / pie |
# MAGIC | Combo | Barras agrupadas, com ressalva |
# MAGIC | Tabela / tabela dinâmica | Table / pivot |
# MAGIC | Filter pane | Filtros da página ligados às metric views |
# MAGIC | Texto e imagem | Texto (expressões ficam como texto fixo) |
# MAGIC | Mapa, gauge, extensões | Pendência marcada na página |

# COMMAND ----------

# MAGIC %run ./00_setup

# COMMAND ----------

# DBTITLE 1,Escopo da migração
sair_se_fora_do_escopo("09_dashboards_aibi")

# COMMAND ----------

# DBTITLE 1,Contexto
if MODO == "cliente" and AMB.get("estrategia_ingestao") == "planejar":
    raise ValueError("Ingestão apenas planejada: dashboards bloqueados. Carregue e mapeie as origens no Bronze antes de executar o passo 09.")
_etapa = CTRL.etapa("09_dashboards_aibi"); _etapa.__enter__()
import json, os, hashlib, html
from datetime import datetime, timezone
import qlik_dashboard as qd
from pyspark.sql import functions as F

DASH = {"publicar": False, "pasta": None, "moeda": "BRL", "fator_altura": 1.5, "marcar_pendencias": True, "prefixo_nome": "[Qlik] ",
        **(CFG.get("dashboards") or {})}
PASTAS = sorted(f for f in os.listdir(DIR_APPS) if f.endswith("_pastas.json")) if os.path.exists(DIR_APPS) else []
print(f"{len(PASTAS)} export(s) de pastas: {PASTAS}")
if not PASTAS:
    CTRL.evento("09_dashboards_aibi", "nenhum _pastas.json na entrada: dashboards não gerados", nivel="aviso")
    _etapa.__exit__(None, None, None)
    dbutils.notebook.exit("sem _pastas.json")
if not spark.catalog.tableExists(f"{C}.sem_medida"):
    CTRL.evento("09_dashboards_aibi", "metric views ainda não geradas: rode o passo 07 antes do 09", nivel="aviso")
    _etapa.__exit__(None, None, None)
    dbutils.notebook.exit("sem metric views")

MEDIDAS = {}
for f in sorted(os.listdir(DIR_APPS)):
    if f.endswith("_medidas.json"):
        j = json.load(open(f"{DIR_APPS}/{f}", encoding="utf-8"))
        MEDIDAS[j["app"]] = j
SEM = [r.asDict() for r in spark.table(f"{C}.sem_medida").collect()]
MVS = sorted({r["metric_view"] for r in SEM if r.get("metric_view")})
COLUNAS_MV = {}
if MVS:
    lista = ", ".join(f"'{m}'" for m in MVS)
    for r in spark.sql(f"""SELECT table_name, column_name FROM {CATALOG}.information_schema.columns
                           WHERE table_schema = '{SCH_GOLD}' AND table_name IN ({lista})""").collect():
        COLUNAS_MV.setdefault(r.table_name, []).append(r.column_name)
print(f"metric views no gold: {sorted(COLUNAS_MV)}")

# warehouse dos dashboards: parâmetro do job; instalações antigas usam o warehouse do app
WAREHOUSE = WAREHOUSE_ID
if not WAREHOUSE and APP_NOME:
    try:
        for r in CLIENTE_ISOLAMENTO.apps.get(APP_NOME).resources or []:
            if r.sql_warehouse and r.sql_warehouse.id:
                WAREHOUSE = r.sql_warehouse.id
    except Exception as e:
        print(f"não foi possível ler o warehouse do app {APP_NOME}: {e}")
if not WAREHOUSE:
    raise ValueError("Sem SQL warehouse para os dashboards: informe o parâmetro warehouse_id do job (reaplique a instalação).")
PASTA_WS = DASH["pasta"] or f"{DIR_TRABALHO}/dashboards"
print(f"warehouse {WAREHOUSE} · pasta {PASTA_WS} · publicar={DASH['publicar']}")

# COMMAND ----------

# DBTITLE 1,Converter e testar cada widget na metric view
def converter(pastas, bloqueados=None):
    conv = qd.Conversor(pastas, MEDIDAS.get(pastas["app"]), SEM, COLUNAS_MV, CATALOG, SCH_GOLD, PAR["colunas_periodo"],
                        {**{k: DASH[k] for k in ("moeda", "fator_altura", "marcar_pendencias", "prefixo_nome")}, "bloqueados": bloqueados or {}})
    painel, objetos = conv.converter()
    return conv, painel, objetos

RESULTADOS = []
for arq in PASTAS:
    try:
        pastas = qd.carregar_pastas(open(f"{DIR_APPS}/{arq}", encoding="utf-8").read())
    except Exception as e:
        CTRL.evento("09_dashboards_aibi", f"{arq}: export inválido · {e}", nivel="erro", objeto=arq, tipo_objeto="app")
        continue
    if pastas["app"] not in MEDIDAS:
        CTRL.evento("09_dashboards_aibi", f"{arq}: falta {pastas['app']}_medidas.json; medidas não podem ser resolvidas", nivel="aviso", objeto=pastas["app"], tipo_objeto="app")
    conv, painel, objetos = converter(pastas)
    bloqueados = {}
    for o in objetos:
        if not o["consulta_teste"]:
            continue
        try:
            spark.sql(o["consulta_teste"]).collect()
        except Exception as e:
            bloqueados[(o["pasta"], o["objeto_id"])] = "consulta na metric view falhou: " + str(e).split("\n")[0][:300]
    if bloqueados:
        conv, painel, objetos = converter(pastas, bloqueados)
    if not any(o["consulta_teste"] and o["status"] in ("convertido", "convertido_com_ressalva") for o in objetos):
        # sem nenhuma medida utilizável, um dashboard só de pendências não ajuda ninguém
        CTRL.evento("09_dashboards_aibi", f"{pastas['app']}: nenhuma medida com metric view testada; dashboard não criado. "
                    "Aprove e publique o Gold e rode 06 a 09", nivel="aviso", objeto=pastas["app"], tipo_objeto="app")
        continue
    erros = qd.validar_estrutura(painel)
    if erros:
        raise ValueError(f"{pastas['app']}: estrutura do dashboard inválida, nada foi criado: {erros[:5]}")
    for o in objetos:
        o["teste"] = "falhou" if o["status"] == "falhou" else ("ok" if o["consulta_teste"] else "nao_aplicavel")
    RESULTADOS.append({"app": pastas["app"], "nome": conv.nome_exibicao(), "painel": painel, "objetos": objetos, "resumo": qd.resumo(objetos)})
    print(f"{pastas['app']}: {qd.resumo(objetos)}")

# COMMAND ----------

# DBTITLE 1,Gravar o JSON e criar ou atualizar o rascunho no workspace
from databricks.sdk.service.dashboards import Dashboard
from databricks.sdk.errors import NotFound

w = CLIENTE_ISOLAMENTO
os.makedirs(f"{DIR_SAIDA}/dashboards", exist_ok=True)
w.workspace.mkdirs(PASTA_WS)
anteriores = {r.app: r.asDict() for r in spark.table(f"{C}.dash_painel").collect()} if spark.catalog.tableExists(f"{C}.dash_painel") else {}

def _sdk(metodo, dashboard_id=None, **campos):
    """SDK novo recebe dashboard=Dashboard(...); versões antigas recebem os campos soltos."""
    ident = (dashboard_id,) if dashboard_id else ()
    try:
        return metodo(*ident, dashboard=Dashboard(**campos))
    except TypeError:
        return metodo(*ident, **campos)

def _url(dashboard_id):
    return f"{w.config.host.rstrip('/')}/sql/dashboardsv3/{dashboard_id}"

LINHAS_PAINEL, LINHAS_OBJ = [], []
for r in RESULTADOS:
    serial = json.dumps(r["painel"], ensure_ascii=False, sort_keys=True)
    hash_json = hashlib.sha256(serial.encode("utf-8")).hexdigest()[:16]
    arquivo = f"{DIR_SAIDA}/dashboards/{r['app']}.lvdash.json"
    with open(arquivo, "w", encoding="utf-8") as f:
        f.write(json.dumps(r["painel"], ensure_ascii=False, indent=2))
    ant = anteriores.get(r["app"]) or {}
    dashboard_id, estado, etag = ant.get("dashboard_id"), None, None
    if dashboard_id:
        try:
            atual = w.lakeview.get(dashboard_id)
            if str(getattr(atual, "lifecycle_state", "") or "").endswith("TRASHED"):
                dashboard_id = None
            elif (ant.get("etag") and atual.etag != ant["etag"]) or (ant.get("nome") and atual.display_name != ant["nome"]):
                # alguém editou o rascunho no workspace: não sobrescrever.
                # O etag muda com o conteúdo, mas não com a troca de nome; por isso o nome também é conferido.
                estado, etag = "preservado_edicao_manual", ant["etag"]
        except NotFound:
            dashboard_id = None
    try:
        if dashboard_id and estado is None:
            if ant.get("hash_json") == hash_json:
                estado, etag = "sem_mudancas", ant.get("etag")
            else:
                d = _sdk(w.lakeview.update, dashboard_id=dashboard_id, display_name=r["nome"], serialized_dashboard=serial, warehouse_id=WAREHOUSE)
                estado, etag = "atualizado", d.etag
        elif not dashboard_id:
            d = _sdk(w.lakeview.create, display_name=r["nome"], serialized_dashboard=serial, warehouse_id=WAREHOUSE, parent_path=PASTA_WS)
            dashboard_id, estado, etag = d.dashboard_id, "criado", d.etag
            if AMBIENTE_ISOLADO.get("interface_v2") and MODO == "demo":
                import ciclo_vida
                ciclo_vida.anotar_dashboard(w, AMBIENTE_ISOLADO, dashboard_id)
    except Exception as e:
        texto = str(e).split("\n")[0][:400]
        if "exist" in texto.lower():
            texto = (f"já existe um dashboard '{r['nome']}' em {PASTA_WS} sem vínculo com o acelerador; ele não foi adotado nem sobrescrito. "
                     "Renomeie ou mova o existente, ou ajuste dashboards.prefixo_nome")
        CTRL.evento("09_dashboards_aibi", f"{r['app']}: dashboard não criado · {texto}", nivel="erro", objeto=r["app"], tipo_objeto="app")
        estado = "falhou"
    publicado = None
    if DASH["publicar"] and dashboard_id and estado in ("criado", "atualizado", "sem_mudancas"):
        # cada leitor consulta com a própria credencial: o row filter do Section Access vale por usuário
        w.lakeview.publish(dashboard_id, warehouse_id=WAREHOUSE, embed_credentials=False)
        publicado = datetime.now(timezone.utc).isoformat()
    s = r["resumo"]
    nome_gravado = ant.get("nome") if estado == "preservado_edicao_manual" else r["nome"]
    LINHAS_PAINEL.append((r["app"], nome_gravado, dashboard_id, PASTA_WS, _url(dashboard_id) if dashboard_id else None, estado, etag,
                          hash_json if estado in ("criado", "atualizado", "sem_mudancas") else ant.get("hash_json"),
                          s["objetos"], s["convertidos"], s["com_ressalva"], s["nao_convertidos"] + s["falharam"], float(s["cobertura"]),
                          arquivo, publicado or ant.get("publicado_em")))
    for ordem, o in enumerate(r["objetos"]):
        LINHAS_OBJ.append((o["app"], ordem, o["pasta"], o["objeto_id"], o["tipo_qlik"], o["titulo"], o["widget"], o["metric_view"],
                           o["medidas"], o["dimensoes"], o["status"], o["teste"], o["observacao"]))
    CTRL.estado("dashboard", r["app"], {"criado": "publicado" if publicado else "convertido", "atualizado": "publicado" if publicado else "convertido",
                                        "sem_mudancas": "publicado" if publicado else "convertido",
                                        "preservado_edicao_manual": "revisao_humana"}.get(estado, "bloqueado"),
                {"dashboard_id": dashboard_id, "estado": estado, **s})
    CTRL.evento("09_dashboards_aibi", f"{r['app']}: dashboard {estado} · {s['convertidos'] + s['com_ressalva']} de {s['objetos']} objetos convertidos",
                objeto=r["app"], tipo_objeto="app", nivel="info" if estado != "falhou" else "erro",
                detalhe={"dashboard_id": dashboard_id, "arquivo": arquivo, **s})
    print(f"{r['app']}: {estado} · {_url(dashboard_id) if dashboard_id else '-'}")

for a, ant in anteriores.items():
    if a not in {r["app"] for r in RESULTADOS}:
        LINHAS_PAINEL.append(tuple(ant.get(k) for k in ("app", "nome", "dashboard_id", "pasta", "url", "estado", "etag", "hash_json", "objetos",
                                                        "convertidos", "com_ressalva", "pendentes", "cobertura", "arquivo", "publicado_em")))

spark.createDataFrame(LINHAS_PAINEL, """app STRING, nome STRING, dashboard_id STRING, pasta STRING, url STRING, estado STRING, etag STRING,
    hash_json STRING, objetos INT, convertidos INT, com_ressalva INT, pendentes INT, cobertura DOUBLE, arquivo STRING, publicado_em STRING""") \
    .withColumn("ts", F.current_timestamp()) \
    .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{C}.dash_painel")
spark.createDataFrame(LINHAS_OBJ, """app STRING, ordem INT, pasta STRING, objeto_id STRING, tipo_qlik STRING, titulo STRING, widget STRING,
    metric_view STRING, medidas ARRAY<STRING>, dimensoes ARRAY<STRING>, status STRING, teste STRING, observacao STRING""") \
    .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{C}.dash_objeto")
for t in ("dash_painel", "dash_objeto"):
    spark.sql(tags_sql("TABLE", f"{C}.{t}"))

# COMMAND ----------

# DBTITLE 1,Resultado
cor = {"convertido": "#2B8A3E", "convertido_com_ressalva": "#E8590C", "nao_convertido": "#C2255C", "falhou": "#C2255C"}
blocos = []
for r in RESULTADOS:
    p = next(x for x in LINHAS_PAINEL if x[0] == r["app"])
    linhas = "".join(
        f"<tr style='background:{'#F5F7F8' if i % 2 else '#FFFFFF'}'><td style='padding:8px 12px'>{html.escape(o['pasta'])}</td>"
        f"<td style='padding:8px 12px;font-weight:600'>{html.escape(o['titulo'] or o['objeto_id'])}</td><td style='padding:8px 12px'>{o['tipo_qlik']} → {o['widget'] or '–'}</td>"
        f"<td style='padding:8px 12px;color:{cor.get(o['status'], '#495057')};font-weight:700'>{o['status']}</td>"
        f"<td style='padding:8px 12px;font-size:12.5px'>{html.escape(o['observacao'] or '')}</td></tr>" for i, o in enumerate(r["objetos"]))
    link = f"<a href='{p[4]}' target='_blank'>abrir o rascunho</a>" if p[4] else "sem dashboard criado"
    blocos.append(f"""<h3 style="color:#1B3139;margin:18px 0 6px">{html.escape(r['nome'])} · {p[5]} · {link}</h3>
      <div style="color:#495057;margin-bottom:8px">{r['resumo']['convertidos']} convertidos, {r['resumo']['com_ressalva']} com ressalva,
      {r['resumo']['nao_convertidos'] + r['resumo']['falharam']} pendentes · cobertura {r['resumo']['cobertura']:.0%}</div>
      <table style="border-collapse:collapse;width:100%;font-size:13.5px;color:#495057"><tr style="background:#1B3139;color:#FFFFFF">
      <th style="padding:8px 12px;text-align:left">Pasta</th><th style="padding:8px 12px;text-align:left">Objeto</th><th style="padding:8px 12px;text-align:left">Qlik → AI/BI</th>
      <th style="padding:8px 12px;text-align:left">Situação</th><th style="padding:8px 12px;text-align:left">Observação</th></tr>{linhas}</table>""")
displayHTML(f"<div style=\"font-family:'DM Sans',Arial,sans-serif\">{''.join(blocos)}</div>")
_etapa.__exit__(None, None, None)
