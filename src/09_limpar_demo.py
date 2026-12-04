# Databricks notebook source
# MAGIC %md
# MAGIC ## Limpeza confirmada da demonstração
# MAGIC Por padrão, só apresenta o inventário. Não faz parte do fluxo 01–08.
# MAGIC A exclusão exige modo Demo, registro de procedência, plano inalterado e frase exata.

# COMMAND ----------
import json
from databricks.sdk import WorkspaceClient
import isolamento as iso
import ciclo_vida


def parametro(nome, padrao=""):
    try:
        return dbutils.widgets.get(nome) or padrao
    except Exception:
        return padrao


w = WorkspaceClient()
cat_inst, prefixo_inst = parametro("catalogo"), parametro("prefixo_schema")
iso.identificador(cat_inst, "Catálogo da instalação")
iso.identificador(prefixo_inst, "Prefixo da instalação")
config_bruta = parametro("configuracao_execucao")
if config_bruta:
    cfg = json.loads(config_bruta)
else:
    cfg = iso.ler_json_sdk(w.files, f"/Volumes/{cat_inst}/{prefixo_inst}_ctrl/arquivos/config/efetiva.json") or {}
a = iso.resolver_ambiente(cfg, cat_inst, prefixo_inst)
if a["modo"] != "demo":
    dbutils.notebook.exit("Limpeza não se aplica ao Ambiente de desenvolvimento. Nenhuma exclusão executada.")
plano = ciclo_vida.planejar(w, a, cat_inst, prefixo_inst)
# Não imprimir o registro interno; o inventário público contém todos os assets.
print(json.dumps({k: v for k, v in plano.items() if k != "registro"}, ensure_ascii=False, indent=2))
if parametro("acao_limpeza", "planejar") != "executar":
    dbutils.notebook.exit("Somente inventário. Nenhum asset foi excluído.")
solicitante = parametro("solicitante_limpeza").casefold()
if not solicitante or solicitante != plano.get("proprietario"):
    raise PermissionError("Somente o proprietário da demonstração pode confirmar sua limpeza.")
resultado = ciclo_vida.executar(w, a, cat_inst, prefixo_inst,
                              parametro("plano_limpeza"), parametro("confirmacao_limpeza"),
                              parametro("limpeza_confirmada").lower() == "true")
print(json.dumps(resultado, ensure_ascii=False, indent=2))
