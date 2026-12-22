"""POC sem dados no Databricks: os próprios QVDs viram tabelas na área do acelerador.

- Fluxo de dados: os QVDs de extração (gravados a partir do banco) viram o Bronze. A transformação
  reprocessa exatamente o que o Qlik leu, então a paridade com os QVDs finais é justa.
- Só dashboards: os QVDs que o app lê viram as tabelas do modelo (Gold).

Nunca escreve fora dos schemas do acelerador. O plano é puro (testado offline); a gravação usa Spark e pyqvd.
"""
import qlik_entrada as qe
import qlik_parser as qp


def planejar(analises, alvo, conv, bronze_fqn, catalogo, sch_gold, sch_silver):
    """Lista (arquivo_qvd, tabela_destino, motivo) do que será carregado."""
    produtor, consumidores = {}, {}
    for a in analises.values():
        for p in a["qvds_produzidos"]:
            produtor[p["qvd"]] = (a["script"], a["papel"], p)
    for a in analises.values():
        for q in a["qvds_lidos"]:
            if produtor.get(q, (None,))[0] != a["script"]:
                consumidores.setdefault(q, []).append(a["script"])
    itens = []
    if alvo == "bronze":
        for q, (script, papel, p) in sorted(produtor.items()):
            if papel != "extract" or not consumidores.get(q) or not p.get("versao_final", True):
                continue
            _, destino = qe.destino_qvd(q, papel, p, conv, bronze_fqn, catalogo, sch_gold, sch_silver)
            if destino:
                itens.append((p.get("qvd_fisico", q), destino, f"extraído por {script}, lido por {', '.join(sorted(consumidores[q]))}"))
    elif alvo == "gold":
        app_qvds = sorted({q for a in analises.values() if a["papel"] == "app" for q in a["qvds_lidos"]})
        for q in app_qvds:
            fisico = produtor.get(q, (None, None, {}))[2].get("qvd_fisico", q) if q in produtor else q
            itens.append((fisico, f"{catalogo}.{sch_gold}.{qp.snake(fisico[:-4])}", "lido pelo app"))
    else:
        raise ValueError(f"alvo desconhecido: {alvo}")
    destinos = [d for _, d, _ in itens]
    repetidos = sorted({d for d in destinos if destinos.count(d) > 1})
    if repetidos:
        raise ValueError(f"Mais de um QVD iria para a mesma tabela: {', '.join(repetidos)}. Renomeie ou separe as ondas.")
    return itens


def tipo_existente(spark, destino):
    cat, sch, tab = destino.split(".")
    linhas = spark.sql(f"SELECT table_type FROM {cat}.information_schema.tables WHERE table_schema = '{sch}' AND table_name = '{tab}'").collect()
    return linhas[0].table_type if linhas else None


def carregar(spark, itens, dir_qvd, tags_sql=None, ao_criar=None):
    """Grava cada QVD como tabela Delta (colunas normalizadas como no restante do acelerador)."""
    from pyqvd import QvdTable
    feitos = []
    for arquivo, destino, motivo in itens:
        tipo = tipo_existente(spark, destino)
        if tipo and tipo != "MANAGED":
            # objeto de pipeline (materialized view, streaming table) ou view: não é sobrescrito, é reaproveitado
            feitos.append((arquivo, destino, None, f"já existe como {tipo.lower()}; reaproveitado, não sobrescrito"))
            continue
        pdf = QvdTable.from_qvd(f"{dir_qvd}/{arquivo}").to_pandas()
        pdf.columns = [qp.nome_campo(c) for c in pdf.columns]
        for c in pdf.columns:
            if pdf[c].dtype == object or str(pdf[c].dtype).startswith("str"):
                pdf[c] = pdf[c].astype("string")
        df = spark.createDataFrame(pdf) if len(pdf) else spark.createDataFrame(pdf.astype("string"))
        df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(destino)
        if tags_sql:
            spark.sql(tags_sql("TABLE", destino))
        if ao_criar:
            ao_criar(destino)
        feitos.append((arquivo, destino, len(pdf), motivo))
    return feitos
