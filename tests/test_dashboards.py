"""Passo 09: pastas do Qlik para dashboards AI/BI. Offline, sem SDK real, Spark ou modelo."""
import ast
import copy
import json
from pathlib import Path
import unittest

import yaml

import test_isolamento as base
from test_isolamento import qdash as qd

ROOT = Path(__file__).resolve().parents[1]
AMOSTRA = ROOT / "src/qlik_amostra/apps"


def amostra():
    pastas = json.loads((AMOSTRA / "APP_PainelCustoAssistencial_pastas.json").read_text(encoding="utf-8"))
    medidas = json.loads((AMOSTRA / "APP_PainelCustoAssistencial_medidas.json").read_text(encoding="utf-8"))
    return pastas, medidas


def sem_medida(medidas, sem_teste=(), ressalva=()):
    linhas = []
    for m in medidas["medidas_mestras"]:
        mv = "mv_sinistralidade" if m["qId"] in ("m09", "m10") else "mv_custo_assistencial"
        linhas.append({"app": medidas["app"], "qId": m["qId"], "titulo": m["title"], "metric_view": mv,
                       "medida": qd.nome_campo(m["title"]), "status": "convertida_com_ressalva" if m["qId"] in ressalva else "convertida",
                       "teste": "falhou" if m["qId"] in sem_teste else "ok"})
    return linhas


COLUNAS = {"mv_custo_assistencial": ["competencia", "tipo_guia", "origem", "custo_assistencial"], "mv_sinistralidade": ["competencia"]}


def converter(pastas=None, medidas=None, sem=None, colunas=None, **op):
    p, m = amostra()
    pastas, medidas = pastas or p, medidas or m
    c = qd.Conversor(pastas, medidas, sem if sem is not None else sem_medida(medidas), colunas or COLUNAS,
                     "dados_reais", "qlik_dev_gold", ["competencia", "dt_competencia"], op)
    painel, objetos = c.converter()
    return c, painel, {o["objeto_id"]: o for o in objetos}


class ConversaoDaAmostra(unittest.TestCase):
    def test_amostra_vira_um_dashboard_com_uma_pagina_por_pasta(self):
        c, painel, objs = converter()
        self.assertEqual([p["displayName"] for p in painel["pages"]], ["Visão geral", "Sinistralidade", "Detalhe"])
        self.assertEqual(qd.validar_estrutura(painel), [])
        self.assertEqual(c.nome_exibicao(), "[Qlik] Painel de Custo Assistencial")
        r = qd.resumo(list(objs.values()))
        self.assertEqual((r["objetos"], r["nao_convertidos"]), (16, 2))
        self.assertEqual({objs["x01"]["status"], objs["x02"]["status"]}, {"nao_convertido"})

    def _mapa(self, dims):
        pastas, medidas = amostra()
        pastas = copy.deepcopy(pastas)
        for pg in pastas["pastas"]:
            for o in pg["objetos"]:
                if o["id"] == "x02":
                    o["dimensoes"] = dims
                    o.pop("localizacao", None)
        cols = copy.deepcopy(COLUNAS)
        cols["mv_custo_assistencial"] = cols["mv_custo_assistencial"] + [qd.nome_campo(d) for d in dims]
        _, painel, objs = converter(pastas, medidas, colunas=cols)
        self.assertEqual(qd.validar_estrutura(painel), [])
        w = next(i["widget"] for pg in painel["pages"] for i in pg["layout"] if i["widget"]["name"].endswith("x02"))
        return w, objs["x02"]

    def test_mapa_por_uf_em_sigla_vira_choropleth_do_brasil_por_iso(self):
        w, reg = self._mapa(["SG_UF"])
        enc = w["spec"]["encodings"]
        self.assertEqual((w["spec"]["widgetType"], w["spec"]["version"]), ("choropleth-map", 1))
        self.assertEqual(enc["region"]["admin0"]["value"], "Brazil")
        self.assertEqual(enc["region"]["admin1"]["geographicRole"], "admin1-iso")
        self.assertIn("CONCAT('BR-'", w["queries"][0]["query"]["fields"][0]["expression"])
        self.assertEqual((reg["widget"], reg["status"]), ("choropleth-map", "convertido_com_ressalva"))

    def test_mapa_por_nome_do_estado_usa_admin1_name(self):
        w, reg = self._mapa(["NM_ESTADO"])
        self.assertEqual(w["spec"]["encodings"]["region"]["admin1"]["geographicRole"], "admin1-name")
        self.assertEqual(reg["status"], "convertido")

    def test_mapa_com_latitude_e_longitude_vira_symbol_map(self):
        w, reg = self._mapa(["NR_LATITUDE", "NR_LONGITUDE"])
        self.assertEqual((w["spec"]["widgetType"], w["spec"]["version"]), ("symbol-map", 2))
        coord = w["spec"]["encodings"]["coordinates"]
        self.assertEqual((coord["latitude"]["fieldName"], coord["longitude"]["fieldName"]), ("nr_latitude", "nr_longitude"))
        self.assertEqual(reg["dimensoes"], ["nr_latitude", "nr_longitude"])

    def test_mapa_da_amostra_usa_a_localizacao_da_camada_de_pontos(self):
        cols = copy.deepcopy(COLUNAS)
        cols["mv_custo_assistencial"] += ["cd_regional", "nr_latitude", "nr_longitude"]
        _, painel, objs = converter(colunas=cols)
        self.assertEqual(qd.validar_estrutura(painel), [])
        self.assertEqual((objs["x02"]["widget"], objs["x02"]["status"]), ("symbol-map", "convertido"))
        self.assertEqual(qd.resumo(list(objs.values()))["nao_convertidos"], 1)

    def test_mapa_com_localizacao_fora_da_metric_view_cai_para_barras(self):
        cols = copy.deepcopy(COLUNAS)
        cols["mv_custo_assistencial"] += ["cd_regional"]
        _, painel, objs = converter(colunas=cols)
        self.assertEqual(objs["x02"]["widget"], "bar")
        self.assertIn("nr_latitude", objs["x02"]["observacao"])

    def test_mapa_sem_campo_geografico_vira_barras_com_ressalva(self):
        w, reg = self._mapa(["CD_REGIONAL"])
        self.assertEqual(w["spec"]["widgetType"], "bar")
        self.assertEqual(reg["status"], "convertido_com_ressalva")
        self.assertIn("não é campo geográfico", reg["observacao"])

    def test_widgets_usam_a_versao_certa_e_so_metric_views(self):
        _, painel, objs = converter()
        versoes = {"counter": 2, "table": 2, "bar": 3, "line": 3, "pie": 3, "pivot": 3,
                   "filter-multi-select": 2, "filter-date-range-picker": 2}
        tipos = set()
        for pg in painel["pages"]:
            for item in pg["layout"]:
                spec = item["widget"].get("spec")
                if spec:
                    tipos.add(spec["widgetType"])
                    self.assertEqual(spec["version"], versoes[spec["widgetType"]], item["widget"]["name"])
        self.assertTrue({"counter", "line", "bar", "pie", "table", "pivot", "filter-date-range-picker", "filter-multi-select"} <= tipos)
        self.assertEqual(sorted(d["asset_name"] for d in painel["datasets"]),
                         ["dados_reais.qlik_dev_gold.mv_custo_assistencial", "dados_reais.qlik_dev_gold.mv_sinistralidade"])
        self.assertEqual(objs["k02"]["consulta_teste"],
                         "SELECT MEASURE(`glosa`) AS `glosa` FROM dados_reais.qlik_dev_gold.mv_custo_assistencial LIMIT 5")

    def test_medidas_usam_measure_e_formato_coerente(self):
        _, painel, _ = converter()
        widgets = {i["widget"]["name"]: i["widget"] for pg in painel["pages"] for i in pg["layout"]}
        k01, k02, k03 = widgets["s01-k01"], widgets["s01-k02"], widgets["s01-k03"]
        self.assertEqual(k01["queries"][0]["query"]["fields"], [{"name": "custo_assistencial", "expression": "MEASURE(`custo_assistencial`)"}])
        self.assertEqual(k01["spec"]["encodings"]["value"]["format"]["type"], "number-currency")
        self.assertEqual(k01["spec"]["encodings"]["value"]["format"]["currencyCode"], "BRL")
        self.assertEqual(k02["spec"]["encodings"]["value"]["format"]["type"], "number-percent")
        self.assertEqual(k03["spec"]["encodings"]["value"]["format"]["type"], "number-plain")
        self.assertNotIn("color", k01["spec"]["encodings"]["value"])
        self.assertEqual(widgets["s02-k05"]["spec"]["encodings"]["value"]["format"]["type"], "number-percent")

    def test_filter_pane_liga_os_filtros_aos_datasets_da_pasta(self):
        _, painel, objs = converter()
        widgets = {i["widget"]["name"]: i["widget"] for i in painel["pages"][0]["layout"]}
        comp = widgets["s01-f01-competencia"]
        self.assertEqual(comp["spec"]["widgetType"], "filter-date-range-picker")
        self.assertEqual({q["query"]["datasetName"] for q in comp["queries"]}, {"ds_mv_custo_assistencial"})
        self.assertEqual(widgets["s01-f01-tipo-guia"]["spec"]["widgetType"], "filter-multi-select")
        self.assertEqual(objs["f01"]["dimensoes"], ["competencia", "tipo_guia"])

    def test_medida_inline_sem_mestra_fica_registrada_como_ressalva(self):
        _, _, objs = converter()
        t01 = objs["t01"]
        self.assertEqual(t01["status"], "convertido_com_ressalva")
        self.assertIn("Sum(VL_GLOSA)", t01["observacao"])
        self.assertEqual(t01["medidas"], ["custo_assistencial", "valor_apresentado", "glosa"])

    def test_medida_inline_igual_a_mestra_reaproveita_a_metric_view(self):
        pastas, medidas = amostra()
        pastas = copy.deepcopy(pastas)
        pastas["pastas"][0]["objetos"][1]["medidas"] = [{"expressao": "sum( VL_LIBERADO )"}]
        _, _, objs = converter(pastas)
        self.assertEqual((objs["k01"]["status"], objs["k01"]["medidas"]), ("convertido", ["custo_assistencial"]))

    def test_texto_com_expressao_qlik_fica_com_ressalva(self):
        _, _, objs = converter()
        self.assertEqual(objs["x03"]["status"], "convertido_com_ressalva")


class Pendencias(unittest.TestCase):
    def test_medida_sem_metric_view_testada_nao_entra_no_dashboard(self):
        _, medidas = amostra()
        c, painel, objs = converter(sem=sem_medida(medidas, sem_teste={"m09"}))
        self.assertEqual(objs["k05"]["status"], "nao_convertido")
        self.assertIn("sem metric view testada", objs["k05"]["observacao"])
        nomes = [i["widget"]["name"] for i in painel["pages"][1]["layout"]]
        self.assertIn("s02-k05-pendente", nomes)
        self.assertNotIn("s02-k05", nomes)

    def test_ressalva_do_passo_07_aparece_no_objeto(self):
        pastas, medidas = amostra()
        _, _, objs = converter(sem=sem_medida(medidas, ressalva={"m01"}))
        self.assertEqual(objs["k01"]["status"], "convertido_com_ressalva")

    def test_dimensao_ausente_na_metric_view_vira_pendencia_sem_inventar_coluna(self):
        _, _, objs = converter(colunas={"mv_custo_assistencial": ["competencia"], "mv_sinistralidade": ["competencia"]})
        self.assertEqual(objs["g02"]["status"], "nao_convertido")
        self.assertIn("tipo_guia", objs["g02"]["observacao"])

    def test_consulta_que_falha_no_workspace_bloqueia_o_widget(self):
        _, painel, objs = converter(bloqueados={("Visão geral", "g01"): "consulta na metric view falhou: erro X"})
        self.assertEqual(objs["g01"]["status"], "falhou")
        nomes = [i["widget"]["name"] for i in painel["pages"][0]["layout"]]
        self.assertIn("s01-g01-pendente", nomes)
        self.assertEqual(qd.validar_estrutura(painel), [])

    def test_sem_marcar_pendencias_a_pagina_fica_so_com_o_convertido(self):
        _, painel, _ = converter(marcar_pendencias=False)
        self.assertFalse(any(i["widget"]["name"].endswith("-pendente") for pg in painel["pages"] for i in pg["layout"]))

    def test_export_invalido_e_recusado(self):
        for ruim in ({}, {"app": "X", "pastas": []}, {"app": "X", "pastas": [{"titulo": "A", "objetos": [{"titulo": "sem tipo"}]}]},
                     {"app": "X", "pastas": [{"titulo": "A", "objetos": [{"id": "1", "tipo": "kpi"}, {"id": "1", "tipo": "kpi"}]}]}):
            with self.subTest(ruim=ruim), self.assertRaises(qd.FormatoPastasError):
                qd.carregar_pastas(ruim)


class Layout(unittest.TestCase):
    def test_posicoes_cabem_na_grade_e_nao_se_sobrepoem(self):
        _, painel, _ = converter()
        for pg in painel["pages"]:
            for i in pg["layout"]:
                p = i["position"]
                self.assertTrue(0 <= p["x"] and p["x"] + p["width"] <= 12, p)
        self.assertEqual(qd.validar_estrutura(painel), [])

    def test_objetos_sem_posicao_vao_para_o_fim_lado_a_lado(self):
        pastas, _ = amostra()
        pastas = copy.deepcopy(pastas)
        for o in pastas["pastas"][0]["objetos"]:
            o.pop("posicao")
        _, painel, _ = converter(pastas)
        self.assertEqual(qd.validar_estrutura(painel), [])

    def test_validacao_detecta_campo_sem_query(self):
        _, painel, _ = converter()
        ruim = copy.deepcopy(painel)
        w = next(i["widget"] for i in ruim["pages"][0]["layout"] if i["widget"]["name"] == "s01-g02")
        w["queries"][0]["query"]["fields"] = []
        self.assertTrue(any("sem campo correspondente" in e for e in qd.validar_estrutura(ruim)))


class AjusteVisual(unittest.TestCase):
    def test_mudanca_so_visual_passa(self):
        _, painel, _ = converter()
        novo = copy.deepcopy(painel)
        novo["uiSettings"]["theme"]["visualizationColors"] = ["#009845", "#FFB300", "#1A1A1A"]
        novo["uiSettings"]["theme"]["fontFamily"] = "Inter"
        w = next(i for i in novo["pages"][0]["layout"] if i["widget"]["name"] == "s01-g02")
        w["widget"]["spec"]["frame"]["description"] = "Subtítulo do Qlik"
        w["widget"]["spec"]["encodings"]["y"]["format"] = {"type": "number-currency", "currencyCode": "BRL"}
        self.assertEqual(qd.so_visual(painel, novo), [])

    def test_mudanca_de_consulta_tipo_ou_cor_no_counter_e_recusada(self):
        _, painel, _ = converter()
        casos = {
            "consultas alteradas": lambda w: w["s01-g02"]["queries"][0]["query"]["fields"].append({"name": "x", "expression": "`x`"}),
            "tipo ou versão": lambda w: w["s01-g02"]["spec"].update(widgetType="line"),
            "campos das encodings": lambda w: w["s01-g02"]["spec"]["encodings"]["x"].update(fieldName="origem"),
            "counter não aceita cor": lambda w: w["s01-k01"]["spec"]["encodings"]["value"].update(color={"hex": "#FF0000"}),
        }
        for esperado, mexer in casos.items():
            novo = copy.deepcopy(painel)
            mexer({i["widget"]["name"]: i["widget"] for i in novo["pages"][0]["layout"]})
            with self.subTest(esperado):
                self.assertTrue(any(esperado in e for e in qd.so_visual(painel, novo)), qd.so_visual(painel, novo))

    def test_remover_widget_ou_mexer_em_dataset_e_recusado(self):
        _, painel, _ = converter()
        novo = copy.deepcopy(painel)
        novo["pages"][0]["layout"].pop()
        novo["datasets"][0]["asset_name"] = "outro.schema.mv"
        erros = qd.so_visual(painel, novo)
        self.assertTrue(any("datasets alterados" in e for e in erros))
        self.assertTrue(any("widgets diferentes" in e for e in erros))

    def test_prompt_documentado_lista_o_que_nao_pode_mudar(self):
        texto = (ROOT / "docs/prompt-identidade-visual-qlik.md").read_text(encoding="utf-8")
        for trecho in ("O QUE VOCÊ NÃO PODE ALTERAR", "conditionalColors", "palettes.data", "qlik_dashboard.py conferir"):
            self.assertIn(trecho, texto)


class Integracao(unittest.TestCase):
    def test_job_tem_passo_09_depois_da_paridade_e_warehouse(self):
        j = yaml.safe_load((ROOT / "resources/acelerador.job.yml").read_text())["resources"]["jobs"]["acelerador_fluxo"]
        t = next(x for x in j["tasks"] if x["task_key"] == "09_dashboards_aibi")
        self.assertEqual(t["depends_on"], [{"task_key": "08_paridade"}])
        self.assertIn("warehouse_id", {p["name"] for p in j["parameters"]})
        self.assertTrue((ROOT / "src/09_dashboards_aibi.py").exists())
        self.assertFalse((ROOT / "src/09_limpar_demo.py").exists())

    def test_instalador_por_notebook_e_app_listam_o_passo_09(self):
        self.assertIn('"09_dashboards_aibi"', (ROOT / "instalar/Instalar_pelo_workspace.py").read_text())
        self.assertIn('"warehouse_id": WAREHOUSE_ID', (ROOT / "instalar/Instalar_pelo_workspace.py").read_text())

    def test_notebook_09_nao_sobrescreve_edicao_manual_nem_publica_por_padrao(self):
        codigo = (ROOT / "src/09_dashboards_aibi.py").read_text()
        ast.parse(codigo)
        self.assertIn("preservado_edicao_manual", codigo)
        self.assertIn('atual.display_name != ant["nome"]', codigo)   # renomear não muda o etag
        self.assertIn("embed_credentials=False", codigo)
        cfg = yaml.safe_load((ROOT / "src/config/acelerador.yml").read_text())
        self.assertIs(cfg["dashboards"]["publicar"], False)

    def test_pastas_da_amostra_sao_arquivo_reservado_da_demo(self):
        self.assertIn("APP_PainelCustoAssistencial_pastas.json", base.iso.SINAIS_DEMO)


class ApiDashboards(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base.ApiIsolada.setUpClass.__func__(cls)

    def setUp(self):
        base.ApiIsolada.setUp(self)
        from unittest.mock import patch
        p = patch.object(self.mod, "contexto_dados", return_value=("dados.qlik_dev_ctrl", "dados", "/Volumes/dados/qlik_dev_ctrl/arquivos"))
        p.start()
        self.addCleanup(p.stop)

    def test_upload_classifica_pastas_em_apps(self):
        self.assertEqual(self.mod._destino("APP_X_pastas.json"), "apps")
        self.assertIsNone(self.mod._destino("APP_X.json"))

    def test_passo_09_faz_parte_do_fluxo_do_app(self):
        self.assertEqual(self.mod.PASSOS[-1], "09_dashboards_aibi")

    def test_api_devolve_links_do_rascunho_e_do_publicado(self):
        linhas = {"paineis": [{"app": "A", "dashboard_id": "d1", "publicado_em": "2026-12-21T10:00:00Z"},
                              {"app": "B", "dashboard_id": None}], "objetos": []}
        from unittest.mock import patch
        self.sdk.config.host = "https://workspace-teste.invalid"
        with patch.object(self.mod, "paralelo", return_value=linhas), patch.object(self.mod, "workspace_id", return_value="99"):
            r = self.client.get("/api/dashboards")
        self.assertEqual(r.status_code, 200, r.text)
        p = r.json()["paineis"]
        self.assertEqual(p[0]["url"], "https://workspace-teste.invalid/sql/dashboardsv3/d1?o=99")
        self.assertTrue(p[0]["url_publicado"].endswith("/sql/dashboardsv3/d1/published?o=99"))
        self.assertNotIn("url", p[1])

    def test_download_sem_dashboards_devolve_404(self):
        from unittest.mock import patch
        with patch.object(self.mod, "_listar", return_value=[]):
            r = self.client.get("/api/download/dashboards")
        self.assertEqual(r.status_code, 404)


if __name__ == "__main__":
    unittest.main()


class Regressoes(unittest.TestCase):
    def test_07_ignora_tabelas_internas_do_pipeline_ao_listar_o_gold(self):
        codigo = (ROOT / "src/07_semantica_seguranca.py").read_text(encoding="utf-8")
        self.assertIn("left(table_name, 10) <> 'event_log_'", codigo)

    def test_09_nao_cria_dashboard_so_de_pendencias(self):
        codigo = (ROOT / "src/09_dashboards_aibi.py").read_text(encoding="utf-8")
        self.assertIn("dashboard não criado", codigo)

    def test_02_registra_comprovante_depois_de_regravar_a_entrada(self):
        codigo = (ROOT / "src/02_simular_ambiente_qlik.py").read_text(encoding="utf-8")
        i_hc, i_comp = codigo.index("hypercube_sinistralidade_competencia.csv"), codigo.index('config/conferencias/{EXECUCAO_ID}.json", "w"')
        self.assertLess(i_hc, i_comp)
