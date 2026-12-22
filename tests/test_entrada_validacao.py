"""Leitura e validação da entrada por escopo, carga de QVDs como tabelas e linhagem prevista. Offline."""
import json
import os
from pathlib import Path
import unittest

import test_isolamento as base  # noqa: F401  (registra os módulos compartilhados)
import sys

qe = sys.modules["qlik_entrada"]
qp = sys.modules["qlik_parser"]
import importlib.util
ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("qvd_carga", ROOT / "src/qvd_carga.py")
qc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(qc)
A = ROOT / "src/qlik_amostra"


def amostra(sem=()):
    scripts = {f[:-4]: (A / "scripts" / f).read_text(encoding="utf-8") for f in os.listdir(A / "scripts")}
    jsons = {f: (A / "apps" / f).read_text(encoding="utf-8") for f in os.listdir(A / "apps") if f not in sem}
    return scripts, jsons


def cabecalho(registros=10, campos=("A", "B")):
    xml = ("<?xml version='1.0' encoding='utf-8'?>\n<QvdTableHeader><TableName>T</TableName><NoOfRecords>%d</NoOfRecords><Fields>%s</Fields></QvdTableHeader>"
           % (registros, "".join(f"<QvdFieldHeader><FieldName>{c}</FieldName><NoOfSymbols>1</NoOfSymbols></QvdFieldHeader>" for c in campos)))
    return xml.encode("utf-8")


def qvd(completo=True, registros=10):
    h = cabecalho(registros)
    return {"bytes": len(h) + (5000 if completo else 2), "inicio": h + b"\r\n\x00" * 3}


def todos_qvds(completo=True):
    nomes = ["EXT_ContaMedicaItem.qvd", "EXT_Reembolso.qvd", "EXT_Procedimento.qvd", "EXT_Beneficiario.qvd", "EXT_Prestador.qvd",
             "EXT_Mensalidade.qvd", "FatoCustoAssistencial.qvd", "FatoSinistralidade.qvd", "DimProcedimento.qvd"]
    return {n: qvd(completo) for n in nomes}


CSV = ["inventario_qvds.csv", "hypercube_custo_competencia_guia.csv", "hypercube_sinistralidade_competencia.csv"]


class SituacaoQvd(unittest.TestCase):
    def test_distingue_cabecalho_de_qvd_completo(self):
        self.assertEqual(qe.situacao_qvd(qvd(True))[0], "completo")
        self.assertEqual(qe.situacao_qvd(qvd(False))[0], "cabecalho")
        self.assertEqual(qe.situacao_qvd({"bytes": 100, "inicio": b"nada de xml"})[0], "invalido")
        self.assertEqual(qe.situacao_qvd(None)[0], "ausente")


class Escopos(unittest.TestCase):
    def test_passos_por_escopo(self):
        self.assertEqual([p[:2] for p in qe.passos_permitidos("dados", "cliente", "existente")], ["01", "03", "04", "05", "06", "07", "08"])
        self.assertEqual([p[:2] for p in qe.passos_permitidos("completo", "cliente", "existente")], ["01", "03", "04", "05", "06", "07", "08", "09"])
        self.assertEqual([p[:2] for p in qe.passos_permitidos("dashboards", "cliente", "existente")], ["01", "04", "07", "08", "09"])
        self.assertEqual([p[:2] for p in qe.passos_permitidos("dashboards", "cliente", "qvd")], ["01", "02", "04", "07", "08", "09"])
        self.assertEqual([p[:2] for p in qe.passos_permitidos("completo", "cliente", "planejar")], ["01", "03", "04", "05"])
        self.assertEqual([p[:2] for p in qe.passos_permitidos("dashboards", "demo", "qvd")], ["01", "02", "04", "07", "08", "09"])

    def test_estrategia_invalida_para_o_escopo(self):
        s, j = amostra()
        with self.assertRaises(ValueError):
            qe.analisar(s, j, {}, CSV, "dashboards", "planejar", "cliente")

    def test_escopo_desconhecido_na_configuracao(self):
        with self.assertRaises(ValueError):
            qe.escopo_de({"ambiente": {"escopo": "tudo"}})
        self.assertEqual(qe.escopo_de({}), "completo")


class Validacao(unittest.TestCase):
    def test_amostra_completa_passa_em_todos_os_escopos(self):
        s, j = amostra()
        for esc in qe.ESCOPOS:
            for est in qe.ESTRATEGIAS[esc]:
                with self.subTest(esc=esc, est=est):
                    r = qe.analisar(s, j, todos_qvds(True), CSV, esc, est, "cliente")
                    self.assertTrue(r["ok"], r["bloqueios"])

    def test_dashboards_sem_pastas_explica_o_que_enviar(self):
        s, j = amostra(sem=("APP_PainelCustoAssistencial_pastas.json",))
        r = qe.analisar(s, j, todos_qvds(), CSV, "completo", "existente", "cliente")
        self.assertFalse(r["ok"])
        self.assertTrue(any("envie APP_PainelCustoAssistencial_pastas.json" in b for b in r["bloqueios"]))
        self.assertTrue(qe.analisar(s, j, todos_qvds(), CSV, "dados", "existente", "cliente")["ok"])

    def test_sem_medidas_bloqueia_dashboards_e_so_avisa_no_fluxo(self):
        s, j = amostra(sem=("APP_PainelCustoAssistencial_medidas.json",))
        self.assertFalse(qe.analisar(s, j, todos_qvds(), CSV, "dashboards", "qvd", "cliente")["ok"])
        r = qe.analisar(s, j, todos_qvds(), CSV, "dados", "existente", "cliente")
        self.assertTrue(r["ok"])
        self.assertTrue(any("_medidas.json" in a for a in r["avisos"]))

    def test_qvd_de_extracao_so_cabecalho_bloqueia_a_poc(self):
        s, j = amostra()
        qvds = todos_qvds(True)
        qvds["EXT_Reembolso.qvd"] = qvd(False)
        r = qe.analisar(s, j, qvds, CSV, "dados", "qvd", "cliente")
        self.assertFalse(r["ok"])
        self.assertTrue(any("EXT_Reembolso.qvd completo" in b for b in r["bloqueios"]))
        self.assertTrue(qe.analisar(s, j, qvds, CSV, "dados", "existente", "cliente")["ok"])

    def test_script_produtor_ausente_bloqueia_o_fluxo_mas_nao_o_so_dashboards(self):
        s, j = amostra()
        s.pop("TRF_Sinistralidade")
        r = qe.analisar(s, j, todos_qvds(), CSV, "dados", "existente", "cliente")
        self.assertTrue(any("FatoSinistralidade.qvd é lido por APP_PainelCustoAssistencial" in b for b in r["bloqueios"]))
        self.assertIn("FatoSinistralidade.qvd", r["faltando_produtor"])
        self.assertTrue(qe.analisar(s, j, todos_qvds(), CSV, "dashboards", "qvd", "cliente")["ok"])

    def test_so_dashboards_aceita_apenas_o_script_do_app(self):
        s, j = amostra()
        s = {"APP_PainelCustoAssistencial": s["APP_PainelCustoAssistencial"]}
        qvds = {n: qvd(True) for n in ("FatoCustoAssistencial.qvd", "FatoSinistralidade.qvd", "DimProcedimento.qvd")}
        r = qe.analisar(s, j, qvds, CSV, "dashboards", "qvd", "cliente")
        self.assertTrue(r["ok"], r["bloqueios"])
        self.assertIn("Dashboard AI/BI", r["mermaid"])

    def test_pastas_com_medida_mestra_inexistente_bloqueia(self):
        s, j = amostra()
        p = json.loads(j["APP_PainelCustoAssistencial_pastas.json"])
        p["pastas"][0]["objetos"][1]["medidas"] = [{"ref": "m99"}]
        j["APP_PainelCustoAssistencial_pastas.json"] = json.dumps(p)
        r = qe.analisar(s, j, todos_qvds(), CSV, "completo", "existente", "cliente")
        self.assertTrue(any("m99" in b for b in r["bloqueios"]))

    def test_json_do_app_sem_script_bloqueia(self):
        s, j = amostra()
        s.pop("APP_PainelCustoAssistencial")
        r = qe.analisar(s, j, todos_qvds(), CSV, "completo", "existente", "cliente")
        self.assertTrue(any("falta o script APP_PainelCustoAssistencial.qvs" in b for b in r["bloqueios"]))

    def test_inventario_obrigatorio_no_fluxo(self):
        s, j = amostra()
        r = qe.analisar(s, j, todos_qvds(), CSV[1:], "dados", "existente", "cliente")
        self.assertTrue(any("inventario" in b for b in r["bloqueios"]))
        self.assertTrue(qe.analisar(s, j, todos_qvds(), CSV[1:], "dashboards", "qvd", "cliente")["ok"])

    def test_demo_sem_arquivos_ainda_nao_bloqueia(self):
        r = qe.analisar({}, {}, {}, [], "completo", "existente", "demo")
        self.assertTrue(r["ok"])

    def test_cabecalho_invalido_bloqueia(self):
        s, j = amostra()
        qvds = todos_qvds()
        qvds["DimProcedimento.qvd"] = {"bytes": 50, "inicio": b"PK\x03\x04zip"}
        self.assertFalse(qe.analisar(s, j, qvds, CSV, "dados", "existente", "cliente")["ok"])


class Linhagem(unittest.TestCase):
    def test_grafo_previsto_inclui_origem_qvds_app_e_dashboard(self):
        s, j = amostra()
        r = qe.analisar(s, j, todos_qvds(), CSV, "completo", "existente", "cliente")
        g = r["mermaid"]
        self.assertIn('[("ERP.TB_CONTA_MEDICA_ITEM")]', g)
        self.assertIn('{{"APP_PainelCustoAssistencial"}}', g)
        self.assertIn("Dashboard AI/BI: Painel de Custo Assistencial (3 páginas)", g)
        self.assertNotIn("Dashboard", qe.analisar(s, j, todos_qvds(), CSV, "dados", "existente", "cliente")["mermaid"])

    def test_destinos_seguem_a_regra_do_passo_04(self):
        s, j = amostra()
        nomes = {"bronze": "cat.p_bronze", "catalogo": "cat", "gold": "p_gold", "silver": "p_silver"}
        r = qe.analisar(s, j, todos_qvds(), CSV, "dados", "existente", "cliente", None, nomes)
        d = {q["qvd"]: q["destino"] for q in r["qvds"]}
        self.assertEqual(d["EXT_ContaMedicaItem.qvd"], "cat.p_bronze.bronze_erp_conta_medica_item")
        self.assertEqual(d["FatoCustoAssistencial.qvd"], "cat.p_gold.fato_custo_assistencial")


class ModeloExistente(unittest.TestCase):
    def test_tabelas_e_campos_do_modelo(self):
        _, j = amostra()
        campos = qe.campos_das_medidas(json.loads(j["APP_PainelCustoAssistencial_medidas.json"]))
        self.assertIn("VL_LIBERADO", campos)
        self.assertNotIn("Tipo Guia", campos)          # Set Analysis é filtro
        tabelas = {"fato_custo_assistencial": ["vl_liberado", "vl_apresentado", "vl_glosa", "cd_beneficiario", "fl_cooperado"],
                   "fato_sinistralidade": ["vl_custo", "vl_receita"]}
        req = qe.validar_modelo_existente(["FatoCustoAssistencial.qvd", "FatoSinistralidade.qvd", "DimProcedimento.qvd"], tabelas, campos)
        falhas = [r for r in req if not r["ok"]]
        self.assertEqual([r["item"] for r in falhas], ["DimProcedimento.qvd"])
        tabelas["dim_procedimento"] = ["cd_procedimento"]
        self.assertTrue(all(r["ok"] for r in qe.validar_modelo_existente(["DimProcedimento.qvd"], tabelas, campos)))


class CargaQvd(unittest.TestCase):
    def analises(self, so_app=False):
        s, _ = amostra()
        if so_app:
            s = {"APP_PainelCustoAssistencial": s["APP_PainelCustoAssistencial"]}
        a = {n: qp.parse_script(n, t) for n, t in s.items()}
        return qp.vincular_versoes(a, {})[0]

    def test_bronze_a_partir_dos_qvds_de_extracao(self):
        itens = qc.planejar(self.analises(), "bronze", {}, "cat.p_bronze", "cat", "p_gold", "p_silver")
        destinos = {a: d for a, d, _ in itens}
        self.assertEqual(len(itens), 6)
        self.assertEqual(destinos["EXT_ContaMedicaItem.qvd"], "cat.p_bronze.bronze_erp_conta_medica_item")
        self.assertTrue(all(d.startswith("cat.p_bronze.") for d in destinos.values()))

    def test_modelo_a_partir_dos_qvds_do_app(self):
        itens = qc.planejar(self.analises(so_app=True), "gold", {}, "cat.p_bronze", "cat", "p_gold", "p_silver")
        self.assertEqual(sorted(d for _, d, _ in itens), ["cat.p_gold.dim_procedimento", "cat.p_gold.fato_custo_assistencial", "cat.p_gold.fato_sinistralidade"])

    def test_alvo_invalido(self):
        with self.assertRaises(ValueError):
            qc.planejar(self.analises(), "silver", {}, "b", "c", "g", "s")


class ExecutarPorEscopo(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base.ApiIsolada.setUpClass.__func__(cls)

    def setUp(self):
        base.ApiIsolada.setUp(self)

    def executar(self, **amb):
        self.cfg["ambiente"].update(amb)
        a = self.mod.ambiente_ativo(self.cfg)
        self.files.dados[a["entrada"] + "/scripts/APP_X.qvs"] = b"LOAD 1 AS x AUTOGENERATE 1;"
        r = self.client.post("/api/entrada/conferir", json={}).json()
        return self.client.post("/api/executar", json={"confirmado": True, "conferencia_id": r["conferencia_id"]})

    def test_desenvolvimento_com_qvds_inclui_o_02(self):
        r = self.executar(escopo="dashboards", estrategia_ingestao="qvd", schema_bronze=None)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertIn("02_simular_ambiente_qlik", self.sdk.jobs.run_now.call_args.kwargs["only"])

    def test_desenvolvimento_com_tabelas_existentes_exclui_o_02(self):
        r = self.executar(escopo="completo", estrategia_ingestao="existente")
        self.assertEqual(r.status_code, 200, r.text)
        only = self.sdk.jobs.run_now.call_args.kwargs["only"]
        self.assertNotIn("02_simular_ambiente_qlik", only)
        self.assertIn("09_dashboards_aibi", only)

    def test_so_dashboards_com_modelo_existente_exige_schema_do_modelo(self):
        r = self.executar(escopo="dashboards", estrategia_ingestao="existente", schema_bronze=None, schema_modelo=None)
        self.assertEqual(r.status_code, 409)
        self.assertIn("modelo", r.json()["erro"])
        r = self.executar(escopo="dashboards", estrategia_ingestao="existente", schema_modelo="modelos.vendas")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual([p[:2] for p in self.sdk.jobs.run_now.call_args.kwargs["only"]], ["01", "04", "07", "08", "09"])

    def test_fluxo_de_dados_nao_roda_o_09(self):
        r = self.executar(escopo="dados", estrategia_ingestao="existente")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertNotIn("09_dashboards_aibi", self.sdk.jobs.run_now.call_args.kwargs["only"])


class Notebooks(unittest.TestCase):
    def test_passos_respeitam_o_escopo(self):
        for n in ("03_inventario_triagem", "04_linhagem", "05_conversao_ia", "06_publicar", "07_semantica_seguranca", "08_paridade", "09_dashboards_aibi"):
            with self.subTest(n=n):
                self.assertIn(f'sair_se_fora_do_escopo("{n}")', (ROOT / f"src/{n}.py").read_text(encoding="utf-8"))

    def test_07_le_o_modelo_de_gold_fonte_e_cria_mv_no_gold_do_acelerador(self):
        c = (ROOT / "src/07_semantica_seguranca.py").read_text(encoding="utf-8")
        self.assertIn("GOLD_FONTE.split", c)
        self.assertIn('nome = f"{CATALOG}.{SCH_GOLD}.{mv[\'nome\']}"', c)

    def test_02_carrega_qvds_so_na_area_do_acelerador(self):
        c = (ROOT / "src/02_simular_ambiente_qlik.py").read_text(encoding="utf-8")
        self.assertIn("qvd_carga.planejar(_analises, alvo, CONV, BRONZE_FQN, CATALOG, SCH_GOLD, SCH_SILVER)", c)
        setup = (ROOT / "src/00_setup.py").read_text(encoding="utf-8")
        self.assertIn('if MODO == "cliente" and AMB.get("schema_bronze"):', setup)   # schema externo só em "existente"


if __name__ == "__main__":
    unittest.main()


class EstadosDeControle(unittest.TestCase):
    def test_todo_estado_usado_nos_notebooks_existe(self):
        import re
        ctrl = (ROOT / "src/acel_ctrl.py").read_text(encoding="utf-8")
        estados = set(re.findall(r'"(\w+)"', ctrl[ctrl.index("ESTADOS = ["):ctrl.index("]", ctrl.index("ESTADOS = ["))]))
        for f in sorted((ROOT / "src").glob("0*.py")):
            for e in re.findall(r'CTRL\.estado\([^,]+,[^,]+,\s*"(\w+)"', f.read_text(encoding="utf-8")):
                with self.subTest(arquivo=f.name, estado=e):
                    self.assertIn(e, estados)

    def test_06_para_se_tabela_comum_ocupar_o_nome_do_pipeline(self):
        c = (ROOT / "src/06_publicar.py").read_text(encoding="utf-8")
        self.assertIn('qvd_carga.tipo_existente(spark, _fqn) == "MANAGED"', c)
        self.assertLess(c.index("_conflitos"), c.index("DBTITLE 1,Gerar o bundle"))

    def test_08_sem_conversao_vai_direto_para_n4(self):
        c = (ROOT / "src/08_paridade.py").read_text(encoding="utf-8")
        self.assertIn('alvos = [] if not spark.catalog.tableExists(f"{C}.conv_objeto")', c)
