"""Regressão offline: nenhum SDK real, Spark, dado de cliente ou modelo é chamado.
Executar: python -m unittest discover -s tests -v
"""
import ast
import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import zipfile

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("isolamento", ROOT / "src/isolamento.py")
iso = importlib.util.module_from_spec(spec)
sys.modules["isolamento"] = iso
spec.loader.exec_module(iso)
spec_ciclo = importlib.util.spec_from_file_location("ciclo_vida", ROOT / "src/ciclo_vida.py")
ciclo = importlib.util.module_from_spec(spec_ciclo)
sys.modules["ciclo_vida"] = ciclo
spec_ciclo.loader.exec_module(ciclo)
spec_dash = importlib.util.spec_from_file_location("qlik_dashboard", ROOT / "src/qlik_dashboard.py")
qdash = importlib.util.module_from_spec(spec_dash)
sys.modules["qlik_dashboard"] = qdash
spec_dash.loader.exec_module(qdash)
for _nome in ("qlik_parser", "qlik_entrada"):
    if _nome not in sys.modules:
        _spec = importlib.util.spec_from_file_location(_nome, ROOT / f"src/{_nome}.py")
        _mod = importlib.util.module_from_spec(_spec)
        sys.modules[_nome] = _mod
        _spec.loader.exec_module(_mod)


def config(modo="cliente"):
    return {"ambiente": {"modo": modo, "onda": "pa_1", "schema_bronze": "dados_reais.erp"},
            "isolamento": {"catalogo_cliente": "dados_reais", "catalogo_demo": "dados_demo"}, "entrada": {}}


class IsolamentoPuro(unittest.TestCase):
    def ambiente(self, cfg=None):
        return iso.resolver_ambiente(cfg if cfg is not None else config(), "controle", "qlik")

    def test_modo_cliente_seguro_por_padrao(self):
        a = self.ambiente({})
        self.assertEqual(a["modo"], "cliente")
        self.assertEqual(a["catalogo"], "controle")
        self.assertTrue(a["entrada"].endswith("/entrada/cliente"))

    def test_catalogos_pastas_e_bronze_separados(self):
        cliente, demo = self.ambiente(), self.ambiente(config("demo"))
        self.assertNotEqual(cliente["catalogo"], demo["catalogo"])
        self.assertNotEqual(cliente["entrada"], demo["entrada"])
        self.assertEqual(cliente["bronze"], "dados_reais.erp")
        self.assertEqual(demo["bronze"], "dados_demo.qlik_bronze")

    def test_demo_exige_catalogo_explicito(self):
        with self.assertRaisesRegex(ValueError, "exclusivo"):
            self.ambiente({"ambiente": {"modo": "demo"}})

    def test_catalogos_iguais_inclusive_case_sao_bloqueados(self):
        for nome in ("dados_reais", "DADOS_REAIS"):
            cfg = config(); cfg["isolamento"]["catalogo_demo"] = nome
            with self.subTest(nome=nome), self.assertRaisesRegex(ValueError, "diferentes"):
                self.ambiente(cfg)

    def test_entrada_de_outro_catalogo_bloqueada(self):
        cfg = config(); cfg["isolamento"]["volume_cliente"] = "/Volumes/dados_demo/qlik/arquivos/cliente"
        with self.assertRaisesRegex(ValueError, "catálogo dados_reais"):
            self.ambiente(cfg)

    def test_bronze_cliente_na_demo_bloqueado(self):
        cfg = config(); cfg["ambiente"]["schema_bronze"] = "dados_demo.erp"
        with self.assertRaisesRegex(ValueError, "origens"):
            self.ambiente(cfg)

    def test_caminhos_nao_canonicos_e_subpastas_repetidas(self):
        for caminho in ("/Volumes/a/b/c/../x", "/Volumes/a/b/c//x", "dbfs:/Volumes/a/b/c", "/Volumes/a/b"):
            with self.subTest(caminho=caminho), self.assertRaises(ValueError):
                iso.caminho_volume(caminho)
        cfg = config(); cfg["entrada"] = {"pasta_apps": "scripts"}
        with self.assertRaisesRegex(ValueError, "diferente"):
            self.ambiente(cfg)

    def test_mistura_demo_cliente_bloqueia_sem_alterar_arquivos(self):
        a = self.ambiente()
        arquivos = [{"caminho": "scripts/APP_PA.qvs", "bytes": 8, "modificado": 1},
                    {"caminho": "apps/APP_PainelCustoAssistencial_medidas.json", "bytes": 9, "modificado": 2}]
        antes = copy.deepcopy(arquivos)
        r = iso.conferir(a, arquivos)
        self.assertFalse(r["ok"])
        self.assertEqual(arquivos, antes)
        self.assertIn("APP_PainelCustoAssistencial_medidas.json", r["sinais_demo"])

    def test_demo_nao_adota_pasta_preenchida_sem_procedencia(self):
        a = self.ambiente(config("demo"))
        r = iso.conferir(a, [{"caminho": "scripts/TRF_CustoAssistencial.qvs", "bytes": 8}])
        self.assertFalse(r["ok"])
        self.assertTrue(any("origem" in s for s in r["bloqueios"]))

    def test_demo_recusa_arquivo_cliente_mesmo_com_marcador(self):
        a = self.ambiente(config("demo"))
        r = iso.conferir(a, [{"caminho": "scripts/PA_real.qvs", "bytes": 8}], iso.vinculo(a))
        self.assertFalse(r["ok"])

    def test_cliente_reaproveita_arquivo_so_com_confirmacao(self):
        a = self.ambiente()
        r = iso.conferir(a, [{"caminho": "scripts/PA.qvs", "bytes": 8}])
        self.assertTrue(r["ok"])
        self.assertTrue(r["avisos"])
        with self.assertRaises(ValueError):
            iso.exigir_confirmacao(r, r["conferencia_id"], False)
        iso.exigir_confirmacao(r, r["conferencia_id"], True)

    def test_assinatura_muda_com_arquivo_e_destino(self):
        a = self.ambiente()
        r = iso.conferir(a, [{"caminho": "scripts/PA.qvs", "bytes": 8}])
        novo = iso.conferir(a, [{"caminho": "scripts/PA.qvs", "bytes": 9}])
        with self.assertRaisesRegex(ValueError, "mudaram"):
            iso.exigir_confirmacao(novo, r["conferencia_id"], True)
        self.assertNotEqual(r["conferencia_id"], iso.conferir(self.ambiente(config("demo")), [])["conferencia_id"])

    def test_marcador_de_outro_modo_bloqueado(self):
        a = self.ambiente()
        self.assertFalse(iso.conferir(a, [], {**iso.vinculo(a), "modo": "demo"})["ok"])
        self.assertFalse(iso.conferir(a, [], catalogo_marcador={"modo": "demo", "catalogo": a["catalogo"]})["ok"])

    def test_scanner_local_preserva_arquivos_e_vinculo_exclusivo(self):
        with tempfile.TemporaryDirectory() as pasta:
            volume = Path(pasta) / "volume"; entrada = volume / "entrada/cliente"
            entrada.mkdir(parents=True)
            arquivo = entrada / "PA.qvs"; arquivo.write_text("LOAD 1;", encoding="utf-8")
            a = {**self.ambiente(), "volume": str(volume), "entrada": str(entrada)}
            antes = arquivo.read_bytes()
            iso.gravar_vinculo_local(a)
            iso.gravar_vinculo_local(a)
            self.assertEqual(arquivo.read_bytes(), antes)
            self.assertEqual([r["caminho"] for r in iso.listar_local(str(entrada))], ["PA.qvs"])
            with self.assertRaises(ValueError):
                iso.gravar_vinculo_local({**a, "modo": "demo"})
            self.assertEqual(arquivo.read_bytes(), antes)

    def test_modulos_distribuidos_identicos(self):
        self.assertEqual((ROOT / "src/isolamento.py").read_bytes(), (ROOT / "app/isolamento.py").read_bytes())
        self.assertEqual((ROOT / "src/ciclo_vida.py").read_bytes(), (ROOT / "app/ciclo_vida.py").read_bytes())
        self.assertEqual((ROOT / "src/qlik_dashboard.py").read_bytes(), (ROOT / "app/qlik_dashboard.py").read_bytes())
        for nome in ("qlik_parser.py", "qlik_entrada.py"):
            self.assertEqual((ROOT / "src" / nome).read_bytes(), (ROOT / "app" / nome).read_bytes(), nome)

    def test_defaults_job_e_instalador_nao_forcam_demo(self):
        import yaml
        job = yaml.safe_load((ROOT / "resources/acelerador.job.yml").read_text())["resources"]["jobs"]["acelerador_fluxo"]
        params = {p["name"]: p["default"] for p in job["parameters"]}
        self.assertEqual(params["modo"], "")
        self.assertEqual(params["apenas_preparar"], "false")
        self.assertNotIn('"modo": "demo"', (ROOT / "instalar/Instalar_pelo_workspace.py").read_text())

    def test_pipeline_e_arquivos_gerados_incluem_catalogo_e_modo(self):
        setup = ast.parse((ROOT / "src/00_setup.py").read_text(encoding="utf-8"))
        atribuicoes = {}
        for n in setup.body:
            if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name) and n.targets[0].id in {"ESCOPO_AMBIENTE", "PIPELINE_NAME", "DIR_TRABALHO"}:
                atribuicoes[n.targets[0].id] = ast.Expression(n.value)
        caminhos = []
        for modo, cat in (("cliente", "dados_reais"), ("demo", "dados_demo")):
            contexto = {"CATALOG": cat, "PREFIXO": "qlik", "MODO": modo, "PUB": {"nome_bundle": "acelerador"}, "WS_DIR": "/Workspace/projeto"}
            for nome, expr in atribuicoes.items():
                contexto[nome] = eval(compile(expr, "<escopo>", "eval"), contexto)
            caminhos.append((contexto["PIPELINE_NAME"], contexto["DIR_TRABALHO"]))
            self.assertIn(cat, contexto["PIPELINE_NAME"])
            self.assertIn(modo, contexto["DIR_TRABALHO"])
        self.assertNotEqual(caminhos[0][0], caminhos[1][0])
        self.assertNotEqual(caminhos[0][1], caminhos[1][1])
        self.assertIn('DIR_BUNDLE = f"{DIR_TRABALHO}/bundle_gerado"', (ROOT / "src/06_publicar.py").read_text())
        self.assertNotIn('{WS_DIR}/docs_gerados', (ROOT / "src/07_semantica_seguranca.py").read_text())

    def test_notebooks_e_app_compilam(self):
        for caminho in list((ROOT / "src").glob("*.py")) + [ROOT / "app/app.py"]:
            with self.subTest(arquivo=caminho.name):
                ast.parse(caminho.read_text(encoding="utf-8"))


class ArquivosFalsos:
    def __init__(self):
        self.dados = {}; self.modificado = 1700000000000
        self.escritas = []
    def download(self, caminho):
        from databricks.sdk.errors import NotFound
        if caminho not in self.dados:
            raise NotFound("Não existe")
        return SimpleNamespace(contents=io.BytesIO(self.dados[caminho]))
    def list_directory_contents(self, pasta):
        prefixo = pasta.rstrip("/") + "/"; itens = {}
        for caminho, conteudo in self.dados.items():
            if not caminho.startswith(prefixo):
                continue
            parte = caminho[len(prefixo):]; nome = parte.split("/")[0]
            diretorio = "/" in parte
            itens[nome] = SimpleNamespace(name=nome, is_directory=diretorio,
                                          file_size=0 if diretorio else len(conteudo), last_modified=self.modificado)
        return list(itens.values())
    def upload(self, caminho, conteudo, overwrite=False):
        if caminho in self.dados and not overwrite:
            raise AssertionError("Sobrescrita proibida")
        self.dados[caminho] = conteudo.read(); self.escritas.append((caminho, overwrite))
    def create_directory(self, _):
        return None


def analise_ok(caso, cfg=None):
    cfg = cfg if cfg is not None else caso.cfg
    qe = sys.modules["qlik_entrada"]
    modo = (cfg.get("ambiente") or {}).get("modo", "cliente")
    return {"ok": True, "bloqueios": [], "avisos": [], "requisitos": [],
            "passos": qe.passos_permitidos(qe.escopo_de(cfg), modo, caso.mod.estrategia_de(cfg))}


class ApiIsolada(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from fastapi.testclient import TestClient
        sdk = MagicMock()
        sdk.jobs.get.return_value.settings.parameters = []
        sdk.config.host = "https://workspace-teste.invalid"
        with patch("databricks.sdk.WorkspaceClient", return_value=sdk), patch.dict(os.environ, {"CATALOGO": "controle", "PREFIXO_SCHEMA": "qlik", "JOB_ID": "1"}):
            spec = importlib.util.spec_from_file_location("qlik_app_teste", ROOT / "app/app.py")
            cls.mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(cls.mod)
        cls.client = TestClient(cls.mod.app)

    def setUp(self):
        self.cfg = config()
        self.files = ArquivosFalsos()
        self.sdk = MagicMock(); self.sdk.files = self.files
        self.sdk.jobs.run_now.return_value = SimpleNamespace(run_id=123)
        self.patches = [patch.object(self.mod, "w", self.sdk),
                        patch.object(self.mod, "config_efetiva", side_effect=lambda: copy.deepcopy(self.cfg)),
                        patch.object(self.mod, "_ativas", return_value=[]),
                        patch.object(self.mod, "registrar_evento"), patch.object(self.mod, "sql", return_value=[]),
                        # a leitura dos arquivos tem testes próprios (test_entrada_validacao); aqui só os passos do escopo
                        patch.object(self.mod, "analisar_entrada", side_effect=lambda cfg=None, arquivos=None: analise_ok(self, cfg))]
        for p in self.patches: p.start()
        self.addCleanup(lambda: [p.stop() for p in reversed(self.patches)])

    def conferir(self):
        r = self.client.post("/api/entrada/conferir", json={})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def test_confirma_modo_catalogo_arquivos_e_schemas(self):
        r = self.conferir()
        self.assertEqual(r["ambiente"]["catalogo"], "dados_reais")
        self.assertEqual(r["total"], 0)
        self.assertEqual(r["schemas_existentes"], [])
        self.assertIn("manifesto_id", r)

    def test_execucao_sem_confirmacao_bloqueada(self):
        self.assertEqual(self.client.post("/api/executar", json={}).status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_cliente_envia_modo_explicito_e_exclui_02(self):
        r = self.conferir()
        resposta = self.client.post("/api/executar", json={"confirmado": True, "conferencia_id": r["conferencia_id"]})
        self.assertEqual(resposta.status_code, 200, resposta.text)
        params = self.sdk.jobs.run_now.call_args.kwargs
        self.assertEqual(params["job_parameters"]["modo"], "cliente")
        self.assertEqual(params["job_parameters"]["catalogo"], "controle")
        self.assertEqual(params["job_parameters"]["conferencia_entrada"], r["manifesto_id"])
        self.assertNotIn("02_simular_ambiente_qlik", params["only"])
        self.assertEqual(json.loads(params["job_parameters"]["configuracao_execucao"]), self.cfg)

    def test_modo_na_execucao_nao_pode_trocar_destino(self):
        r = self.conferir()
        resposta = self.client.post("/api/executar", json={"modo": "demo", "confirmado": True, "conferencia_id": r["conferencia_id"]})
        self.assertEqual(resposta.status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_mudanca_de_arquivo_invalida_conferencia(self):
        r = self.conferir()
        self.files.dados[r["ambiente"]["pastas"]["scripts"] + "/PA.qvs"] = b"LOAD 1;"
        resposta = self.client.post("/api/executar", json={"confirmado": True, "conferencia_id": r["conferencia_id"]})
        self.assertEqual(resposta.status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_mudanca_config_invalida_conferencia(self):
        r = self.conferir(); self.cfg["ambiente"]["onda"] = "outra"
        resposta = self.client.post("/api/executar", json={"confirmado": True, "conferencia_id": r["conferencia_id"]})
        self.assertEqual(resposta.status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_legado_com_tabelas_bloqueia_ambos_modos(self):
        self.mod.sql.return_value = [{"table_schema": "qlik_gold", "objetos": 2}]
        for modo in ("cliente", "demo"):
            self.cfg["ambiente"]["modo"] = modo
            with self.subTest(modo=modo):
                self.assertFalse(self.conferir()["ok"])
        self.sdk.jobs.run_now.assert_not_called()

    def test_erro_listagem_nao_vira_pasta_vazia(self):
        with patch.object(self.files, "list_directory_contents", side_effect=RuntimeError("acesso negado")):
            resposta = self.client.post("/api/entrada/conferir", json={})
        self.assertEqual(resposta.status_code, 503)
        self.assertIn("acesso negado", resposta.text)

    def test_catalogo_igual_nao_grava_configuracao(self):
        self.cfg["isolamento"]["catalogo_demo"] = "dados_reais"
        resposta = self.client.put("/api/config", json=self.cfg)
        self.assertEqual(resposta.status_code, 409)
        self.assertEqual(self.files.escritas, [])

    def test_preparacao_nunca_dispara_simulacao(self):
        resposta = self.client.post("/api/entrada/preparar", json={})
        self.assertEqual(resposta.status_code, 200, resposta.text)
        p = self.sdk.jobs.run_now.call_args.kwargs
        self.assertEqual(p["only"], ["01_preparar_ambiente"])
        self.assertEqual(p["job_parameters"]["apenas_preparar"], "true")
        self.assertEqual(self.files.escritas, [])

    def test_coleta_e_resultados_vao_para_catalogo_ativo(self):
        a = self.conferir()["ambiente"]
        self.files.dados[f"{a['volume']}/{iso.MARCADOR}"] = json.dumps({"modo": a["modo"], "catalogo": a["catalogo"]}).encode()
        self.client.get("/api/triagem")
        consulta = str(self.mod.sql.call_args_list)
        # paralelo usa SQL seguro com SQL mockado; nenhum dado de controle da instalação deve ser consultado.
        self.assertIn("dados_reais.qlik_ctrl", consulta)
        self.assertNotIn("controle.qlik_ctrl", consulta)

    def test_upload_preserva_arquivo_existente(self):
        a = self.conferir()["ambiente"]
        caminho = a["pastas"]["scripts"] + "/PA.qvs"
        self.files.dados[caminho] = b"original"
        r = self.client.post("/api/coleta/upload", files={"arquivo": ("PA.qvs", b"novo")})
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(self.files.dados[caminho], b"original")
        self.assertEqual(self.files.escritas, [])

    def test_upload_fora_demo_sem_sobrescrever(self):
        r = self.client.post("/api/coleta/upload", files={"arquivo": ("APP_PA.qvs", b"LOAD 1;")})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(all(not overwrite for _, overwrite in self.files.escritas))
        self.assertTrue(all("/dados_reais/" in p for p, _ in self.files.escritas))

    def test_upload_demo_bloqueado_antes_de_gravar(self):
        r = self.client.post("/api/coleta/upload", files={"arquivo": ("APP_PainelCustoAssistencial_medidas.json", b"{}")})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(self.files.escritas, [])

    def test_zip_duplicado_recusado_por_inteiro(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            z.writestr("a/PA.qvs", "LOAD 1;")
            z.writestr("b/PA.qvs", "LOAD 2;")
        r = self.client.post("/api/coleta/upload", files={"arquivo": ("onda.zip", buffer.getvalue())})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(self.files.escritas, [])

    def test_resultado_legado_nao_e_rotulado_como_cliente(self):
        self.assertEqual(self.client.get("/api/triagem").status_code, 409)
        self.mod.sql.assert_not_called()
        r = self.client.post("/api/conversao/fato/decisao", json={"decisao": "aprovar"})
        self.assertEqual(r.status_code, 409)
        self.mod.sql.assert_not_called()

    def test_preparar_pode_conceder_grants_antes_de_leitura_pelo_app(self):
        self.sdk.catalogs.get.side_effect = RuntimeError("USE CATALOG ausente no app")
        self.assertEqual(self.client.post("/api/entrada/conferir", json={}).status_code, 409)
        resposta = self.client.post("/api/entrada/preparar", json={})
        self.assertEqual(resposta.status_code, 200, resposta.text)
        params = self.sdk.jobs.run_now.call_args.kwargs["job_parameters"]
        self.assertEqual(params["apenas_preparar"], "true")
        self.assertEqual(params["onda"], "pa_1")

    def test_manifesto_runtime_e_api_usam_mesmos_metadados(self):
        a = self.conferir()["ambiente"]
        self.files.dados[a["pastas"]["scripts"] + "/PA.qvs"] = b"LOAD 1;"
        r = self.conferir()
        runtime = iso.conferir_sdk(self.sdk, a)
        self.assertEqual(r["manifesto_id"], runtime["conferencia_id"])
        self.assertEqual(r["arquivos"], runtime["arquivos"])
        # Fonte única de metadados, sem depender de arredondamento/relógio do FUSE.
        self.assertEqual(runtime["arquivos"][0]["modificado"], self.files.modificado)

    def test_config_nao_muda_enquanto_job_ativo(self):
        self.mod._ativas.return_value = [{"run_id": 33}]
        r = self.client.put("/api/config", json=self.cfg)
        self.assertEqual(r.status_code, 409)
        self.assertEqual(self.files.escritas, [])


if __name__ == "__main__":
    unittest.main()
