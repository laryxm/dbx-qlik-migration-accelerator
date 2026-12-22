"""Testes de inventário/limpeza SOMENTE em memória. Nenhum SDK real é instanciado."""
import copy
import json
from types import SimpleNamespace as NS
import unittest
from unittest.mock import MagicMock, patch

from databricks.sdk.errors import NotFound
import test_isolamento as base
from test_isolamento import ROOT, iso, ciclo, config, ArquivosFalsos

OWNER = "tester@example.invalid"


class CloudFalso:
    def __init__(self):
        cfg = config("demo")
        cfg["isolamento"]["versao_interface"] = 2
        self.a = iso.resolver_ambiente(cfg, "controle", "qlik")
        self.files = ArquivosFalsos()
        self.files.delete = self.excluir_arquivo
        self.schemas_db = {r["nome"]: NS(schema_id="schema-" + r["nome"], owner=OWNER) for r in self.a["recursos"] if r["tipo"] == "schema"}
        self.volumes_db = {r["nome"]: NS(full_name=r["nome"], name="arquivos", volume_id="volume-" + r["nome"], owner=OWNER) for r in self.a["recursos"] if r["tipo"] == "volume"}
        self.tables_db, self.functions_db, self.pipelines_db = {}, {}, {}
        self.exclusoes = []
        self.schemas = NS(get=lambda full_name: self.ler(self.schemas_db, full_name), delete=self.excluir_schema)
        self.tables = NS(list=lambda catalog_name, schema_name: self.listar(self.tables_db, catalog_name, schema_name),
                         get=lambda full_name: self.ler(self.tables_db, full_name), delete=self.excluir_tabela)
        self.functions = NS(list=lambda catalog_name, schema_name: self.listar(self.functions_db, catalog_name, schema_name),
                            get=lambda name: self.ler(self.functions_db, name), delete=self.excluir_funcao)
        self.volumes = NS(list=lambda catalog_name, schema_name: self.listar(self.volumes_db, catalog_name, schema_name),
                          read=lambda name: self.ler(self.volumes_db, name), delete=self.excluir_volume)
        self.pipelines = NS(get=lambda pipeline_id: self.ler(self.pipelines_db, pipeline_id), delete=self.excluir_pipeline)
        self.workspace = NS(list=lambda path: [], get_status=lambda path: self.ausente(path), delete=MagicMock())
        self.apps = NS(get=lambda _: NS(resources=[{"sql_warehouse": {"id": "wh-existente"}}, {"job": {"id": "job-instalacao"}}]))
        ciclo.registrar(self, self.a, "controle", "qlik", "acelerador-teste", f"/Workspace/projeto/execucoes/{self.a['catalogo']}_{self.a['prefixo']}_demo")

    @staticmethod
    def ausente(nome):
        raise NotFound(nome)
    @staticmethod
    def ler(d, nome):
        if nome not in d:
            raise NotFound(nome)
        return d[nome]
    @staticmethod
    def listar(d, cat, schema):
        return [v for k, v in d.items() if k.startswith(f"{cat}.{schema}.")]
    def tabela(self, nome="fato_teste", registrar=True):
        fqn = f"{self.a['catalogo']}.{self.a['prefixo']}_gold.{nome}"
        self.tables_db[fqn] = NS(full_name=fqn, name=nome, table_id="tabela-" + nome, owner=OWNER, table_type="MANAGED")
        if registrar:
            ciclo.anotar_objeto(self, self.a, "tabela/view", fqn)
        return fqn
    def excluir_arquivo(self, file_path):
        if file_path not in self.files.dados:
            raise NotFound(file_path)
        self.exclusoes.append(("arquivo", file_path))
        del self.files.dados[file_path]
    def excluir_tabela(self, full_name):
        self.ler(self.tables_db, full_name)
        self.exclusoes.append(("tabela", full_name)); del self.tables_db[full_name]
    def excluir_funcao(self, name, force=False):
        assert force is False
        self.ler(self.functions_db, name)
        self.exclusoes.append(("função", name)); del self.functions_db[name]
    def excluir_volume(self, name):
        self.ler(self.volumes_db, name)
        raiz = "/Volumes/" + name.replace(".", "/") + "/"
        if any(n.startswith(raiz) for n in self.files.dados):
            raise ValueError("Volume não vazio")
        self.exclusoes.append(("volume", name)); del self.volumes_db[name]
    def excluir_schema(self, full_name, force=False):
        assert force is False
        if any(k.startswith(full_name + ".") for d in (self.tables_db, self.functions_db, self.volumes_db) for k in d):
            raise ValueError("Schema não vazio — RESTRICT")
        self.exclusoes.append(("schema", full_name)); del self.schemas_db[full_name]
    def excluir_pipeline(self, pipeline_id, cascade=False, force=False):
        assert cascade is False and force is False
        self.exclusoes.append(("pipeline", pipeline_id)); del self.pipelines_db[pipeline_id]
    def plano(self):
        return ciclo.planejar(self, self.a, "controle", "qlik")
    def executar(self, p, **overrides):
        params = {"plano_id": p["plano_id"], "confirmacao": p["confirmacao"], "confirmado": True, **overrides}
        return ciclo.executar(self, self.a, "controle", "qlik", **params)


class ResolverV2(unittest.TestCase):
    def test_volume_externo_nao_exige_schema_gerenciado_de_entrada(self):
        cfg = config(); cfg["isolamento"].update(versao_interface=2, volume_cliente="/Volumes/dados_reais/exportacao/arquivos/onda_1")
        a = iso.resolver_ambiente(cfg, "controle", "qlik")
        self.assertFalse(a["entrada_gerenciada"])
        self.assertNotIn("dados_reais.qlik_dev_entrada", [r["nome"] for r in a["recursos"]])
        self.assertTrue(any(r["tipo"] == "volume existente (preservado)" for r in a["recursos"]))

    def test_origens_da_demonstracao_nao_sao_aceitas_no_desenvolvimento(self):
        for origem in ("dados_reais.qlik_demo_bronze", "dados_reais.QLIK_DEMO_BRONZE"):
            cfg = config(); cfg["isolamento"]["versao_interface"] = 2; cfg["ambiente"]["schema_bronze"] = origem
            with self.subTest(origem=origem), self.assertRaisesRegex(ValueError, "schemas da demonstração"):
                iso.resolver_ambiente(cfg, "controle", "qlik")

    def test_volume_da_demo_nao_e_aceito_como_exportacao_de_desenvolvimento(self):
        cfg = config(); cfg["isolamento"].update(versao_interface=2, volume_cliente="/Volumes/dados_reais/qlik_demo_entrada/arquivos")
        with self.assertRaisesRegex(ValueError, "volume de entrada da demonstração"):
            iso.resolver_ambiente(cfg, "controle", "qlik")

    def test_demo_tudo_mesmo_catalogo_e_modos_nao_colidem(self):
        cfg = config("demo"); cfg["isolamento"].update(versao_interface=2, catalogo_demo="controle", catalogo_cliente="controle")
        cfg["ambiente"]["schema_bronze"] = None
        demo = iso.resolver_ambiente(cfg, "controle", "qlik")
        cfg["ambiente"]["modo"] = "cliente"
        dev = iso.resolver_ambiente(cfg, "controle", "qlik")
        self.assertEqual(demo["catalogo_entrada"], demo["catalogo"])
        self.assertTrue(all(r["nome"].startswith("controle.") for r in demo["recursos"]))
        self.assertEqual(demo["prefixo"], "qlik_demo")
        self.assertEqual(dev["prefixo"], "qlik_dev")
        self.assertNotEqual(demo["volume"], dev["volume"])
        self.assertNotEqual(demo["entrada"], dev["entrada"])

    def test_dev_entrada_e_saida_distintas(self):
        cfg = config(); cfg["isolamento"].update(versao_interface=2, catalogo_entrada="origens", catalogo_saida="resultados")
        cfg["ambiente"]["schema_bronze"] = "origens.erp"
        a = iso.resolver_ambiente(cfg, "controle", "qlik")
        self.assertEqual(a["catalogo"], "resultados")
        self.assertTrue(a["entrada"].startswith("/Volumes/origens/"))
        self.assertTrue(a["volume"].startswith("/Volumes/resultados/"))
        self.assertEqual(a["bronze"], "origens.erp")
        self.assertEqual(a["modo_rotulo"], "Ambiente de desenvolvimento")

    def test_demo_nao_admite_volume_externo(self):
        cfg = config("demo"); cfg["isolamento"].update(versao_interface=2, volume_demo="/Volumes/dados_demo/outro/externo")
        with self.assertRaisesRegex(ValueError, "gerenciado"):
            iso.resolver_ambiente(cfg, "controle", "qlik")

    def test_catalogo_das_tabelas_e_independente_dos_arquivos(self):
        cfg = config(); cfg["isolamento"].update(versao_interface=2, catalogo_entrada="arquivos")
        a = iso.resolver_ambiente(cfg, "controle", "qlik")
        self.assertEqual(a["bronze"], "dados_reais.erp")
        self.assertTrue(a["entrada"].startswith("/Volumes/arquivos/"))


class CicloVida(unittest.TestCase):
    def setUp(self):
        self.cloud = CloudFalso()

    def test_preparacao_nao_adota_schema_existente_sem_procedencia(self):
        caminho = self.cloud.a["volume"] + "/" + ciclo.REGISTRO
        del self.cloud.files.dados[caminho]  # altera apenas a fixture em memória
        schemas_antes = set(self.cloud.schemas_db)
        with self.assertRaisesRegex(ValueError, "sem registro de criação"):
            ciclo.validar_destino_novo(self.cloud, self.cloud.a, "controle", "qlik")
        self.assertEqual(set(self.cloud.schemas_db), schemas_antes)
        self.assertEqual(self.cloud.exclusoes, [])

    def test_planejar_nao_exclui_e_lista_recursos_preservados(self):
        t = self.cloud.tabela()
        p = self.cloud.plano()
        self.assertIn(t, [i["nome"] for i in p["itens"]])
        self.assertIn("wh-existente", [i["nome"] for i in p["preservados"]])
        self.assertIn("controle.qlik_ctrl", [i["nome"] for i in p["preservados"]])
        self.assertEqual(self.cloud.exclusoes, [])
        self.assertFalse(p["bloqueios"])

    def test_exclusao_exige_checkbox_frase_e_plano_exato(self):
        p = self.cloud.plano()
        for kwargs in ({"confirmado": False}, {"confirmacao": "sim"}, {"plano_id": "antigo"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.cloud.executar(p, **kwargs)
            self.assertEqual(self.cloud.exclusoes, [])

    def test_dev_nunca_e_alvo_de_limpeza(self):
        with self.assertRaisesRegex(ValueError, "somente"):
            ciclo.planejar(self.cloud, {**self.cloud.a, "modo": "cliente"}, "controle", "qlik")
        self.assertEqual(self.cloud.exclusoes, [])

    def test_schema_recriado_bloqueia(self):
        nome = next(iter(self.cloud.schemas_db))
        self.cloud.schemas_db[nome].schema_id = "outro-id"
        p = self.cloud.plano()
        self.assertTrue(p["bloqueios"])
        with self.assertRaises(ValueError): self.cloud.executar(p)
        self.assertEqual(self.cloud.exclusoes, [])

    def test_objeto_nao_registrado_nao_e_adotado(self):
        self.cloud.tabela("adicionado_por_fora", registrar=False)
        p = self.cloud.plano()
        self.assertTrue(any("procedência" in s for s in p["bloqueios"]))
        with self.assertRaises(ValueError): self.cloud.executar(p)
        self.assertEqual(self.cloud.exclusoes, [])

    def test_tabela_recriada_depois_do_registro_bloqueia(self):
        t = self.cloud.tabela()
        self.cloud.tables_db[t].table_id = "nova-identidade"
        self.assertTrue(self.cloud.plano()["bloqueios"])

    def test_arquivo_real_na_demo_nao_e_apagado(self):
        caminho = self.cloud.a["entrada"] + "/qvd/DadosReais.qvd"
        self.cloud.files.dados[caminho] = b"preservar"
        p = self.cloud.plano()
        self.assertTrue(p["bloqueios"])
        with self.assertRaises(ValueError): self.cloud.executar(p)
        self.assertEqual(self.cloud.files.dados[caminho], b"preservar")
        self.assertEqual(self.cloud.exclusoes, [])

    def test_volume_nao_registrado_bloqueia(self):
        nome = f"{self.cloud.a['controle']}.volume_de_outro_projeto"
        self.cloud.volumes_db[nome] = NS(full_name=nome, name="volume_de_outro_projeto", volume_id="estranho")
        self.assertTrue(self.cloud.plano()["bloqueios"])

    def test_arquivo_novo_invalida_confirmacao(self):
        p = self.cloud.plano()
        self.cloud.files.dados[self.cloud.a["entrada"] + "/scripts/TRF_CustoAssistencial.qvs"] = b"novo"
        with self.assertRaisesRegex(ValueError, "inventário mudou"):
            self.cloud.executar(p)
        self.assertEqual(self.cloud.exclusoes, [])

    def test_registro_de_outra_instalacao_bloqueia(self):
        caminho = self.cloud.a["volume"] + "/" + ciclo.REGISTRO
        r = json.loads(self.cloud.files.dados[caminho]); r["instalacao"] = "outra.instalacao"
        self.cloud.files.dados[caminho] = json.dumps(r).encode()
        with self.assertRaisesRegex(ValueError, "registro"):
            self.cloud.plano()

    def test_exclusao_confirmada_so_em_memoria_preserva_fontes_e_instalacao(self):
        t = self.cloud.tabela()
        fora = "/Volumes/controle/fonte_externa/arquivos/origem.qvd"
        self.cloud.files.dados[fora] = b"intocado"
        p = self.cloud.plano()
        r = self.cloud.executar(p)
        self.assertEqual(r["estado"], "concluido")
        self.assertNotIn(t, self.cloud.tables_db)
        self.assertFalse(self.cloud.schemas_db)
        self.assertFalse(self.cloud.volumes_db)
        self.assertEqual(self.cloud.files.dados[fora], b"intocado")
        jornal = ciclo.caminho_jornal("controle", "qlik", self.cloud.a)
        self.assertEqual(json.loads(self.cloud.files.dados[jornal])["estado"], "concluido")
        self.assertEqual(self.cloud.plano()["itens"], [])

    def test_substituicao_apos_confirmacao_e_barrada_no_instante_da_exclusao(self):
        t = self.cloud.tabela()
        p = self.cloud.plano()
        original = self.cloud.tables.get
        def alterado(full_name):
            info = copy.copy(original(full_name)); info.table_id = "substituida-no-instante"
            return info
        self.cloud.tables.get = alterado
        with self.assertRaisesRegex(ValueError, "recriada"):
            self.cloud.executar(p)
        self.assertIn(t, self.cloud.tables_db)
        self.assertFalse(any(tipo == "tabela" for tipo, _ in self.cloud.exclusoes))
        jornal = ciclo.caminho_jornal("controle", "qlik", self.cloud.a)
        self.assertEqual(json.loads(self.cloud.files.dados[jornal])["estado"], "falhou")

    def test_fluxo_de_migracao_tem_somente_as_nove_etapas_sem_limpeza(self):
        import yaml
        j = yaml.safe_load((ROOT / "resources/acelerador.job.yml").read_text())["resources"]["jobs"]["acelerador_fluxo"]
        self.assertEqual([t["task_key"] for t in j["tasks"]], [
            "01_preparar_ambiente", "02_simular_ambiente_qlik", "03_inventario_triagem", "04_linhagem",
            "05_conversao_ia", "06_publicar", "07_semantica_seguranca", "08_paridade", "09_dashboards_aibi"])
        self.assertFalse(any("limpar" in t["task_key"] or "limpar" in t["notebook_task"]["notebook_path"] for t in j["tasks"]))


class ApiLimpeza(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base.ApiIsolada.setUpClass.__func__(cls)

    def setUp(self):
        base.ApiIsolada.setUp(self)
        self.cfg["ambiente"]["modo"] = "demo"
        self.plano = {"itens": [{"tipo": "tabela/view", "nome": "dados_demo.qlik_gold.fato", "id": "1"}],
                      "preservados": [], "bloqueios": [], "avisos": [], "plano_id": "plano-atual",
                      "confirmacao": "EXCLUIR DEMONSTRACAO dados_demo.qlik", "proprietario": OWNER,
                      "registro": {"interno": True}}
        self.mock_plan = patch.object(self.mod.ciclo_vida, "planejar", side_effect=lambda *a, **kw: copy.deepcopy(self.plano))
        self.mock_plan.start(); self.addCleanup(self.mock_plan.stop)

    # Evita herdar os testes gerais da API (o setup desta classe usa modo demo).
    def test_inventario_nao_dispara_job_e_oculta_registro_interno(self):
        r = self.client.post("/api/demo/limpeza/planejar")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertNotIn("registro", r.json())
        self.sdk.jobs.run_now.assert_not_called()

    def test_limpeza_sem_confirmacao_nao_dispara(self):
        r = self.client.post("/api/demo/limpeza/executar", json={"plano_id": "plano-atual", "confirmacao": self.plano["confirmacao"]})
        self.assertEqual(r.status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_limpeza_de_outro_proprietario_recusada_sem_ativacao(self):
        r = self.client.post("/api/demo/limpeza/executar", headers={"X-Forwarded-Email": "outro@example.invalid"},
                             json={"plano_id": "plano-atual", "confirmacao": self.plano["confirmacao"], "confirmado": True})
        self.assertEqual(r.status_code, 409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_owner_tambem_nao_exclui_antes_da_ativacao(self):
        r = self.client.post("/api/demo/limpeza/executar", headers={"X-Forwarded-Email": OWNER},
                             json={"plano_id": "plano-atual", "confirmacao": self.plano["confirmacao"], "confirmado": True})
        self.assertEqual(r.status_code, 409, r.text)
        self.sdk.jobs.run_now.assert_not_called()
        self.assertIn("não foi habilitada", r.text)

