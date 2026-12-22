"""Chamada ao modelo: endpoint pay-per-token, Unity Gateway e retentativas do Jobs. Sem rede."""
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import test_isolamento as base

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("qlik_conversor_teste", ROOT / "src/qlik_conversor.py")
qc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qc)


def resposta(status, corpo=None, texto=""):
    r = MagicMock(status_code=status, text=texto)
    r.json.return_value = corpo or {}
    return r


OK = {"choices": [{"message": {"content": "{\"ok\": true}"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 3, "completion_tokens": 2}}
RECUSA = "{\"error_code\":\"PERMISSION_DENIED\",\"message\":\"Querying pay-per-token foundation model endpoint 'databricks-claude-sonnet-5-5' is disabled for this workspace. Please use Unity Gateway.\"}"


class ChamadaModelo(unittest.TestCase):
    def setUp(self):
        qc.ROTA_GATEWAY.clear()
        w = MagicMock(); w.config.host = "https://ws.invalid/"; w.config.authenticate.return_value = {"Authorization": "Bearer x"}
        self.patches = [patch("databricks.sdk.WorkspaceClient", return_value=w)]
        self.post = MagicMock()
        self.patches.append(patch.dict(sys.modules, {"requests": SimpleNamespace(post=self.post)}))
        for p in self.patches: p.start()
        self.addCleanup(lambda: [p.stop() for p in reversed(self.patches)])

    def test_nome_gateway(self):
        self.assertEqual(qc.nome_gateway("databricks-claude-sonnet-5-5"), "system.ai.claude-sonnet-5-5")
        self.assertEqual(qc.nome_gateway("meu.schema.servico"), "meu.schema.servico")

    def test_endpoint_classico_continua_igual(self):
        self.post.return_value = resposta(200, OK)
        r = qc._invocar("databricks-claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)
        self.assertEqual(r["texto"], "{\"ok\": true}")
        self.assertIn("/serving-endpoints/databricks-claude-sonnet-5-5/invocations", self.post.call_args.args[0])

    def test_workspace_que_exige_gateway_cai_no_system_ai_e_memoriza(self):
        self.post.side_effect = [resposta(403, texto=RECUSA), resposta(200, OK), resposta(200, OK)]
        qc._invocar("databricks-claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)
        url, kw = self.post.call_args.args[0], self.post.call_args.kwargs
        self.assertTrue(url.endswith("/ai-gateway/mlflow/v1/chat/completions"))
        self.assertEqual(kw["json"]["model"], "system.ai.claude-sonnet-5-5")
        qc._invocar("databricks-claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)
        self.assertEqual(self.post.call_count, 3)       # a segunda chamada já vai direto ao Gateway

    def test_nome_de_tres_partes_vai_direto_ao_gateway(self):
        self.post.return_value = resposta(200, OK)
        qc._invocar("system.ai.claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)
        self.assertEqual(self.post.call_count, 1)
        self.assertIn("/ai-gateway/", self.post.call_args.args[0])

    def test_erro_mostra_a_mensagem_do_servidor(self):
        self.post.return_value = resposta(403, texto="{\"message\": \"sem EXECUTE no serviço\"}")
        with self.assertRaisesRegex(RuntimeError, "sem EXECUTE"):
            qc._invocar("system.ai.claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)

    def test_403_sem_pedido_de_gateway_nao_troca_de_rota(self):
        self.post.return_value = resposta(403, texto="{\"message\": \"User does not have CAN_QUERY\"}")
        with self.assertRaisesRegex(RuntimeError, "CAN_QUERY"):
            qc._invocar("databricks-claude-sonnet-5-5", [{"role": "user", "content": "x"}], 10, None, 5)
        self.assertEqual(self.post.call_count, 1)


class RetentativasDoJob(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base.ApiIsolada.setUpClass.__func__(cls)

    def test_progresso_conta_cada_passo_uma_vez(self):
        def t(k, n, estado):
            return SimpleNamespace(task_key=k, attempt_number=n, execution_duration=1000, start_time=n,
                                   state=SimpleNamespace(result_state=SimpleNamespace(value=estado), life_cycle_state=None))
        run = SimpleNamespace(run_id=1, start_time=0, job_id=1, state=SimpleNamespace(life_cycle_state=SimpleNamespace(value="RUNNING"), result_state=None),
                              tasks=[t("04_linhagem", 0, "SUCCESS"), t("05_conversao_ia", 0, "FAILED"), t("05_conversao_ia", 2, "SUCCESS"),
                                     t("05_conversao_ia", 1, "FAILED")])
        with patch.object(self.mod, "w", MagicMock()):
            r = self.mod._resumo_run(run)
        self.assertEqual([(x["passo"], x["estado"], x["tentativas"]) for x in r["tarefas"]],
                         [("04_linhagem", "SUCCESS", 1), ("05_conversao_ia", "SUCCESS", 3)])
        self.assertEqual((r["total"], r["concluidas"]), (2, 2))


if __name__ == "__main__":
    unittest.main()
