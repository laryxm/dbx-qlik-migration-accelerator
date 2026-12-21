# Scripts QDF e conversão sem cabeçalho

O suporte ao Qlik Deployment Framework foi introduzido pela [PR #2](https://github.com/laryxm/dbx-qlik-migration-accelerator/pull/2), de [Leticia Santos](https://github.com/leticiansantos). A integração preserva essa contribuição e seus commits, incorporando a Entrada V3 e regressões dos fluxos de validação.

## Exemplo na demonstração

Na amostra fictícia (`src/qlik_amostra/scripts/`), `TRF_CustoAssistencial.qvs` e `TRF_Sinistralidade.qvs` estão escritos no padrão QDF: caminhos montados com `vG.QVDPath` e `vL.*`, nome da tabela em `vL.TableName`, labels, `Resident`, `Join` e `STORE` entre colchetes, `NoConcatenate` e um bloco `IF ... ENDIF` sem ponto e vírgula. A lógica é a mesma dos scripts clássicos que eles substituíram, então os QVDs gerados pelo passo 02 continuam servindo de baseline da paridade. `EXT_ERP_Saude.qvs` e o script do app seguem o padrão clássico, para a demo mostrar os dois.

## QVDs regravados

Cada `STORE` mantém um ID lógico próprio (`Saida.qvd`, `Saida__v2.qvd`...), mas agora registra também o arquivo físico e se é a versão final. Leituras internas continuam ligadas à versão existente no instante da leitura. Consumidores de outros scripts apontam para a última gravação, sem criar ciclos por redirecionamento interno.

Só a versão final recebe o cabeçalho do arquivo físico. A paridade seleciona versões finais e abre o arquivo físico, nunca um nome sintético de versão. Nomes físicos com produtores em scripts diferentes são bloqueados como ambíguos, em vez de escolher um produtor silenciosamente. Resolva a identidade/ordem desses produtores antes de converter.

Ao atualizar uma instalação que já analisou scripts QDF, reexecute **04 e 05** para reconstruir os metadados e contratos de versões antes de publicar ou testar paridade. A ausência de QVD completo continua significando ausência de baseline de dados: esta mudança não certifica N1–N3 com apenas scripts/cabeçalhos.

## Sem cabeçalho de referência

Os campos declarados no script continuam sendo referência para o modelo, sem fingir que são um contrato completo quando há renomes dinâmicos. A nota fica limitada a 84 e a revisão humana é obrigatória, mesmo se o limiar de aprovação automática for menor. Contagem desconhecida permanece nula, não zero.

Uma aprovação humana só libera o objeto quando está vinculada ao hash atual do SQL. A etapa 06 também bloqueia a aprovação automática de objetos marcados sem baseline, como defesa adicional. Objetos com cabeçalho e validação completa mantêm o comportamento anterior.

## Cache e execução

A identidade do cache inclui endpoint, mensagens, limite de saída e modo de pensamento. Respostas antigas, truncadas, vazias ou fora do contrato de conversão não são reutilizadas nem gravadas como respostas válidas. O limite de 64 mil tokens da contribuição original continua configurável; valide capacidade/custo do endpoint escolhido antes de executar.

O instalador pelo workspace e o bundle deixam `onda` vazia nos parâmetros do job para respeitar a configuração salva no app.

As correções foram testadas com scripts sintéticos e Spark/SDK simulados, sem dados de cliente, modelos ou jobs reais. A validação offline não substitui a homologação de regras e resultados no mesmo corte do Qlik.
